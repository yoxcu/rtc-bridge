package bridge

import (
	"context"
	"errors"
	"fmt"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// answerGoneWait is how long a failed Answer waits for the far leg to end: it usually fails
// because the call is over, and the leg may learn that a moment later.
const answerGoneWait = time.Second

// AnsweredElsewhere is an incoming leg's EndReason when another device of our
// own account (your phone) answered the call before we did (m5-plan R1). The call ends
// as CallerGone (Answered if we had answered but our accept had not gone out yet), with
// its own end notice.
const AnsweredElsewhere = "answered on another device"

// NotRung is why an incoming call does not ring the room, though it rings on the user's
// phones: JoinCall's error, or AlreadyInCall. The call ends as Missed, with a notice that
// says to answer it on the phone and, in NotRung's words, why.
type NotRung string

func (n NotRung) Error() string { return string(n) }

// CallOptions.RingFirst's.
const (
	AlreadyInCall NotRung = "you are in this room's Element call"
	RingFailed    NotRung = "this room could not be rung"
)

// InboundLeg is an incoming far-side call (*wa.Leg implements it for WhatsApp).
type InboundLeg interface {
	FarLeg
	// Answer returns nil only once nothing but another device's answer can stop our
	// accept from going out. An error means that we did not answer: the call is over, and
	// Done closes within answerGoneWait (1 s), or it rings on without us, as after a ring that
	// timed out.
	Answer() error
	// Reject returns once the end is decided; EndReason then holds.
	Reject() error
}

// RunInbound runs one incoming call to its end (m3-plan §1 steps 2-7) and returns how it
// went. events carries the call room's timeline and state events as they arrive (from
// /sync standalone, from bridgev2 in M5); the caller filters them to the room, sends
// non-blocking into a buffered channel (so a human joining during the setup is kept)
// and may close it. This goroutine owns every transition (design §5); the legs are torn
// down from here, never from their callbacks.
func RunInbound(ctx context.Context, leg InboundLeg, room MatrixRoom, events <-chan *event.Event, o CallOptions) Outcome {
	in := &inbound{leg: leg}
	in.callState = newCallState(ctx, room, o, in)
	in.attach(leg, nil)
	// Joining takes seconds: check before and after it that the caller is still there.
	return in.run("Incoming "+in.o.Network.Name+" call from "+in.o.Peer, events, func() bool {
		if in.callerGone(0) || !in.join() {
			return false
		}
		Connect(leg, in.call)
		in.snapshot()
		return !in.callerGone(0) && (!in.o.RingFirst || in.nobodyYet(events)) && in.start(events)
	})
}

// nobodyYet is RingFirst's check right before the ring: it ends the call as AlreadyInCall if
// someone is in the Matrix call, by the snapshot or an event that came since.
func (in *inbound) nobodyYet(events <-chan *event.Event) bool {
	in.catchUp(events, "") // a join among them is firstJoin's
	if in.inCall() > 0 {
		in.setupFailed(AlreadyInCall)
	}
	return in.out.Result == ""
}

// inbound is RunInbound's direction: it answers WhatsApp for the first joiner.
type inbound struct {
	*callState
	leg InboundLeg
}

// callerGone ends the call as caller gone if the WhatsApp leg has ended or ends
// within wait.
func (in *inbound) callerGone(wait time.Duration) bool {
	select {
	case <-in.leg.Done():
	default:
		if wait <= 0 {
			return false
		}
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-in.leg.Done():
		case <-t.C:
			return false
		}
	}
	in.farEnded()
	return true
}

// firstJoin answers WhatsApp for the first human in the call; with RingFirst not before our
// ring went out.
func (in *inbound) firstJoin(now time.Time) {
	if in.o.RingFirst && in.out.Rang.IsZero() {
		in.setupFailed(AlreadyInCall)
		return
	}
	in.out.FirstJoin = now
	if err := in.leg.Answer(); err != nil {
		if !in.callerGone(answerGoneWait) {
			in.fail(fmt.Errorf("answering the %s call: %w", in.o.Network.Name, err))
		}
		return
	}
	in.answer(time.Now())
	in.log.Info().Float64("after_join_s", in.out.Answered.Sub(now).Seconds()).Msg("answered the " + in.o.Network.Name + " call")
	in.bridged() // Connect ran before the snapshot
}

// declined rejects the WhatsApp call.
func (in *inbound) declined(by id.UserID) {
	in.log.Info().Str("user", logid.Mask(string(by))).Msg("ring declined: rejecting the " + in.o.Network.Name + " call")
	// Reject closes the leg's Done before it returns: that is our decline, not the
	// caller leaving, and the loop ends before it could read it. Unless your phone took
	// the call meanwhile: then nothing was rejected.
	var err error
	if rerr := in.leg.Reject(); rerr != nil {
		err = fmt.Errorf("rejecting the %s call: %w", in.o.Network.Name, rerr)
	}
	if in.leg.EndReason() == AnsweredElsewhere {
		in.farEnded()
		return
	}
	in.end(Declined, "declined by "+logid.Mask(string(by)), err)
}

func (in *inbound) timedOut() {
	in.end(Missed, fmt.Sprintf("nobody joined within %s", in.o.RingTimeout), nil)
}

func (in *inbound) farEnded() { in.end(CallerGone, in.o.Network.reason(in.leg.EndReason()), nil) }

// leave never hangs up the unanswered call (D7: it rings on until WhatsApp gives up; a
// terminate before accept is not what a callee sends), but it unwires it from the
// Matrix call (Connect ran at setup, once joined): its audio stops pulling from the
// call's mixer, since meowcaller may run media before the answer, and no video goes
// between the two any more (m7-plan D37).
func (in *inbound) leave(string) {
	if in.call != nil {
		Disconnect(in.leg, in.call)
	}
}

func (in *inbound) endNotice() (kind, text string) {
	var why NotRung
	switch {
	case in.leg.EndReason() == AnsweredElsewhere:
		return "answered_elsewhere", fmt.Sprintf("%s call from %s answered on another device", in.o.Network.Name, in.o.Peer)
	case in.answered():
		return "end_answered", fmt.Sprintf("%s call from %s %s", in.o.Network.Name, in.o.Peer, in.endedAfter())
	case errors.As(in.out.Err, &why):
		return "not_rung", fmt.Sprintf("Incoming %s call from %s. Use the %s app to answer: %s", in.o.Network.Name, in.o.Peer,
			in.o.Network.Name, why)
	case in.out.Result == Declined:
		return "declined", "Declined " + in.o.Network.Name + " call from " + in.o.Peer
	case in.out.Result == Failed:
		return "failed", fmt.Sprintf("%s call from %s failed: %s", in.o.Network.Name, in.o.Peer, in.out.Reason)
	}
	return "missed", "Missed " + in.o.Network.Name + " call from " + in.o.Peer // missed, caller gone, interrupted before the answer
}
