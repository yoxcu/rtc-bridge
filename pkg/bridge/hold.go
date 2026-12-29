package bridge

import (
	"fmt"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// A lost connection (D75). While every human in an answered call is lost, nobody at the far
// side should hear silence: its media pauses, and its phone shows a lost connection. That
// is one state, away (out.Lost, still set when the call ended in it), with two causes:
//   - their media stopped (MatrixCall.Lost), a few seconds after the loss. Their
//     memberships go on, and the call with them;
//   - their memberships ended, at their clients' delayed leave: nobody is left, and the call
//     is held for CallOptions.Hold. An ordinary hangup is the same leave, but LiveKit tells
//     it apart (MatrixCall.HungUp), before or after the leave, and it ends the call at once.
//
// presence is the rule of both.

const (
	// DefaultHold is how long a call is held for a human who lost the connection. It
	// starts at the leave, which comes up to rtc.DelayedLeave (or the client's own delay)
	// after the loss.
	DefaultHold = 30 * time.Second

	reasonEveryoneLeft = "everyone left the Matrix call"
)

// away reports whether every human is lost.
func (r *callState) away() bool { return !r.out.Lost.IsZero() }

// held reports whether the call is on hold: nobody is left in it.
func (r *callState) held() bool { return !r.heldAt.IsZero() }

// presence brings away, and the pause with it, up to date: true when no human with an active
// membership is still there, false as soon as one is. Someone LiveKit cannot judge, because
// they are muted, only listen or are just joining, is there.
func (r *callState) presence(now time.Time) {
	if !r.answered() || r.out.Result != "" {
		return
	}
	lost := true
	for _, m := range r.members {
		lost = lost && (!m.Active || r.call.Lost(m.Identity))
	}
	switch far := r.pausable(); {
	case lost == r.away():
	case lost:
		r.out.Lost = now
		r.log.Info().Int("members", r.inCall()).Bool("pausing", far != nil).
			Msg("the connection of everyone in the Matrix call is lost")
		if far != nil {
			far.PauseMedia(true)
		}
	default:
		r.log.Info().Float64("lost_s", now.Sub(r.out.Lost).Seconds()).
			Msg("back in the Matrix call: resuming the " + r.o.Network.Name + " call")
		r.out.Lost = time.Time{}
		if far != nil {
			far.PauseMedia(false)
		}
	}
}

// pausable is the far leg if its media pauses while away: it can, and the options want it.
func (r *callState) pausable() Pausable {
	if far, ok := r.far.(Pausable); ok && !r.o.NoHoldPause {
		return far
	}
	return nil
}

// resting reports whether the watchdog rests, to start anew afterwards: a far side that
// hears nothing from us, or that nobody listens to, may have stopped sending.
func (r *callState) resting() bool { return r.held() || r.away() && r.pausable() != nil }

// release ends the hold, if there is one, without ending the call.
func (r *callState) release(now time.Time) {
	if r.held() {
		r.totals.held += now.Sub(r.heldAt)
		r.heldAt, r.holdC = time.Time{}, nil
	}
}

// hungUp ends the call: the last human left on purpose, or left the room.
func (r *callState) hungUp() {
	r.release(time.Now())
	r.out.Lost = time.Time{}
	r.out.HungUp = r.out.Result == ""
	r.end(Answered, reasonEveryoneLeft, nil)
}

// nobodyLeft is an answered call without an active human membership: hung up, or held.
func (r *callState) nobodyLeft(now time.Time) {
	switch {
	case r.call.HungUp(r.members[r.lastLeft].Identity):
		r.hungUp()
	case !r.held():
		r.heldAt, r.holdC = now, time.After(r.o.Hold)
		r.totals.holds++
		r.log.Info().Str("user", logid.Mask(string(r.members[r.lastLeft].Sender))).Float64("for_s", r.o.Hold.Seconds()).
			Msg("nobody is left in the Matrix call and nobody hung up (yet): holding the " + r.o.Network.Name + " call")
		r.presence(now)
	}
}

// recheck runs on a change in LiveKit (a goodbye?) and at the end of the hold (over), after the events
// that already wait: a human who is back by one of them keeps the call.
func (r *callState) recheck(events <-chan *event.Event, over bool) {
	if !r.held() {
		return
	}
	r.catchUp(events, "")
	switch {
	case !r.held():
	case over:
		r.end(Answered, fmt.Sprintf("connection lost: nobody came back to the Matrix call within %s", r.o.Hold), nil)
	default:
		r.nobodyLeft(time.Now())
	}
}

// catchUp handles the events that already wait, up to the event last if it is among them.
func (r *callState) catchUp(events <-chan *event.Event, last id.EventID) {
	for {
		select {
		case evt, ok := <-events:
			if !ok {
				return
			}
			if r.event(evt, time.Now()); last != "" && evt.ID == last {
				return
			}
		default:
			return
		}
	}
}

// endAnswered is an answered call's end notice; way is "to" or "from". It names no button for
// getting back in: clients differ.
func (r *callState) endAnswered(way string) (kind, text string) {
	call := fmt.Sprintf("%s call %s %s", r.o.Network.Name, way, r.o.Peer)
	after := minSec(r.out.Ended.Sub(r.out.Answered))
	switch {
	case r.goesOn:
		return "left", "You left the " + call + " after " + after + ". It is still running: join this room's call to get back in."
	case r.away():
		after += " (your connection was lost)"
	}
	return "end_answered", call + " ended after " + after
}
