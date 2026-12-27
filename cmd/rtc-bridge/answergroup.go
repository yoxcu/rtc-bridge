package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// wa-test -answer-group (D76): a group voice call that someone else starts, answered or
// declined through the Leg the bridge uses. It shows what nothing but WhatsApp can: whether
// the accept brings a key and a relay, who is heard, and what our leaving does to the call.
// Nothing it prints names a number, a group's ID or the subject (D56).

// answerGroupTitle heads wa-test -answer-group's verdict block.
const answerGroupTitle = "M8 wa-test -answer-group result"

// exitWatch is how long after our exit an end of the call is waited for.
const exitWatch = 30 * time.Second

// groupAnswer is what -answer-group does.
type groupAnswer struct {
	subject string
	delay   time.Duration // of ringing, before it answers
	decline bool          // instead of answering
}

// call waits for a voice call in the group and answers it. A nil leg means the run is over,
// with exit code code; if the call rang here, its verdict is printed. record is as
// dialGroupCall's.
func (a groupAnswer) call(ctx context.Context, sess *wa.Session, record string, log zerolog.Logger) (c testedCall, code int) {
	group, masked, log, ok := ownGroup(ctx, sess, a.subject, log)
	if !ok {
		return c, 1
	}
	w := watchGroupCall(sess, true)
	inv := &groupInvite{answer: a, watch: w, log: log}
	rings := make(chan *wa.Leg, 1)
	var taken sync.Once // one call per run
	sess.OnIncomingCall(func(o wa.Offer) {
		clog := log.With().Str("call_id", o.Call.ID()).Logger()
		if why := otherGroupCall(o.Group, group, o.Call.IsVideo()); why != "" {
			clog.Info().Msg(why)
			return
		}
		why := "another call is already being tested: leaving this one alone"
		taken.Do(func() {
			why = "incoming group call"
			w.ours(o.Call.ID())
			leg := sess.NewLeg(o.Call, wa.DefaultRing, clog)
			inv.steps = o.Call.GroupSteps
			inv.offer = offerText(leg.Roster(), inv.steps())
			rings <- leg
		})
		clog.Info().Time("offered_at", o.At).Msg(why)
	})
	log.Info().Dur("answer_delay", a.delay).Bool("decline", a.decline).
		Msg("waiting for a group call: start a voice call in the group from another account, Ctrl+C to quit")

	var leg *wa.Leg
	select {
	case leg = <-rings:
	case <-ctx.Done():
		w.close()
		log.Info().Msg("interrupted before any call")
		return c, 1
	}
	rang := time.Now()
	at, result := a.decide(ctx, leg)
	info := probe.Verdict{
		{Info: true, Name: "group", What: masked},
		{Info: true, Name: "the offer held", What: inv.offer},
		result,
	}
	if at.IsZero() {
		defer w.close()
		over := time.Now()
		v := append(info, probe.Check{Info: true, Name: "end reason",
			What: fmt.Sprintf("%s, after %.1f s of ringing", orDefault(leg.EndReason(), "(empty)"), over.Sub(rang).Seconds())})
		v = append(append(v, w.signalling()...), inv.verdict(ctx, over, leg.EndReason(), time.Time{})...)
		v.Print(os.Stdout, answerGroupTitle, "Still note what each phone showed (docs/m8.md).")
		if !v.OK() {
			return c, 1
		}
		return c, 0
	}
	inv.accepted = at
	log.Info().Msg("answered")
	return testedCall{leg: leg, answered: at, title: answerGroupTitle, info: info, group: w, invite: inv,
		voices: listen(sess, leg, record, at, log)}, 0
}

// otherGroupCall is why -answer-group leaves a call in chat (wa.Offer.Group) alone, "" if it
// is a voice call in group.
func otherGroupCall(chat, group types.JID, video bool) string {
	switch {
	case chat != group:
		return "a call outside -answer-group's group: leaving it alone"
	case video:
		return "a video call in the group: leaving it alone (wa-test answers voice calls only)"
	}
	return ""
}

// invitedLeg is the part of a *wa.Leg decide uses.
type invitedLeg interface {
	Answer() error
	Reject() error
	EndLocally(reason string) bool
	Done() <-chan struct{}
}

// decide lets leg ring for the delay and then answers it at at; at is zero if it did not.
// result says what became of the ringing, and fails only if WhatsApp did not take our
// answer. An interrupt tells WhatsApp nothing: we are not in the call.
func (a groupAnswer) decide(ctx context.Context, leg invitedLeg) (at time.Time, result probe.Check) {
	result = probe.Check{Info: true, Name: "result"}
	delay := time.NewTimer(a.delay)
	defer delay.Stop()
	select {
	case <-leg.Done():
	case <-ctx.Done():
		leg.EndLocally("interrupted")
	case <-delay.C:
		if a.decline {
			result.What = fmt.Sprintf("declined after %s", a.delay)
			if err := leg.Reject(); err != nil {
				result.What += "; the reject failed: " + wa.MaskText(err.Error())
			}
			return at, result
		}
		at = time.Now()
		err := leg.Answer()
		if err == nil {
			result.What = fmt.Sprintf("answered after %s", a.delay)
			return at, result
		}
		at = time.Time{}
		if !errors.Is(err, wa.ErrEnded) {
			return at, probe.Check{Name: "result", What: "the answer failed: " + wa.MaskText(err.Error())}
		}
	}
	result.What = "not answered: the ringing ended first"
	return at, result
}

// groupInvite is what the verdict says about a call -answer-group took, answered or not.
type groupInvite struct {
	answer   groupAnswer
	watch    *groupWatch
	steps    func() []meowcaller.GroupStep // the call's
	offer    string                        // offerText
	accepted time.Time                     // our answer; zero without one
	log      zerolog.Logger
}

// offerText is what the offer brought: r and steps from right after it.
func offerText(r wa.Roster, steps []meowcaller.GroupStep) string {
	relay := "no relay (or an unreadable one: see the log)"
	for _, s := range steps {
		if s.Kind == meowcaller.GroupStepRelay {
			relay = "a relay"
		}
	}
	return fmt.Sprintf("%s; roster (transaction %d) %s, us %s; members' devices connected with a PID: %d", relay, r.Transaction,
		orDefault(r.States, "empty"), orDefault(r.Self, "not listed"), r.Connected)
}

// verdict is the lines about how the call came up and what followed its end at over with
// reason, for which it waits (exitWatch). heard is when the first voice came, zero if none did.
func (i *groupInvite) verdict(ctx context.Context, over time.Time, reason string, heard time.Time) probe.Verdict {
	line := func(name, what string) probe.Check { return probe.Check{Info: true, Name: name, What: what} }
	v := i.setup(heard)
	how := "our device tells WhatsApp nothing about a call it did not answer"
	switch {
	case !i.accepted.IsZero():
		how = "if our device left, it told WhatsApp (a terminate)"
	case i.answer.decline:
		how = "if our device declined, it told WhatsApp (a reject)"
	}
	return append(v, line("the call's end", how+"; "+i.afterExit(ctx, over, reason)))
}

// setup is the relays and keys the call got and how long the answer took to be heard:
// where they came from and when, counted from our accept; never their contents.
func (i *groupInvite) setup(heard time.Time) probe.Verdict {
	var relays, keys []string
	var media time.Time
	for _, s := range i.steps() {
		text := fmt.Sprintf("%s (transaction %d) %s", s.Source, s.TransactionID, i.since(s.At))
		switch s.Kind {
		case meowcaller.GroupStepRelay:
			if s.Repeat {
				text += ", the same as the one before"
			}
			relays = append(relays, text)
		case meowcaller.GroupStepKey:
			keys = append(keys, text)
		case meowcaller.GroupStepMedia:
			media = s.At
		}
	}
	out := probe.Verdict{
		{Info: true, Name: "relays from", What: orDefault(strings.Join(relays, "; "), "none")},
		{Info: true, Name: "keys from", What: orDefault(strings.Join(keys, "; "), "none")},
	}
	if i.accepted.IsZero() {
		return out
	}
	return append(out, probe.Check{Info: true, Name: "from our accept on",
		What: fmt.Sprintf("media started %s, first voice %s", i.since(media), i.since(heard))})
}

// since is t counted from our accept; without one it only says that it rang.
func (i *groupInvite) since(t time.Time) string {
	switch {
	case t.IsZero():
		return "never"
	case i.accepted.IsZero():
		return "while it rang"
	}
	return fmt.Sprintf("at %+.1f s", t.Sub(i.accepted).Seconds())
}

// afterExit waits until a terminate of the call came, at most exitWatch: one that did not
// end it here (by its reason: the times of both are the same then) came after we left on our
// own, and may mean that our leaving ended the call for everyone.
func (i *groupInvite) afterExit(ctx context.Context, over time.Time, reason string) string {
	i.log.Info().Dur("for", exitWatch).Msg("watching whether an end of the call reaches us; Ctrl+C to stop")
	deadline := time.NewTimer(exitWatch)
	defer deadline.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if s, ok := i.watch.end(); ok {
			if reason == cmp.Or(s.reason, wa.PeerHungUp) {
				return "a terminate ended it here: " + s.line
			}
			return fmt.Sprintf("a terminate reached us %.1f s after our end: %s", s.at.Sub(over).Seconds(), s.line)
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			return fmt.Sprintf("no terminate reached us within %s", exitWatch)
		case <-ctx.Done():
			return "interrupted before we could see whether a terminate follows"
		}
	}
}
