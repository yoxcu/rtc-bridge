package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// -answer-group answers a voice call of its own kind: with the other ways to get a call it
// is refused before the session is opened, as are its own flags without it.
func TestWATestAnswerGroupUsage(t *testing.T) {
	for args, want := range map[string]string{
		"-answer-group wrb-m8-b -dial +4917312345678":        "-answer-group takes none of",
		"-answer-group wrb-m8-b -from +4917312345678":        "-answer-group takes none of",
		"-answer-group wrb-m8-b -dial-group wrb-m8-b":        "-answer-group takes none of",
		"-answer-group wrb-m8-b -video":                      "-answer-group takes none of",
		"-watch -answer-group wrb-m8-b":                      "-answer-group do not apply to -watch",
		"-from +4917312345678 -decline":                      "-decline only applies with -answer-group",
		"-dial-group wrb-m8-b -decline":                      "-decline only applies with -answer-group",
		"-answer-group wrb-m8-b -decline -pause-media never": "never", // its flags pass; stopped before the session
	} {
		// A check that let the flags through must not reach WhatsApp: no session opens here.
		args := append(strings.Fields(args), "-db", filepath.Join(t.TempDir(), "missing", "x.db"))
		code, text := stderrOf(t, func() int { return runWATest(args) })
		if code != 2 || !strings.Contains(text, want) {
			t.Errorf("%q: exit %d, %q, want %q", args, code, text, want)
		}
	}
}

// Only a voice call in the named group is taken.
func TestOtherGroupCall(t *testing.T) {
	for _, c := range []struct {
		name  string
		chat  types.JID
		video bool
		want  string
	}{
		{"the group's voice call", watchNew, false, ""},
		{"the group's video call", watchNew, true, "a video call in the group"},
		{"another group's", watchGroup, false, "outside -answer-group's group"},
		{"a 1:1 call", types.EmptyJID, false, "outside -answer-group's group"},
	} {
		if got := otherGroupCall(c.chat, watchNew, c.video); (got == "") != (c.want == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// inviteLeg is an invitedLeg that notes what is done to it.
type inviteLeg struct {
	done chan struct{}
	did  string
	err  error // Answer's and Reject's
}

func (l *inviteLeg) Answer() error              { l.did += "answer"; return l.err }
func (l *inviteLeg) Reject() error              { l.did += "reject"; return l.err }
func (l *inviteLeg) EndLocally(why string) bool { l.did += "local end: " + why; return true }
func (l *inviteLeg) Done() <-chan struct{}      { return l.done }

// After the delay the call is answered or declined, once; a call that ended before is
// neither, and Ctrl+C ends it without a stanza. Only an answer that failed fails the run.
func TestGroupAnswerDecide(t *testing.T) {
	const delay = 5 * time.Second
	for _, c := range []struct {
		name     string
		decline  bool
		endAfter time.Duration // the call ends by itself
		stop     time.Duration // Ctrl+C
		err      error
		did      string
		answered bool
		result   string
		fails    bool
	}{
		{name: "answer", did: "answer", answered: true, result: "answered after 5s"},
		{name: "decline", decline: true, did: "reject", result: "declined after 5s"},
		{name: "decline not sent", decline: true, err: errors.New("no socket"), did: "reject", result: "declined after 5s; the reject failed: no socket"},
		{name: "ended first", endAfter: time.Second, result: "not answered: the ringing ended first"},
		{name: "ended at the answer", err: wa.ErrEnded, did: "answer", result: "not answered: the ringing ended first"},
		{name: "interrupted", stop: time.Second, did: "local end: interrupted", result: "not answered: the ringing ended first"},
		{name: "answer refused", err: errors.New("no socket"), did: "answer", result: "the answer failed: no socket", fails: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				leg := &inviteLeg{done: make(chan struct{}), err: c.err}
				if c.endAfter > 0 {
					time.AfterFunc(c.endAfter, func() { close(leg.done) })
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if c.stop > 0 {
					time.AfterFunc(c.stop, cancel)
				}
				start := time.Now()
				at, result := groupAnswer{delay: delay, decline: c.decline}.decide(ctx, leg)
				if leg.did != c.did || at.IsZero() == c.answered || result.What != c.result || (result.Info || result.Pass) == c.fails {
					t.Errorf("did %q, answered at %v, result %+v", leg.did, at, result)
				}
				if c.answered && at.Sub(start) != delay {
					t.Errorf("answered after %s", at.Sub(start))
				}
			})
		})
	}
}

// The verdict says what the offer held, where relays and keys came from and when, counted
// from our accept, and whether a terminate followed our exit; nothing names a number.
func TestGroupInviteVerdict(t *testing.T) {
	steps := []meowcaller.GroupStep{{Kind: meowcaller.GroupStepRelay, Source: "offer", TransactionID: 1}}
	if got, want := offerText(wa.Roster{Transaction: 1, States: "connected:1,outgoing:1", Self: "outgoing", Connected: 1}, steps),
		"a relay; roster (transaction 1) connected:1,outgoing:1, us outgoing; members' devices connected with a PID: 1"; got != want {
		t.Errorf("offer %q, want %q", got, want)
	}
	if got := offerText(wa.Roster{}, nil); !strings.HasPrefix(got, "no relay") || !strings.Contains(got, "us not listed") {
		t.Errorf("empty offer %q", got)
	}

	member := types.NewADJID(watchPN.User, 0, 2)
	masked := "pn-" + logid.Hash(watchPN.User) + ":2@s.whatsapp.net"
	terminate := func(call, reason string) *events.CallTerminate {
		return &events.CallTerminate{BasicCallMeta: types.BasicCallMeta{From: member, CallID: call}, Reason: reason}
	}
	for _, c := range []struct {
		name      string
		answered  bool
		decline   bool
		reason    string        // our leg's end
		terminate time.Duration // after the end; negative: none
		why       string        // the terminate's reason
		stop      time.Duration // Ctrl+C while watching
		took      time.Duration
		end       string
	}{
		{name: "we left, nothing follows", answered: true, reason: "max duration reached", terminate: -1, took: exitWatch,
			end: "if our device left, it told WhatsApp (a terminate); no terminate reached us within 30s"},
		{name: "we left, the call ends", answered: true, reason: "max duration reached", terminate: 420 * time.Millisecond,
			why: "group_call_ended", took: 500 * time.Millisecond,
			end: "if our device left, it told WhatsApp (a terminate); a terminate reached us 0.4 s after our end: terminate from " + masked + " (group_call_ended)"},
		{name: "ended by a terminate", answered: true, reason: "group_call_ended", terminate: 50 * time.Millisecond, why: "group_call_ended", took: 100 * time.Millisecond,
			end: "if our device left, it told WhatsApp (a terminate); a terminate ended it here: terminate from " + masked + " (group_call_ended)"},
		{name: "declined, the call goes on", decline: true, reason: "rejected", terminate: -1, took: exitWatch,
			end: "if our device declined, it told WhatsApp (a reject); no terminate reached us within 30s"},
		{name: "ended by a plain terminate, unanswered", reason: wa.PeerHungUp, terminate: 50 * time.Millisecond, took: 100 * time.Millisecond,
			end: "our device tells WhatsApp nothing about a call it did not answer; a terminate ended it here: terminate from " + masked},
		{name: "interrupted", answered: true, reason: "interrupted", terminate: -1, stop: 3 * time.Second, took: 3 * time.Second,
			end: "if our device left, it told WhatsApp (a terminate); interrupted before we could see whether a terminate follows"},
		{name: "answered elsewhere", reason: bridge.AnsweredElsewhere, terminate: -1, took: exitWatch,
			end: "our device tells WhatsApp nothing about a call it did not answer; no terminate reached us within 30s"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cli := watchClient(t)
			w := watchGroupCall(wa.Observe(cli, zerolog.Nop()), true)
			defer w.close()
			w.ours("C1")
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				at := func(s float64) time.Time { return start.Add(time.Duration(s * float64(time.Second))) }
				inv := &groupInvite{answer: groupAnswer{decline: c.decline}, watch: w, log: zerolog.Nop(), steps: func() []meowcaller.GroupStep {
					return []meowcaller.GroupStep{
						{At: at(-5), Kind: meowcaller.GroupStepRelay, Source: "offer", TransactionID: 1},
						{At: at(0.4), Kind: meowcaller.GroupStepRelay, Source: "group_update", TransactionID: 2, Repeat: true},
						{At: at(0.6), Kind: meowcaller.GroupStepKey, Source: masked, TransactionID: 2},
						{At: at(0.7), Kind: meowcaller.GroupStepMedia},
					}
				}}
				var heard time.Time
				if c.answered {
					inv.accepted, heard = start, at(1.25)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if c.stop > 0 {
					time.AfterFunc(c.stop, cancel)
				}
				w.handle(terminate("C2", "another call's"))
				if c.terminate >= 0 {
					// Its event can reach the watch just after the leg ended.
					time.AfterFunc(c.terminate, func() { w.handle(terminate("C1", c.why)) })
				}
				v := inv.verdict(ctx, start, c.reason, heard)
				if took := time.Since(start); took != c.took {
					t.Errorf("watched for %s, want %s", took, c.took)
				}
				want := map[string]string{
					"relays from":        "offer (transaction 1) at -5.0 s; group_update (transaction 2) at +0.4 s, the same as the one before",
					"keys from":          masked + " (transaction 2) at +0.6 s",
					"from our accept on": "media started at +0.7 s, first voice at +1.2 s",
					"the call's end":     c.end,
				}
				if !c.answered {
					want["relays from"] = "offer (transaction 1) while it rang; group_update (transaction 2) while it rang, the same as the one before"
					want["keys from"] = masked + " (transaction 2) while it rang"
					delete(want, "from our accept on")
				}
				if len(v) != len(want) || !v.OK() {
					t.Errorf("%d lines, want %d", len(v), len(want))
				}
				for name, text := range want {
					if got := find(v, name).What; got != text {
						t.Errorf("%s: %q\nwant %q", name, got, text)
					}
				}
				var b strings.Builder
				v.Print(&b, answerGroupTitle, "")
				if strings.Contains(b.String(), watchPN.User) || strings.Contains(b.String(), "@g.us") {
					t.Errorf("a number or a group in:\n%s", b.String())
				}
			})
		})
	}
	none := (&groupInvite{accepted: t0, steps: func() []meowcaller.GroupStep { return nil }}).setup(time.Time{})
	if got := find(none, "from our accept on").What; got != "media started never, first voice never" || find(none, "keys from").What != "none" {
		t.Errorf("nothing came: %+v", none)
	}
}
