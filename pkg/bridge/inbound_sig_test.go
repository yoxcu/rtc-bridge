package bridge_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg/sigtest"
)

// The Signal leg (pkg/sigleg over a scripted sigtest.Call) through RunInbound, with
// the unit fakes for Matrix (export_test.go; sg3-plan S25).

const sigPeer = "Signal user 0123abcd"

func sigOptions() bridge.CallOptions {
	o := bridge.UnitOptions()
	o.Peer, o.Network, o.Video = sigPeer, bridge.Network{Name: "Signal"}, bridge.VideoNone
	return o
}

// startSig runs a Signal call whose fake connects ICE after iceDelay (0: at once). It
// returns once the leg's Proceed has run (sigleg.New runs it on a goroutine), so an end
// the test scripts next comes after our Answer went out, as in a real call.
func startSig(t *testing.T, ctx context.Context, iceDelay time.Duration) (*sigtest.Call, *bridge.UnitRun) {
	t.Helper()
	c := sigtest.New(sigtest.Options{ICEDelay: iceDelay})
	o := sigOptions()
	r := bridge.StartInbound(sigleg.New(ctx, c, o.Log), o)
	for deadline := time.Now().Add(5 * time.Second); c.Info().Proceeded.IsZero(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never proceeded")
		}
	}
	return c, r
}

func checkOutcome(t *testing.T, o bridge.Outcome, res bridge.Result, reason string) {
	t.Helper()
	if o.Result != res || o.Reason != reason {
		t.Errorf("outcome = %q (%q), want %q (%q)", o.Result, o.Reason, res, reason)
	}
}

func checkSigNotices(t *testing.T, r *bridge.UnitRun, end string) {
	t.Helper()
	want := []string{"Incoming Signal call from " + sigPeer, end}
	if got := r.Notices(); !slices.Equal(got, want) {
		t.Errorf("notices = %q, want %q", got, want)
	}
}

func checkSent(t *testing.T, c *sigtest.Call, want ...string) {
	t.Helper()
	if got := c.Sent(); !slices.Equal(got, want) {
		t.Errorf("sent to Signal = %q, want %q", got, want)
	}
}

func TestSignalDecline(t *testing.T) {
	c, r := startSig(t, context.Background(), 0)
	r.Rang(t)
	r.Decline()
	o := r.Wait(t)

	checkOutcome(t, o, bridge.Declined, "declined by @alice:hs")
	checkSigNotices(t, r, "Declined Signal call from "+sigPeer)
	checkSent(t, c, "answer", "hangup")
	if !slices.Contains(c.Calls(), "hangup declined in Matrix") {
		t.Errorf("calls = %q, want the Matrix decline's Hangup", c.Calls())
	}
}

func TestSignalAnsweredElsewhere(t *testing.T) {
	c, r := startSig(t, context.Background(), 0)
	r.Rang(t)
	c.Finish(sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "rtp data"})
	o := r.Wait(t)

	checkOutcome(t, o, bridge.CallerGone, "signal: "+bridge.AnsweredElsewhere)
	checkSigNotices(t, r, "Signal call from "+sigPeer+" answered on another device")
	checkSent(t, c, "answer")
}

func TestSignalDeclinedElsewhere(t *testing.T) {
	c, r := startSig(t, context.Background(), 0)
	r.Rang(t)
	c.Finish(sig.End{Kind: sig.EndDeclinedElsewhere, Device: 1, Via: "rtp data"})
	o := r.Wait(t)

	checkOutcome(t, o, bridge.CallerGone, "signal: declined on another device (1) via rtp data")
	checkSigNotices(t, r, "Missed Signal call from "+sigPeer)
	checkSent(t, c, "answer")
}

// Ctrl+C (the run's ctx and the leg's) while Answer waits for ICE: the call is dropped
// silently, and the core sees the leg end (CallerGone), not a failure.
func TestSignalInterruptedDuringAnswer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, r := startSig(t, ctx, -1)
	r.Rang(t)
	r.Join()
	for deadline := time.Now().Add(5 * time.Second); !slices.Contains(c.Calls(), "accept"); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never accepted")
		}
	}
	r.Cancel()
	cancel()
	o := r.Wait(t)

	checkOutcome(t, o, bridge.CallerGone, "signal: dropped: interrupted")
	checkSigNotices(t, r, "Missed Signal call from "+sigPeer)
	checkSent(t, c, "answer")
	if e := c.End(); e.Kind != sig.EndDropped || e.SentHangup || !strings.Contains(e.Reason, "interrupted") {
		t.Errorf("End = %+v, want a silent drop", e)
	}
}
