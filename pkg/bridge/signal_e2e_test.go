//go:build e2e

package bridge_test

// The local end-to-end of sg3-plan S29 (SD54): RunInbound with the real Matrix leg (the
// bot is the harness user alice), a Signal leg (pkg/sigleg over a scripted
// sigtest.Call: it says 440 Hz once our accept went out and records what it gets), and
// bob as the human, through lk-test (660 Hz) or raw client-API requests. The harness
// script /home/vscode/.cache/m0-local/tests/sg3/e2e.sh sets the environment of
// e2e_test.go and runs only TestSignalE2E (m3's -run TestE2E does not match it).
//
// Every call is VideoNone, as sig-test -bridge's (SD50). Each scenario checks the
// Result and the end notice, the ring in bob's /notifications, the bot's call.member {}
// afterwards, and what the fake was asked to send to the caller (sigtest.Call.Sent).
//
// TestSignalOutboundE2E is sg4-plan S38 (SD70): RunOutbound with the same Matrix leg,
// dialling a scripted multi-device callee over sigtest.Net (real sig.Endpoints and
// real pion ICE over the host's interfaces) as sig-test -bridge's !call does, run by
// /home/vscode/.cache/m0-local/tests/sg4/e2e.sh (-run TestSignalOutboundE2E, which
// sg3's -run TestSignalE2E does not match).
//
// The calls with cameras are signal_video_e2e_test.go's.

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg/sigtest"
)

func TestSignalE2E(t *testing.T) {
	s := &sigE2E{bridge.NewE2E(t, "sg3")}

	// Each scenario starts from an empty call; they run in this order.
	t.Run("1 answer, audio both ways, everyone left", s.testAnswerAudio)
	t.Run("2 join before ICE connects", s.testJoinBeforeICE)
	t.Run("3 matrix decline", s.testDecline)
	t.Run("4 signal's ring timeout", s.testSignalRingTimeout)
	t.Run("5 caller gone while ringing", s.testCallerGone)
	t.Run("6 answered elsewhere while ringing", s.testAnsweredElsewhere)
	t.Run("7 declined elsewhere", s.testDeclinedElsewhere)
	t.Run("8 interrupted before the join", s.testInterrupted)
	t.Run("9 ICE fails after the join, before the accept", s.testICEFailsBeforeAccept)
	t.Run("10 decline racing answered elsewhere", s.testDeclineRacingAnsweredElsewhere)
	t.Run("11 caller hangs up after the answer", s.testCallerGoneAfterAnswer)
	t.Run("12 human already in the call", s.testAlreadyPresent)
	t.Run("13 decline racing the caller's hangup", s.testDeclineRacingHangup)
	t.Run("14 ICE fails after the answer", s.testICEFailsAfterAnswer)
	t.Run("15 join and leave within the ICE delay", s.testJoinLeaveBeforeICE)
	t.Run("16 ctrl+c during answer's wait", s.testInterruptedDuringAnswer)
}

const (
	sigRing    = 60 * time.Second
	sigICEWait = 3 * time.Second // the fake's ICE delay in scenarios 2 and 15
)

type sigE2E struct{ x *bridge.E2E }

// sigRun is one call: the run and its fake Signal call.
type sigRun struct {
	*bridge.E2ERun
	call   *sigtest.Call // inbound: the caller; nil for an outgoing run (sigOut)
	mode   bridge.VideoMode
	noCams int // the Matrix log's "no camera track" lines before the call
}

// start waits for an empty call, then runs a Signal call scripted by opts.
func (s *sigE2E) start(t *testing.T, opts sigtest.Options, ringTimeout time.Duration) *sigRun {
	t.Helper()
	s.x.WaitEmpty(t)
	return s.startBusy(t, opts, ringTimeout)
}

// startBusy runs a Signal call without waiting for an empty one. The leg is made as
// sig-test -bridge makes it: sigleg.New with the run's context, which proceeds at once.
func (s *sigE2E) startBusy(t *testing.T, opts sigtest.Options, ringTimeout time.Duration) *sigRun {
	t.Helper()
	call := sigtest.New(opts)
	return s.startCall(t, call, call, ringTimeout, bridge.VideoNone)
}

// startCall runs call in mode, with far as what the leg sees of it.
func (s *sigE2E) startCall(t *testing.T, call *sigtest.Call, far sigleg.Call, ringTimeout time.Duration, mode bridge.VideoMode) *sigRun {
	t.Helper()
	r := &sigRun{call: call, mode: mode, noCams: s.x.NoCameraLines()}
	o := bridge.CallOptions{Peer: sigPeer, Network: sigleg.Network, RingTimeout: ringTimeout, Video: mode}
	r.E2ERun = s.x.StartInboundBusy(t, o, func(ctx context.Context, log zerolog.Logger) bridge.InboundLeg {
		return sigleg.New(ctx, far, log)
	})
	return r
}

// ring waits for the call's ring in bob's /notifications and checks it, then (VideoNone) for the
// Matrix leg's VideoNone publish (the "no camera track" line, logged once LiveKit is up,
// which can come after the ring), so a scripted end comes in the same state every run.
func (s *sigE2E) ring(t *testing.T, r *sigRun, lifetime time.Duration) id.EventID {
	t.Helper()
	ring := s.x.Ring(t, r.Started(), lifetime, r.mode)
	if r.mode != bridge.VideoNone {
		return ring
	}
	bridge.E2EWaitFor(t, "the Matrix leg's VideoNone publish", 10*time.Second,
		func() bool { return s.x.NoCameraLines() > r.noCams })
	return ring
}

// wait waits for the outcome, then checks that this call's join logged the VideoNone line
// if it is one, and that the bot left the call.
func (s *sigE2E) wait(t *testing.T, r *sigRun, timeout time.Duration) bridge.Outcome {
	t.Helper()
	out := r.Wait(t, timeout)
	want := 0
	if r.mode == bridge.VideoNone {
		want = 1
	}
	if n := s.x.NoCameraLines() - r.noCams; n != want {
		t.Errorf("%d \"no camera track: this call bridges no video\" lines for this call, want %d", n, want)
	}
	s.x.CheckLeft(t)
	return out
}

func (s *sigE2E) notices(t *testing.T, r *sigRun, end string) {
	t.Helper()
	s.x.CheckNotices(t, r.Started(), "Incoming Signal call from "+sigPeer, end)
}

func sigEnded(out bridge.Outcome) string {
	return fmt.Sprintf("Signal call from %s ended after %s", sigPeer, bridge.MinSec(out.Ended.Sub(out.Answered)))
}

const (
	sigMissed    = "Missed Signal call from " + sigPeer
	sigDeclined  = "Declined Signal call from " + sigPeer
	sigElsewhere = "Signal call from " + sigPeer + " answered on another device"
)

func checkCalls(t *testing.T, c *sigtest.Call, want ...string) {
	t.Helper()
	if got := c.Calls(); !slices.Equal(got, want) {
		t.Errorf("calls to the Signal call = %q, want %q", got, want)
	}
}

// waitCalled waits (1 ms polls) until the leg called what on the fake, and returns when
// it saw that.
func waitCalled(t *testing.T, c *sigtest.Call, what string, timeout time.Duration) time.Time {
	t.Helper()
	for deadline := time.Now().Add(timeout); !slices.Contains(c.Calls(), what); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %q (calls %q)", what, c.Calls())
		}
	}
	return time.Now()
}

func waitSent(t *testing.T, c *sigtest.Call, what string, timeout time.Duration) {
	t.Helper()
	bridge.E2EWaitFor(t, "sent "+what, timeout, func() bool { return slices.Contains(c.Sent(), what) })
}

// stillOpen checks that the fake's Ended had not closed when the outcome came (the end
// was decided, but the core could not have seen it through Done).
func stillOpen(t *testing.T, c *sigtest.Call) {
	t.Helper()
	select {
	case <-c.Ended():
		t.Error("the Signal call's Ended closed before the outcome: the race was not run")
	default:
	}
}

// 1: bob joins with lk-test (660 Hz) after the ring; ICE is up, so the accept goes out
// at once; audio flows both ways; bob's leave ends the call with our Hangup.
func (s *sigE2E) testAnswerAudio(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	lkt, dir := s.x.LKTest(t, "sg3-answer", 15*time.Second)
	waitSent(t, r.call, "accept", 20*time.Second)
	out := s.wait(t, r, 90*time.Second)
	lkt.Wait(t)

	checkOutcome(t, out, bridge.Answered, "everyone left the Matrix call")
	if out.FirstJoin.IsZero() || out.Answered.Sub(out.FirstJoin) > 2*time.Second {
		t.Errorf("answered %v after the first join (first join at %v)", out.Answered.Sub(out.FirstJoin), out.FirstJoin)
	}
	if out.Ready.IsZero() || out.Rang.IsZero() {
		t.Errorf("ready %v, rang %v: want both set", out.Ready, out.Rang)
	}
	checkCalls(t, r.call, "proceed", "accept", "hangup everyone left the Matrix call")
	checkSent(t, r.call, "answer", "accept", "hangup")
	s.notices(t, r, sigEnded(out))

	heard := r.call.Recorded()
	t.Logf("the fake Signal call recorded %.1f s after the accept", media.Duration(len(heard)).Seconds())
	bridge.E2ETone(t, "fake Signal call (what the caller hears)", bridge.E2ETrim(heard, 3*time.Second, time.Second),
		bridge.E2EHumanHz, bridge.E2ECallerHz)
	rec := botRecording(t, dir)
	bridge.E2ETone(t, "lk-test recording (what the human hears)", bridge.E2ETrim(rec, 2*time.Second, time.Second),
		bridge.E2ECallerHz, bridge.E2EHumanHz)
}

// botRecording is lk-test's recording in dir of the bot's microphone.
func botRecording(t *testing.T, dir string) []float32 {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's track)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("lk-test recorded %.1f s of the bot's track (%s)", media.Duration(len(rec)).Seconds(), filepath.Base(files[0]))
	return rec
}

// 2: bob joins while ICE is not up: the accept is held until ICE connects 3 s later,
// and only then does Answer return.
func (s *sigE2E) testJoinBeforeICE(t *testing.T) {
	r := s.start(t, sigtest.Options{ICEDelay: -1}, sigRing)
	s.ring(t, r, sigRing)
	key := s.x.RawJoin(t)
	waitCalled(t, r.call, "accept", 10*time.Second)
	time.Sleep(sigICEWait)
	if slices.Contains(r.call.Sent(), "accept") {
		t.Error("the accept went out before ICE connected")
	}
	r.call.ConnectICE()
	waitSent(t, r.call, "accept", 5*time.Second)
	s.x.RawLeave(t, key)
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Answered, "everyone left the Matrix call")
	if d := out.Answered.Sub(out.FirstJoin); d < sigICEWait || d > sigICEWait+500*time.Millisecond {
		t.Errorf("answered %v after the first join, want the fake's %v ICE delay", d, sigICEWait)
	}
	if l := r.Line("signal accept went out once ICE connected"); l == nil {
		t.Error("no answer_wait_s line")
	} else if w, _ := l["answer_wait_s"].(float64); w < sigICEWait.Seconds() || w > sigICEWait.Seconds()+0.5 {
		t.Errorf("answer_wait_s = %v, want about %v", l["answer_wait_s"], sigICEWait.Seconds())
	}
	checkCalls(t, r.call, "proceed", "accept", "hangup everyone left the Matrix call")
	checkSent(t, r.call, "answer", "accept", "hangup")
	s.notices(t, r, sigEnded(out))
}

// 3: bob declines the ring: our Hangup stops the ring on every device.
func (s *sigE2E) testDecline(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	ring := s.ring(t, r, sigRing)
	s.x.Decline(t, ring)
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Declined, "declined by "+string(s.x.Human()))
	if out.Err != nil {
		t.Errorf("Err = %v", out.Err)
	}
	checkCalls(t, r.call, "proceed", "hangup declined in Matrix")
	checkSent(t, r.call, "answer", "hangup")
	s.notices(t, r, sigDeclined)
}

// 4: Signal's ring timer (the fake's EndTimeout 5 s after the start) ends the call
// before the core's 10 s: caller gone, nothing sent.
func (s *sigE2E) testSignalRingTimeout(t *testing.T) {
	r := s.start(t, sigtest.Options{}, 10*time.Second)
	s.ring(t, r, 10*time.Second)
	time.Sleep(time.Until(r.Started().Add(5 * time.Second)))
	r.call.Finish(sig.End{Kind: sig.EndTimeout})
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "signal: ring timeout")
	if d := out.Ended.Sub(out.Rang); d >= 10*time.Second {
		t.Errorf("ended %v after the ring: the core's ring timeout came first", d)
	}
	checkCalls(t, r.call, "proceed")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigMissed)
}

// 5: the caller hangs up while the room rings.
func (s *sigE2E) testCallerGone(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	r.call.Finish(sig.End{Kind: sig.EndRemote, Via: "signalling"})
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "signal: remote hangup via signalling")
	checkCalls(t, r.call, "proceed")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigMissed)
}

// 6: the phone answers while the room rings: the bot leaves the call within a second,
// so Element stops ringing.
func (s *sigE2E) testAnsweredElsewhere(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	r.call.Finish(sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "rtp data"})
	t.Logf("the bot left the call %v after the phone's answer", s.x.WaitLeft(t, time.Second).Round(time.Millisecond))
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "signal: "+bridge.AnsweredElsewhere)
	checkCalls(t, r.call, "proceed")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigElsewhere)
}

// 7: the phone declines while the room rings.
func (s *sigE2E) testDeclinedElsewhere(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	r.call.Finish(sig.End{Kind: sig.EndDeclinedElsewhere, Device: 1, Via: "rtp data"})
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "signal: declined on another device (1) via rtp data")
	checkCalls(t, r.call, "proceed")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigMissed)
}

// 8: Ctrl+C before anyone joined: the bot leaves, the phone rings on.
func (s *sigE2E) testInterrupted(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	r.Cancel()
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Interrupted, "interrupted")
	checkCalls(t, r.call, "proceed")
	checkSent(t, r.call, "answer")
	if e := r.call.End(); e.Kind != 0 {
		t.Errorf("End = %+v, want the call left ringing", e)
	}
	s.notices(t, r, sigMissed)
}

// 9: bob joins while ICE is not up, and ICE fails before the held accept went out:
// nothing is sent, the caller is gone.
func (s *sigE2E) testICEFailsBeforeAccept(t *testing.T) {
	r := s.start(t, sigtest.Options{ICEDelay: -1}, sigRing)
	s.ring(t, r, sigRing)
	s.x.RawJoin(t)
	waitCalled(t, r.call, "accept", 10*time.Second)
	r.call.FailICE()
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "signal: ICE failed")
	checkCalls(t, r.call, "proceed", "accept")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigMissed)
}

// 10: the phone answers, and bob's decline arrives before the core saw the end (the
// fake's Ended closes 10 s after the decision): Reject sends nothing, and the call is
// the phone's.
func (s *sigE2E) testDeclineRacingAnsweredElsewhere(t *testing.T) {
	r := s.start(t, sigtest.Options{EndedLag: 10 * time.Second}, sigRing)
	ring := s.ring(t, r, sigRing)
	r.call.Finish(sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "rtp data"})
	s.x.Decline(t, ring)
	out := s.wait(t, r, 15*time.Second)
	stillOpen(t, r.call)

	checkOutcome(t, out, bridge.CallerGone, "signal: "+bridge.AnsweredElsewhere)
	checkCalls(t, r.call, "proceed", "hangup declined in Matrix")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigElsewhere)
}

// 11: the caller hangs up during the call: nothing sent back.
func (s *sigE2E) testCallerGoneAfterAnswer(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	s.x.RawJoin(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	time.Sleep(2 * time.Second)
	r.call.Finish(sig.End{Kind: sig.EndRemote, Via: "signalling"})
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Answered, "signal: remote hangup via signalling")
	checkCalls(t, r.call, "proceed", "accept")
	checkSent(t, r.call, "answer", "accept")
	s.notices(t, r, sigEnded(out))
}

// 12: bob is in the call before the bot joins: answered at once, with no ring.
func (s *sigE2E) testAlreadyPresent(t *testing.T) {
	s.x.WaitEmpty(t)
	key := s.x.RawJoin(t)
	r := s.startBusy(t, sigtest.Options{}, sigRing)
	waitSent(t, r.call, "accept", 15*time.Second)
	s.x.RawLeave(t, key)
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Answered, "everyone left the Matrix call")
	if !out.Rang.IsZero() {
		t.Errorf("rang at %v, want no ring", out.Rang)
	}
	checkCalls(t, r.call, "proceed", "accept", "hangup everyone left the Matrix call")
	checkSent(t, r.call, "answer", "accept", "hangup")
	s.notices(t, r, sigEnded(out))
}

// 13: the caller hangs up, and bob's decline arrives before the core saw the end: still
// Declined, but Reject sent nothing (sent_hangup=false).
func (s *sigE2E) testDeclineRacingHangup(t *testing.T) {
	r := s.start(t, sigtest.Options{EndedLag: 10 * time.Second}, sigRing)
	ring := s.ring(t, r, sigRing)
	r.call.Finish(sig.End{Kind: sig.EndRemote, Via: "signalling"})
	s.x.Decline(t, ring)
	out := s.wait(t, r, 15*time.Second)
	stillOpen(t, r.call)

	checkOutcome(t, out, bridge.Declined, "declined by "+string(s.x.Human()))
	if e := r.call.End(); e.Kind != sig.EndRemote || e.SentHangup {
		t.Errorf("End = %+v, want the caller's hangup with sent_hangup=false", e)
	}
	checkCalls(t, r.call, "proceed", "hangup declined in Matrix")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigDeclined)
}

// 14: our ICE fails during the call: pkg/sig sends NORMAL (sent_hangup=true), and the
// core does not hang up an ended leg again.
func (s *sigE2E) testICEFailsAfterAnswer(t *testing.T) {
	r := s.start(t, sigtest.Options{}, sigRing)
	s.ring(t, r, sigRing)
	s.x.RawJoin(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	time.Sleep(2 * time.Second)
	r.call.FailICE()
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Answered, "signal: ICE failed, hangup sent")
	if e := r.call.End(); !e.SentHangup {
		t.Errorf("End = %+v, want sent_hangup=true", e)
	}
	checkCalls(t, r.call, "proceed", "accept")
	checkSent(t, r.call, "answer", "accept", "hangup")
	s.notices(t, r, sigEnded(out))
}

// 15 (SR27): bob joins and leaves while ICE is not up. The held accept cannot be taken
// back: it goes out when ICE connects 3 s later, Answer returns nil, and the leave
// already queued ends the call with our Hangup.
func (s *sigE2E) testJoinLeaveBeforeICE(t *testing.T) {
	r := s.start(t, sigtest.Options{ICEDelay: -1}, sigRing)
	s.ring(t, r, sigRing)
	key := s.x.RawJoin(t)
	accepted := waitCalled(t, r.call, "accept", 10*time.Second)
	s.x.RawLeave(t, key)
	time.Sleep(time.Until(accepted.Add(sigICEWait)))
	r.call.ConnectICE()
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.Answered, "everyone left the Matrix call")
	checkCalls(t, r.call, "proceed", "accept", "hangup everyone left the Matrix call")
	checkSent(t, r.call, "answer", "accept", "hangup")
	s.notices(t, r, sigEnded(out))
}

// 16: Ctrl+C while Answer waits for ICE: the leg drops the call silently, and the core
// sees the caller gone.
func (s *sigE2E) testInterruptedDuringAnswer(t *testing.T) {
	r := s.start(t, sigtest.Options{ICEDelay: -1}, sigRing)
	s.ring(t, r, sigRing)
	s.x.RawJoin(t)
	waitCalled(t, r.call, "accept", 10*time.Second)
	r.Cancel()
	out := s.wait(t, r, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "signal: dropped: interrupted")
	if e := r.call.End(); e.Kind != sig.EndDropped || e.SentHangup {
		t.Errorf("End = %+v, want a silent drop", e)
	}
	checkCalls(t, r.call, "proceed", "accept", "drop interrupted")
	checkSent(t, r.call, "answer")
	s.notices(t, r, sigMissed)
}

// TestSignalOutboundE2E: an outgoing Signal call per scenario, dialled for bob's join
// to a callee with three devices: 1 (Desktop-like: proceeds at once), 3 (phone-like:
// proceeds after 2 s) and 4 (never proceeds, it only rings: signal-cli,
// mautrix-signal). Each scenario checks the Result and the notices, the ring in bob's
// /notifications, the bot's call.member {} afterwards, the "no camera track" line,
// every device's End and our call's (SD61's sent rule).
func TestSignalOutboundE2E(t *testing.T) {
	s := &sigE2E{bridge.NewE2E(t, "sg4")}

	// Each scenario starts from an empty call; they run in this order.
	t.Run("1 accept on 1 while 3 and 4 ring, ringback, audio both ways, everyone left", s.testOutAnswerAudio)
	t.Run("2 accept on 3 while 1 is connected", s.testOutAcceptPhone)
	t.Run("3 decline on 1", s.testOutDeclineDesktop)
	t.Run("4 decline on 3", s.testOutDeclinePhone)
	t.Run("5 busy from 1", s.testOutBusy)
	t.Run("6 need permission from 1", s.testOutNeedPermission)
	t.Run("7 ring-out", s.testOutRingOut)
	t.Run("8 bob leaves while signal rings", s.testOutLeftWhileRinging)
	t.Run("9 ctrl+c while signal rings", s.testOutInterrupted)
	t.Run("10 the offer's send refused", s.testOutOfferRefused)
	t.Run("11 the callee hangs up after the answer", s.testOutCalleeHangsUp)
	t.Run("12 a ring decline in matrix before the join", s.testOutRingDeclined)
}

const (
	sigPhonePause  = 2 * time.Second  // device 3's delay before it proceeds
	sigAcceptAfter = 10 * time.Second // scenario 1: a whole ringback burst (1 s every 5 s) before the accept
	sigOutLeft     = 2 * time.Second  // scenario 8: every device stops ringing within this of bob's leave
)

// sigDevices are the callee's devices: d1 is device 1's script, d3 device 3's (with
// its 2 s before the proceed), and device 4 only rings.
func sigDevices(d1, d3 sigtest.Script) map[sig.DeviceID]sigtest.Script {
	d3.Proceed = sigPhonePause
	return map[sig.DeviceID]sigtest.Script{1: d1, 3: d3, 4: {Do: sigtest.Ignore}}
}

// sigOut is one outgoing call: the run, the Net it dials and our call from Dial.
type sigOut struct {
	*sigRun
	net    *sigtest.Net
	callee *outSig // outbound_sig_test.go's device helpers over net (only net is set)

	mu   sync.Mutex
	ours *sig.Call
}

// dial waits for an empty call, then runs an outgoing call to a Net with devices
// (refuse: the server's answer to the offer). The Dialer is sig-test -bridge's: Dial
// with RunOutbound's context, and sigleg.NewOutbound with the call ID in its log.
func (s *sigE2E) dial(t *testing.T, devices map[sig.DeviceID]sigtest.Script, refuse error, dialTimeout time.Duration) *sigOut {
	t.Helper()
	return s.dialMode(t, sigtest.NetOptions{Devices: devices, RefuseOffer: refuse}, dialTimeout, bridge.VideoNone)
}

// dialMode is dial in mode, over a Net of no.
func (s *sigE2E) dialMode(t *testing.T, no sigtest.NetOptions, dialTimeout time.Duration, mode bridge.VideoMode) *sigOut {
	t.Helper()
	s.x.WaitEmpty(t)
	no.Video = mode != bridge.VideoNone
	no.Log = zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.InfoLevel)
	n, err := sigtest.NewNet(no)
	if err != nil {
		t.Fatal(err)
	}
	// Registered before n.Close, so it runs after it: every script is done.
	t.Cleanup(func() {
		for _, d := range n.Devices() {
			if errs := d.Errors(); len(errs) != 0 {
				t.Errorf("device %d's script failed: %q", d.ID, errs)
			}
		}
	})
	t.Cleanup(n.Close) // after the run returned (launch's cleanup comes first)
	r := &sigOut{sigRun: &sigRun{mode: mode, noCams: s.x.NoCameraLines()}, net: n, callee: &outSig{net: n}}
	o := bridge.CallOptions{Peer: sigPeer, Network: sigleg.Network, RingTimeout: sigRing, Video: mode}
	o.Network.DialTimeout = dialTimeout
	r.E2ERun = s.x.StartOutbound(t, o, func(log zerolog.Logger) bridge.Dialer {
		return func(ctx context.Context, video bool) (bridge.OutboundLeg, error) {
			c, err := n.Dial(ctx, video)
			if err != nil {
				return nil, err // not a typed-nil leg
			}
			r.mu.Lock()
			r.ours = c
			r.mu.Unlock()
			return sigleg.NewOutbound(c, log.With().Stringer("call", c.ID()).Logger()), nil
		}
	})
	return r
}

// call is our call from Dial, nil if Dial failed or never ran.
func (r *sigOut) call() *sig.Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ours
}

// checkOurs checks our call's End after the outcome: its kind and device, and whether
// we queued a hangup.
func (r *sigOut) checkOurs(t *testing.T, kind sig.EndKind, device sig.DeviceID, sent bool) sig.End {
	t.Helper()
	c := r.call()
	if c == nil {
		t.Error("no call from Dial")
		return sig.End{}
	}
	select {
	case <-c.Ended():
	case <-time.After(sigWait):
		t.Error("our call has not ended")
		return sig.End{}
	}
	e := c.End()
	if e.Kind != kind || e.Device != device || e.SentHangup != sent {
		t.Errorf("our call ended %v, want %v (%d) with sent_hangup=%v", e, kind, device, sent)
	}
	return e
}

func (r *sigOut) checkDials(t *testing.T, want int) {
	t.Helper()
	if n := r.Dials(); n != want {
		t.Errorf("dialled %d times, want %d", n, want)
	}
}

// noOffers checks that no device saw an offer, and that Dial gave no call.
func (r *sigOut) noOffers(t *testing.T) {
	t.Helper()
	for _, d := range r.net.Devices() {
		if n := d.Offers(); n != 0 || d.Call() != nil {
			t.Errorf("device %d saw %d offers", d.ID, n)
		}
	}
	if r.call() != nil {
		t.Error("Dial gave a call")
	}
}

// ends is every device ending kind (EndRemote: our NORMAL).
func ends(kind sig.EndKind, device sig.DeviceID, ids ...sig.DeviceID) map[sig.DeviceID]sig.End {
	m := map[sig.DeviceID]sig.End{}
	for _, id := range ids {
		m[id] = sig.End{Kind: kind, Device: device}
	}
	return m
}

func (s *sigE2E) outNotices(t *testing.T, r *sigOut, end string) {
	t.Helper()
	s.x.CheckNotices(t, r.Started(), "Calling "+sigPeer+" on Signal: join the call", end)
}

func sigOutEnded(out bridge.Outcome) string {
	return fmt.Sprintf("Signal call to %s ended after %s", sigPeer, bridge.MinSec(out.Ended.Sub(out.Answered)))
}

const (
	sigOutDeclined  = sigPeer + " declined the Signal call"
	sigOutMissed    = sigPeer + " did not answer on Signal"
	sigOutCancelled = "Call to " + sigPeer + " cancelled"
)

// 1: bob joins with lk-test (660 Hz) after the ring; device 1 accepts 10 s after its
// proceed while 3 and 4 ring. bob hears the ringback, then 440 Hz; device 1 hears
// 660 Hz; 3 and 4 end accepted elsewhere; bob's leave ends the call with our NORMAL.
func (s *sigE2E) testOutAnswerAudio(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Accept, After: sigAcceptAfter}, sigtest.Script{Do: sigtest.Ring}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	lkt, dir := s.x.LKTest(t, "sg4-answer", 25*time.Second)
	r.WaitDial(t)
	r.callee.waitAccepted(t, 1)
	r.callee.checkDeviceEnds(t, ends(sig.EndAcceptedElsewhere, 1, 3, 4))
	out := s.wait(t, r.sigRun, 60*time.Second)
	lkt.Wait(t)

	checkOutcome(t, out, bridge.Answered, "everyone left the Matrix call")
	r.checkDials(t, 1)
	if out.FirstJoin.IsZero() || out.Dialed.Sub(out.FirstJoin) > 2*time.Second {
		t.Errorf("dialled %v after the first join (first join at %v)", out.Dialed.Sub(out.FirstJoin), out.FirstJoin)
	}
	if d := out.Answered.Sub(out.Dialed); d < sigAcceptAfter || d > sigAcceptAfter+2*time.Second {
		t.Errorf("answered %v after the dial, want device 1's accept after %v", d, sigAcceptAfter)
	}
	if out.Ready.IsZero() || out.Rang.IsZero() || out.FirstJoin.Before(out.Rang) {
		t.Errorf("ready %v, rang %v, first join %v: want both set, the join after the ring", out.Ready, out.Rang, out.FirstJoin)
	}
	r.callee.checkDeviceEnds(t, ends(sig.EndRemote, 0, 1))
	r.checkOurs(t, sig.EndLocal, 0, true)
	s.outNotices(t, r, sigOutEnded(out))

	heard := r.net.Device(1).Recorded()
	t.Logf("device 1 recorded %.1f s after its accept", media.Duration(len(heard)).Seconds())
	bridge.E2ETone(t, "device 1 (what the callee hears)", bridge.E2ETrim(heard, 2*time.Second, time.Second),
		bridge.E2EHumanHz, bridge.E2ECallerHz, bridge.E2ERingbackHz)

	rec := botRecording(t, dir)
	if at := bridge.E2ERingbackThenCallee(t, rec); at > 0 {
		bridge.E2ETone(t, "lk-test recording after the accept (what the human hears)",
			bridge.E2ETrim(rec[media.Samples(at):], time.Second, time.Second),
			bridge.E2ECallerHz, bridge.E2EHumanHz, bridge.E2ERingbackHz)
	}
}

// 2: device 1 rings with ICE connected; device 3 accepts 3 s after its proceed: 3's
// leg wins, 1 and 4 end accepted elsewhere (3).
func (s *sigE2E) testOutAcceptPhone(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Ring}, sigtest.Script{Do: sigtest.Accept, After: 3 * time.Second}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	key := s.x.RawJoin(t)
	r.WaitDial(t)
	in3 := r.callee.waitAccepted(t, 3)
	if in1 := r.net.Device(1).Call(); in1 == nil {
		t.Error("device 1 got no call")
	} else if c, a := in1.Info().Connected, in3.Info().Accepted; c.IsZero() || !c.Before(a) {
		t.Errorf("device 1 connected at %v, device 3 accepted at %v: want 1 connected first", c, a)
	}
	r.callee.checkDeviceEnds(t, ends(sig.EndAcceptedElsewhere, 3, 1, 4))
	time.Sleep(time.Second)
	s.x.RawLeave(t, key)
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.Answered, "everyone left the Matrix call")
	r.checkDials(t, 1)
	r.callee.checkDeviceEnds(t, ends(sig.EndRemote, 0, 3))
	r.checkOurs(t, sig.EndLocal, 0, true)
	s.outNotices(t, r, sigOutEnded(out))
}

// 3: device 1 declines 2 s after its proceed: Declined; 3 and 4 end declined
// elsewhere (1).
func (s *sigE2E) testOutDeclineDesktop(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Decline, After: 2 * time.Second}, sigtest.Script{Do: sigtest.Ring}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.Declined, "signal: "+bridge.CalleeRejected)
	if out.Err != nil {
		t.Errorf("Err = %v", out.Err)
	}
	r.checkDials(t, 1)
	want := ends(sig.EndDeclinedElsewhere, 1, 3, 4)
	want[1] = sig.End{Kind: sig.EndLocal}
	r.callee.checkDeviceEnds(t, want)
	r.checkOurs(t, sig.EndDeclined, 1, true)
	s.outNotices(t, r, sigOutDeclined)
}

// 4: device 3 declines 1 s after its proceed: as 3, for device 3.
func (s *sigE2E) testOutDeclinePhone(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Ring}, sigtest.Script{Do: sigtest.Decline, After: time.Second}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.Declined, "signal: "+bridge.CalleeRejected)
	r.checkDials(t, 1)
	want := ends(sig.EndDeclinedElsewhere, 3, 1, 4)
	want[3] = sig.End{Kind: sig.EndLocal}
	r.callee.checkDeviceEnds(t, want)
	r.checkOurs(t, sig.EndDeclined, 3, true)
	s.outNotices(t, r, sigOutDeclined)
}

// 5: device 1 sends Busy 1 s after the offer: Declined (sg2-plan question 5); 3 and 4
// end busy elsewhere (1).
func (s *sigE2E) testOutBusy(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Busy, After: time.Second}, sigtest.Script{Do: sigtest.Ring}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.Declined, "signal: "+bridge.CalleeRejected)
	r.checkDials(t, 1)
	want := ends(sig.EndBusyElsewhere, 1, 3, 4)
	want[1] = sig.End{Kind: sig.EndDropped}
	r.callee.checkDeviceEnds(t, want)
	r.checkOurs(t, sig.EndBusy, 1, true)
	s.outNotices(t, r, sigOutDeclined)
}

// 6: device 1 sends NEED_PERMISSION 1 s after the offer: Refused, so Failed; the
// others end by the NEED_PERMISSION(1) we pass on.
func (s *sigE2E) testOutNeedPermission(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.NeedPermission, After: time.Second}, sigtest.Script{Do: sigtest.Ring}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	out := s.wait(t, r.sigRun, 15*time.Second)

	const reason = "signal: needs permission (1) via signalling, hangup sent"
	checkOutcome(t, out, bridge.Failed, reason)
	r.checkDials(t, 1)
	want := ends(sig.EndRemote, 0, 3, 4)
	want[1] = sig.End{Kind: sig.EndDropped}
	r.callee.checkDeviceEnds(t, want)
	r.checkOurs(t, sig.EndNeedPermission, 1, true)
	s.outNotices(t, r, "Call to "+sigPeer+" failed: "+reason)
}

// 7: nobody answers within the core's 5 s DialTimeout: Missed, and our NORMAL stops
// every device ringing, whether it proceeded (1, 3) or not (4).
func (s *sigE2E) testOutRingOut(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Ring}, sigtest.Script{Do: sigtest.Ring}), nil, 5*time.Second)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	out := s.wait(t, r.sigRun, 20*time.Second)

	checkOutcome(t, out, bridge.Missed, "no answer on Signal within 5s")
	if d := out.Ended.Sub(out.Dialed); out.Dialed.IsZero() || d < 5*time.Second || d > 6*time.Second {
		t.Errorf("ended %v after the dial (at %v), want the 5 s dial timeout", d, out.Dialed)
	}
	r.checkDials(t, 1)
	r.callee.checkDeviceEnds(t, ends(sig.EndRemote, 0, 1, 3, 4))
	r.checkOurs(t, sig.EndLocal, 0, true)
	s.outNotices(t, r, sigOutMissed)
}

// 8: bob leaves while devices 1 and 3 ring: cancelled, and every device stops ringing
// within 2 s of the leave.
func (s *sigE2E) testOutLeftWhileRinging(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Ring}, sigtest.Script{Do: sigtest.Ring}), nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	key := s.x.RawJoin(t)
	r.WaitDial(t)
	r.callee.waitProceeded(t, 1)
	r.callee.waitProceeded(t, 3)
	left := time.Now()
	s.x.RawLeave(t, key)
	r.callee.checkDeviceEnds(t, ends(sig.EndRemote, 0, 1, 3, 4))
	if d := time.Since(left); d > sigOutLeft {
		t.Errorf("the devices stopped ringing %v after bob's leave, want within %v", d, sigOutLeft)
	} else {
		t.Logf("every device stopped ringing within %v of bob's leave", d.Round(time.Millisecond))
	}
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "everyone left the Matrix call")
	r.checkDials(t, 1)
	r.checkOurs(t, sig.EndLocal, 0, true)
	s.outNotices(t, r, sigOutCancelled)
}

// 9: Ctrl+C while Signal rings: Interrupted; the core's teardown hangs up (EndLocal
// "interrupted", not a Drop: SD61), so every device stops ringing.
func (s *sigE2E) testOutInterrupted(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Ring}, sigtest.Script{Do: sigtest.Ring}), nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	r.callee.waitProceeded(t, 1)
	r.Cancel()
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.Interrupted, "interrupted")
	r.checkDials(t, 1)
	r.callee.checkDeviceEnds(t, ends(sig.EndRemote, 0, 1, 3, 4))
	if e := r.checkOurs(t, sig.EndLocal, 0, true); e.Reason != "interrupted" {
		t.Errorf("our call ended %v, want the reason \"interrupted\"", e)
	}
	s.outNotices(t, r, sigOutCancelled)
}

// 10: the server refuses the offer: Dial's error fails the call, and no device saw an
// offer.
func (s *sigE2E) testOutOfferRefused(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Accept}, sigtest.Script{Do: sigtest.Ring}),
		errors.New("428 challenge"), sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	out := s.wait(t, r.sigRun, 15*time.Second)

	const reason = "dialling Signal: sig: offer not sent: 428 challenge"
	checkOutcome(t, out, bridge.Failed, reason)
	if out.Err == nil || !out.Dialed.IsZero() {
		t.Errorf("Err %v, dialled at %v: want an error and no dial time", out.Err, out.Dialed)
	}
	r.checkDials(t, 1)
	r.noOffers(t)
	s.outNotices(t, r, "Call to "+sigPeer+" failed: "+reason)
}

// 11: device 1 accepts 1 s after its proceed and hangs up 2 s after the accept:
// Answered, and we send nothing (EndRemote).
func (s *sigE2E) testOutCalleeHangsUp(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Accept, After: time.Second}, sigtest.Script{Do: sigtest.Ring}),
		nil, sigleg.Network.DialTimeout)
	s.ring(t, r.sigRun, sigRing)
	s.x.RawJoin(t)
	r.WaitDial(t)
	in1 := r.callee.waitAccepted(t, 1)
	r.callee.checkDeviceEnds(t, ends(sig.EndAcceptedElsewhere, 1, 3, 4))
	time.Sleep(2 * time.Second)
	in1.Hangup("scripted hangup")
	out := s.wait(t, r.sigRun, 15*time.Second)

	if out.Result != bridge.Answered || !strings.HasPrefix(out.Reason, "signal: remote hangup via ") {
		t.Errorf("outcome = %q (%q), want Answered by the remote hangup", out.Result, out.Reason)
	}
	r.checkDials(t, 1)
	r.callee.checkDeviceEnds(t, ends(sig.EndLocal, 0, 1))
	r.checkOurs(t, sig.EndRemote, 0, false)
	s.outNotices(t, r, sigOutEnded(out))
}

// 12: bob declines the ring before anyone joined: nothing is dialled.
func (s *sigE2E) testOutRingDeclined(t *testing.T) {
	r := s.dial(t, sigDevices(sigtest.Script{Do: sigtest.Accept}, sigtest.Script{Do: sigtest.Ring}), nil, sigleg.Network.DialTimeout)
	ring := s.ring(t, r.sigRun, sigRing)
	s.x.Decline(t, ring)
	out := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, out, bridge.CallerGone, "declined by "+string(s.x.Human()))
	r.checkDials(t, 0)
	r.noOffers(t)
	s.outNotices(t, r, sigOutCancelled)
}
