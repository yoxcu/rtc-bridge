package sigleg_test

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg/sigtest"
)

var _ sigleg.Call = (*sigtest.Call)(nil)

// syncBuf is a log sink safe for the leg's goroutines.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newLeg(t *testing.T, ctx context.Context, c sigleg.Call) (*sigleg.Leg, *syncBuf) {
	t.Helper()
	var log syncBuf
	return sigleg.New(ctx, c, zerolog.New(&log)), &log
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// endedLag is pkg/sig's Ended closing after Hangup or Drop returned, stretched: a
// failed Answer must still return with Done closed.
const endedLag = 50 * time.Millisecond

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// answer runs Answer in the background.
func answer(l *sigleg.Leg) <-chan error {
	res := make(chan error, 1)
	go func() { res <- l.Answer() }()
	return res
}

func result(t *testing.T, res <-chan error) error {
	t.Helper()
	select {
	case err := <-res:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Answer did not return")
		return nil
	}
}

func checkList(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %q, want %q", what, got, want)
	}
}

// New proceeds at once, before anyone answers.
func TestNewProceeds(t *testing.T) {
	c := sigtest.New(sigtest.Options{ICEDelay: -1})
	newLeg(t, context.Background(), c)
	waitFor(t, "the proceed", func() bool { return slices.Contains(c.Sent(), "answer") })
	checkList(t, "calls", c.Calls(), "proceed")
	c.Finish(sig.End{Kind: sig.EndRemote})
}

func TestAnswerICEUp(t *testing.T) {
	c := sigtest.New(sigtest.Options{})
	l, log := newLeg(t, context.Background(), c)
	waitFor(t, "ICE", func() bool { return isClosed(c.Connected()) })
	start := time.Now()
	if err := l.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Errorf("Answer took %s with ICE up", d)
	}
	if !isClosed(c.Accepted()) {
		t.Error("Answer returned before the accept went out")
	}
	checkList(t, "sent", c.Sent(), "answer", "accept")
	if strings.Contains(log.String(), "answer_wait_s") {
		t.Errorf("answer_wait_s logged without a wait: %s", log)
	}
	c.Finish(sig.End{Kind: sig.EndRemote})
}

func TestAnswerICELate(t *testing.T) {
	c := sigtest.New(sigtest.Options{ICEDelay: 2 * time.Second})
	l, log := newLeg(t, context.Background(), c)
	start := time.Now()
	res := answer(l)
	waitFor(t, "the accept", func() bool { return slices.Contains(c.Calls(), "accept") })
	select {
	case err := <-res:
		t.Fatalf("Answer returned %v before ICE connected", err)
	case <-time.After(time.Second):
	}
	if err := result(t, res); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if d := time.Since(start); d < 1900*time.Millisecond {
		t.Errorf("Answer returned after %s, before ICE (2 s)", d)
	}
	info := c.Info()
	if !isClosed(c.Accepted()) || info.Accepted.Before(info.Connected) {
		t.Errorf("accept not out at Answer's return, or before ICE: %+v", info)
	}
	checkList(t, "sent", c.Sent(), "answer", "accept")
	if !strings.Contains(log.String(), `"answer_wait_s":`) {
		t.Errorf("no answer_wait_s logged: %s", log)
	}
	c.Finish(sig.End{Kind: sig.EndRemote})
}

func TestAnswerICEFails(t *testing.T) {
	c := sigtest.New(sigtest.Options{ICEDelay: -1, EndedLag: endedLag, DoneDelay: time.Hour})
	l, _ := newLeg(t, context.Background(), c)
	res := answer(l)
	waitFor(t, "the accept", func() bool { return slices.Contains(c.Calls(), "accept") })
	c.FailICE()
	if err := result(t, res); err == nil {
		t.Fatal("Answer = nil after ICE failed")
	}
	if !isClosed(c.Ended()) || !isClosed(l.Done()) {
		t.Error("Ended not closed when Answer returned its error")
	}
	if e := c.End(); e.Kind != sig.EndICEFailed || e.SentHangup {
		t.Errorf("End = %+v, want ICE failed with nothing sent", e)
	}
	checkList(t, "sent", c.Sent(), "answer")
	if got := l.EndReason(); got != "ICE failed" {
		t.Errorf("EndReason = %q", got)
	}
}

// A call that ended before Answer (the caller hung up): an error, Done closed.
func TestAnswerEnded(t *testing.T) {
	c := sigtest.New(sigtest.Options{ICEDelay: -1, EndedLag: endedLag})
	l, _ := newLeg(t, context.Background(), c)
	waitFor(t, "the proceed", func() bool { return slices.Contains(c.Sent(), "answer") })
	c.Finish(sig.End{Kind: sig.EndRemote, Via: "signalling"})
	if err := l.Answer(); err == nil {
		t.Fatal("Answer = nil on an ended call")
	}
	if !isClosed(l.Done()) {
		t.Error("Done not closed")
	}
	if got := l.EndReason(); got != "remote hangup via signalling" {
		t.Errorf("EndReason = %q", got)
	}
}

// A failed Proceed ends the call silently; Answer then fails with Done closed.
func TestAnswerProceedFailed(t *testing.T) {
	c := sigtest.New(sigtest.Options{ProceedErr: context.DeadlineExceeded, EndedLag: endedLag})
	l, _ := newLeg(t, context.Background(), c)
	if err := l.Answer(); err == nil {
		t.Fatal("Answer = nil after a failed Proceed")
	}
	if !isClosed(l.Done()) {
		t.Error("Done not closed")
	}
	if e := c.End(); e.Kind != sig.EndDropped || e.SentHangup {
		t.Errorf("End = %+v, want dropped with nothing sent", e)
	}
	checkList(t, "sent", c.Sent())
}

func TestAnswerInterrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := sigtest.New(sigtest.Options{ICEDelay: -1, EndedLag: endedLag, DoneDelay: time.Hour})
	l, _ := newLeg(t, ctx, c)
	res := answer(l)
	waitFor(t, "the accept", func() bool { return slices.Contains(c.Calls(), "accept") })
	cancel()
	if err := result(t, res); err == nil {
		t.Fatal("Answer = nil after ctx")
	}
	if !isClosed(l.Done()) {
		t.Error("Ended not closed when Answer returned")
	}
	checkList(t, "calls", c.Calls(), "proceed", "accept", "drop interrupted")
	checkList(t, "sent", c.Sent(), "answer")
	if got := l.EndReason(); got != "dropped: interrupted" {
		t.Errorf("EndReason = %q", got)
	}
}

// acceptThen is a call whose accept goes out inside Accept, and then also, at once,
// the call ends (end) or ctx is cancelled (cancel): Answer's wait sees both at once.
type acceptThen struct {
	*sigtest.Call
	then func()
}

func (a acceptThen) Accept() error {
	err := a.Call.Accept()
	a.then()
	return err
}

// An accept that went out wins over an end or ctx seen at the same time: Answer = nil,
// and nothing is dropped.
func TestAnswerAcceptedWins(t *testing.T) {
	for _, with := range []string{"Ended", "ctx"} {
		t.Run(with, func(t *testing.T) {
			for range 50 {
				ctx, cancel := context.WithCancel(context.Background())
				c := sigtest.New(sigtest.Options{})
				then := cancel
				if with == "Ended" {
					then = func() { c.Finish(sig.End{Kind: sig.EndRemote}) }
				}
				l, _ := newLeg(t, ctx, acceptThen{c, then})
				if err := l.Answer(); err != nil {
					t.Fatalf("Answer = %v, want nil", err)
				}
				for _, call := range c.Calls() {
					if strings.HasPrefix(call, "drop") {
						t.Fatalf("calls = %q: dropped an accepted call", c.Calls())
					}
				}
				c.Finish(sig.End{Kind: sig.EndRemote})
				cancel()
			}
		})
	}
}

// Reject returns once End holds (pkg/sig's Hangup); Done closes right after.
func TestReject(t *testing.T) {
	c := sigtest.New(sigtest.Options{EndedLag: endedLag, DoneDelay: time.Hour})
	l, _ := newLeg(t, context.Background(), c)
	waitFor(t, "ICE", func() bool { return isClosed(c.Connected()) })
	if err := l.Reject(); err != nil {
		t.Errorf("Reject = %v", err)
	}
	if got := l.EndReason(); got != "local hangup: declined in Matrix, hangup sent" {
		t.Errorf("EndReason on Reject's return = %q", got)
	}
	waitFor(t, "Done", func() bool { return isClosed(l.Done()) })
	checkList(t, "calls", c.Calls(), "proceed", "hangup declined in Matrix")
	checkList(t, "sent", c.Sent(), "answer", "hangup")
}

// The phone's answer (ACCEPTED) before or racing the Matrix decline: when it wins,
// nothing is sent and EndReason is AnsweredElsewhere; when the decline wins, it is ours.
func TestRejectRacingAccepted(t *testing.T) {
	accepted := sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "rtp data"}
	c := sigtest.New(sigtest.Options{})
	l, _ := newLeg(t, context.Background(), c)
	c.Finish(accepted)
	_ = l.Reject()
	if got := l.EndReason(); got != bridge.AnsweredElsewhere {
		t.Errorf("EndReason = %q, want %q", got, bridge.AnsweredElsewhere)
	}
	if slices.Contains(c.Sent(), "hangup") {
		t.Errorf("sent = %q after the phone answered", c.Sent())
	}

	for range 50 {
		c := sigtest.New(sigtest.Options{})
		l, _ := newLeg(t, context.Background(), c)
		go c.Finish(accepted)
		_ = l.Reject()
		got, sent := l.EndReason(), c.End().SentHangup
		if (got == bridge.AnsweredElsewhere) == sent {
			t.Fatalf("EndReason %q with sent_hangup %v", got, sent)
		}
	}
}

func TestEndReason(t *testing.T) {
	for _, tc := range []struct {
		end      sig.End
		accepted bool
		want     string
	}{
		{sig.End{Kind: sig.EndLocal, Reason: "declined in Matrix"}, false, "local hangup: declined in Matrix, hangup sent"},
		{sig.End{Kind: sig.EndDropped, Reason: "interrupted"}, false, "dropped: interrupted"},
		{sig.End{Kind: sig.EndDropped, Reason: "shutdown"}, true, "dropped: shutdown, hangup sent"},
		{sig.End{Kind: sig.EndRemote, Via: "signalling"}, false, "remote hangup via signalling"},
		{sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "rtp data"}, false, bridge.AnsweredElsewhere},
		{sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "rtp data"}, true, bridge.AnsweredElsewhere},
		{sig.End{Kind: sig.EndDeclinedElsewhere, Device: 1, Via: "rtp data"}, false, "declined on another device (1) via rtp data"},
		{sig.End{Kind: sig.EndBusyElsewhere, Device: 1, Via: "signalling"}, false, "busy on another device (1) via signalling"},
		{sig.End{Kind: sig.EndTimeout}, false, "ring timeout"},
		{sig.End{Kind: sig.EndICEFailed}, false, "ICE failed"},
		{sig.End{Kind: sig.EndICEFailed}, true, "ICE failed, hangup sent"},
		{sig.End{Kind: sig.EndReplaced}, false, "replaced by a new call"},
		// A caller's kinds (SG4): an incoming call never ends with them, so its leg keeps
		// pkg/sig's text.
		{sig.End{Kind: sig.EndDeclined, Device: 3, Via: "signalling"}, false, "declined (3) via signalling"},
		{sig.End{Kind: sig.EndBusy, Device: 1}, false, "busy (1)"},
		{sig.End{Kind: sig.EndNeedPermission, Device: 2, Via: "rtp data"}, false, "needs permission (2) via rtp data"},
		{sig.End{Kind: sig.EndGlare, Reason: "the callee's call won"}, false, "glare: the callee's call won"},
	} {
		c := sigtest.New(sigtest.Options{})
		l, _ := newLeg(t, context.Background(), c)
		if got := l.EndReason(); got != "" {
			t.Errorf("EndReason before the end = %q", got)
		}
		if tc.accepted {
			if err := l.Answer(); err != nil {
				t.Fatalf("Answer: %v", err)
			}
		}
		if tc.end.Kind == sig.EndLocal {
			c.Hangup(tc.end.Reason)
		} else {
			c.Finish(tc.end)
		}
		if got := l.EndReason(); got != tc.want {
			t.Errorf("%v (accepted %v): EndReason = %q, want %q", tc.end.Kind, tc.accepted, got, tc.want)
		}
	}
}

// Every EndKind has a row in TestEndReason's table.
func TestEndReasonCoversEveryKind(t *testing.T) {
	for k := sig.EndLocal; k <= sig.EndGlare; k++ {
		if strings.HasPrefix(k.String(), "end(") {
			t.Errorf("EndKind %d has no name", k)
		}
	}
	if s := (sig.EndGlare + 1).String(); !strings.HasPrefix(s, "end(") {
		t.Errorf("an EndKind after EndGlare (%q): add it to TestEndReason", s)
	}
}

func TestStats(t *testing.T) {
	c := sigtest.New(sigtest.Options{})
	l, _ := newLeg(t, context.Background(), c)
	if err := l.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	waitFor(t, "audio", func() bool { return isClosed(l.Ready()) })
	time.Sleep(200 * time.Millisecond)
	rx, tx := l.Stats()
	last := l.LastStats()
	if rx != last.Rx || tx != last.Tx() {
		t.Errorf("Stats = %+v, %+v; LastStats gives %+v, %+v", rx, tx, last.Rx, last.Tx())
	}
	if rx.In == 0 || tx.Out == 0 || tx.Out != last.TxPackets*960 || tx.Underruns != last.TxSilent {
		t.Errorf("rx %+v, tx %+v from %+v", rx, tx, last)
	}
	c.Finish(sig.End{Kind: sig.EndRemote})
}
