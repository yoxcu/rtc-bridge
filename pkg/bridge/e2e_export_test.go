//go:build e2e

package bridge

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
)

// This file shows e2e_test.go's harness to the e2e tests in package bridge_test, whose
// far legs cannot live here: pkg/sigleg imports pkg/bridge (signal_e2e_test.go,
// sg3-plan SD54). As export_test.go, it is part of this package's test binary only.

// E2E is the harness: the bot's Matrix in the harness room, and the human.
type E2E struct{ e *e2eEnv }

// NewE2E connects to the harness that tests/<script>/e2e.sh sets up, or skips.
func NewE2E(t *testing.T, script string) *E2E { t.Helper(); return &E2E{newE2EEnv(t, script)} }

// E2ERun is one RunInbound in the background.
type E2ERun struct{ c *e2eRun }

// E2ELeg makes the far leg of a run, with the run's context (cancelled by Cancel, as
// Ctrl+C cancels both) and the call's log.
type E2ELeg func(ctx context.Context, log zerolog.Logger) InboundLeg

// StartInboundBusy runs RunInbound with leg's leg, without waiting for an empty call
// (WaitEmpty). o's Peer, Network, RingTimeout and Video are used; the harness sets Log
// and OnStats.
func (x *E2E) StartInboundBusy(t *testing.T, o CallOptions, leg E2ELeg) *E2ERun {
	t.Helper()
	return &E2ERun{x.e.launch(t, nil, func(ctx context.Context, c *e2eRun, events <-chan *event.Event) Outcome {
		c.video = o.Video
		full := x.e.options(c, o.Peer, o.RingTimeout)
		full.Network, full.Video = o.Network, o.Video
		return RunInbound(ctx, leg(ctx, c.log), e2eRoom{x.e.matrix, c}, events, full)
	})}
}

// E2EDialer makes the Dialer of an outgoing run, given the call's log (sg4-plan S38).
type E2EDialer func(log zerolog.Logger) Dialer

// StartOutbound runs RunOutbound with dial's Dialer, without waiting for an empty call
// (WaitEmpty); the run counts the Dialer's calls (Dials, WaitDial). o's Peer, Network,
// RingTimeout and Video are used; the harness sets Log and OnStats.
func (x *E2E) StartOutbound(t *testing.T, o CallOptions, dial E2EDialer) *E2ERun {
	t.Helper()
	return &E2ERun{x.e.launch(t, nil, func(ctx context.Context, c *e2eRun, events <-chan *event.Event) Outcome {
		c.video = o.Video
		full := x.e.options(c, o.Peer, o.RingTimeout)
		full.Network, full.Video = o.Network, o.Video
		d := dial(c.log)
		return RunOutbound(ctx, func(ctx context.Context, video bool) (OutboundLeg, error) {
			c.dials.Add(1)
			return d(ctx, video)
		}, e2eRoom{x.e.matrix, c}, events, full)
	})}
}

// Dials counts the Dialer's calls of an outgoing run.
func (r *E2ERun) Dials() int { return int(r.c.dials.Load()) }

// WaitDial waits (10 s) for the Dialer's first call of an outgoing run.
func (r *E2ERun) WaitDial(t *testing.T) { t.Helper(); r.c.waitDial(t) }

// Started is when the run was launched.
func (r *E2ERun) Started() time.Time { return r.c.start }

// Cancel cancels the run's context (Ctrl+C).
func (r *E2ERun) Cancel() { r.c.cancel() }

// Wait waits for the outcome and checks the call over line (checkCallOver).
func (r *E2ERun) Wait(t *testing.T, timeout time.Duration) Outcome {
	t.Helper()
	return r.c.wait(t, timeout)
}

// Line is the first line of the call's log with message msg, or nil.
func (r *E2ERun) Line(msg string) map[string]any { return r.c.logs.line(msg) }

// Human is the human's user ID.
func (x *E2E) Human() id.UserID { return x.e.human.UserID }

// CameraOf tells the run that src is its far side's camera, for the call over line's
// check (without one its video fields must be absent).
func (r *E2ERun) CameraOf(src *e2evideo.Source) { r.c.farCamera = src }

// SizesSince are the forwarded Matrix camera's newest key frame sizes per second since from.
func (r *E2ERun) SizesSince(from time.Time) []string { return r.c.sizes(from) }

// SwitchesSince counts the changes of the forwarded Matrix camera since from.
func (r *E2ERun) SwitchesSince(from time.Time) int {
	_, _, n := r.c.statsSince(from, time.Time{})
	return n
}

// Ring waits for a new ring in the human's /notifications sent after since and checks
// it (a call's of mode video, with the given lifetime); it returns the ring's event ID.
func (x *E2E) Ring(t *testing.T, since time.Time, lifetime time.Duration, video VideoMode) id.EventID {
	t.Helper()
	r := x.e.waitRing(t, since)
	x.e.checkRing(t, r, lifetime, video.intent())
	return r.ID
}

// CheckIntent checks that the bot's call.member is a call's of mode video.
func (x *E2E) CheckIntent(t *testing.T, video VideoMode) {
	t.Helper()
	x.e.checkIntent(t, video.intent())
}

// The human's camera devices.
const (
	E2ECamera  = e2eCamera
	E2ECamera2 = e2eCamera2
)

// Publish publishes the human's camera from device, as Element Call does.
func (x *E2E) Publish(t *testing.T, device id.DeviceID, o e2evideo.PublishOptions) *e2evideo.Publisher {
	t.Helper()
	return x.e.publish(t, device, o)
}

// View joins LiveKit as a viewer of the bot's camera.
func (x *E2E) View(t *testing.T) *e2evideo.Subscriber {
	t.Helper()
	url, token := x.e.sfuAs(t, "E2EVIEWER")
	return e2evideo.JoinWatching(t, url, token, x.e.botIdentity(), x.e.log.With().Str("leg", "E2EVIEWER").Logger())
}

// BotIdentity is the bot's LiveKit identity.
func (x *E2E) BotIdentity() string { return x.e.botIdentity() }

// CheckVoiceOnly checks that viewer sees the bot's microphone and nothing else.
func (x *E2E) CheckVoiceOnly(t *testing.T, viewer *e2evideo.Subscriber) {
	t.Helper()
	x.e.checkVoiceOnly(t, viewer)
}

// VideoEvent waits up to timeout for viewer's first video event what since since.
func (x *E2E) VideoEvent(t *testing.T, viewer *e2evideo.Subscriber, what string, since time.Time, timeout time.Duration) time.Time {
	t.Helper()
	return e2eVideoEvent(t, viewer, what, since, timeout)
}

// CheckPassThrough checks that viewer's units are src's, byte for byte and in time.
func (x *E2E) CheckPassThrough(t *testing.T, viewer *e2evideo.Subscriber, src *e2evideo.Source) {
	t.Helper()
	x.e.checkPassThrough(t, viewer, src)
}

// MatrixLines are the Matrix legs' log lines msg since since.
func (x *E2E) MatrixLines(msg string, since time.Time) []map[string]any {
	return x.e.matrixLines(msg, since)
}

// Workdir is where the recordings go.
func (x *E2E) Workdir() string { return x.e.workdir }

// E2ERate is the units a second of times in [from, to).
func E2ERate(times []time.Time, from, to time.Time) float64 { return e2eRate(times, from, to) }

// Decline declines notification as the human.
func (x *E2E) Decline(t *testing.T, notification id.EventID) {
	t.Helper()
	x.e.decline(t, notification)
}

// RawJoin is the human's call.member without LiveKit; it returns its state key.
func (x *E2E) RawJoin(t *testing.T) string { t.Helper(); return x.e.rawJoin(t) }

// RawLeave ends the raw membership key.
func (x *E2E) RawLeave(t *testing.T, key string) { t.Helper(); x.e.rawLeave(t, key) }

// WaitEmpty waits until nobody but the bot is in the call.
func (x *E2E) WaitEmpty(t *testing.T) { t.Helper(); x.e.waitEmpty(t) }

// CheckLeft checks that the bot's call.member is {}.
func (x *E2E) CheckLeft(t *testing.T) { t.Helper(); x.e.checkLeft(t) }

// WaitLeft waits up to within for the bot's call.member to be {}, and returns how long
// that took.
func (x *E2E) WaitLeft(t *testing.T, within time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	for {
		content := x.e.botMember(t)
		if len(content) == 0 {
			return time.Since(start)
		}
		if time.Since(start) > within {
			t.Errorf("the bot's call.member is still %v after %v", content, within)
			return time.Since(start)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// CheckNotices compares the bot's notices since start with want.
func (x *E2E) CheckNotices(t *testing.T, start time.Time, want ...string) {
	t.Helper()
	x.e.checkNotices(t, start, want...)
}

// NoCameraLines counts the Matrix log's "no camera track: this call bridges no video"
// lines (VideoNone), all calls so far.
func (x *E2E) NoCameraLines() int {
	return len(x.e.matrixLogs.lines("no camera track: this call bridges no video"))
}

// E2ELKTest is lk-test running as the human.
type E2ELKTest struct{ l *e2eLKTest }

// LKTest starts lk-test as the human in a fresh <workdir>/<name>: it joins, publishes
// 660 Hz, records the others' tracks into that directory and leaves after dur.
func (x *E2E) LKTest(t *testing.T, name string, dur time.Duration) (*E2ELKTest, string) {
	t.Helper()
	dir := filepath.Join(x.e.workdir, name)
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	l := x.e.lkTest(t, dir, dur, "-session", filepath.Join(x.e.workdir, "human-session.json"),
		"-hs", x.e.hs, "-user", string(x.e.human.UserID), "-device", "LKHUMAN")
	return &E2ELKTest{l}, dir
}

// Leave makes lk-test leave the call now.
func (l *E2ELKTest) Leave(t *testing.T) { t.Helper(); l.l.leave(t) }

// Wait waits for lk-test to exit.
func (l *E2ELKTest) Wait(t *testing.T) { t.Helper(); l.l.wait(t) }

// The harness's audio helpers.
const (
	E2ECallerHz   = e2eCallerHz   // what the far side says
	E2EHumanHz    = e2eHumanHz    // what lk-test publishes
	E2ERingbackHz = e2eRingbackHz // media.Ringback
)

// E2ERingbackThenCallee checks the human's recording of the bot's track around the
// accept: the ringback before it, the callee's 440 Hz after it; it returns where in
// rec the callee starts (0: not found, an error).
func E2ERingbackThenCallee(t *testing.T, rec []float32) time.Duration {
	t.Helper()
	return e2eRingbackThenCallee(t, rec)
}

// E2ETone checks that every whole second of x carries want and none of others.
func E2ETone(t *testing.T, what string, x []float32, want int, others ...int) {
	t.Helper()
	e2eTone(t, what, x, want, others...)
}

// E2ETrim cuts head and tail off x.
func E2ETrim(x []float32, head, tail time.Duration) []float32 { return e2eTrim(x, head, tail) }

// E2EWaitFor polls cond every 200 ms and fails after timeout.
func E2EWaitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	e2eWaitFor(t, what, timeout, cond)
}

// MinSec is the end notice's duration format.
func MinSec(d time.Duration) string { return minSec(d) }
