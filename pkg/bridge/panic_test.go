package bridge

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
)

// Whatever panics while a call runs, the call ends as failed, both legs are left as after any
// failure, and the room gets the end notice (SD82).
func TestPanicEndsTheRun(t *testing.T) {
	check := func(t *testing.T, r *run, notice string) {
		t.Helper()
		o := r.wait(t)
		if o.Result != Failed || !errors.Is(o.Err, guard.ErrPanic) {
			t.Errorf("%s: %s, %v", o.Result, o.Reason, o.Err)
		}
		if n := r.room.posted(); !slices.Contains(n, notice) {
			t.Errorf("notices %q, want %q", n, notice)
		}
	}
	const failedIn = "WhatsApp call from Alice (+491) failed: internal error"
	t.Run("in the join", func(t *testing.T) {
		r := newRun()
		r.room.join = func(context.Context) { panic("boom") }
		check(t, r.start(options()), failedIn)
	})
	t.Run("in the media's start", func(t *testing.T) {
		r := newRun()
		r.call.connect = func(context.Context) { panic("boom") }
		r.start(options())
		check(t, r, failedIn)
		checkCalls(t, "matrix", r.call.hungUp(), "internal error")
		checkCalls(t, "wa", r.wa.calls(), "play", "play nil") // unwired; it rings on
	})
	t.Run("in the loop, after the dial", func(t *testing.T) {
		o := options()
		o.OnAnswered = func() { panic("boom") }
		r := ringing(t, o)
		close(r.wa.accepted)
		out := r.wait(t)
		if out.Result != Failed {
			t.Errorf("%s: %s", out.Result, out.Reason)
		}
		checkCalls(t, "wa", r.wa.calls(), "play", "hangup internal error")
		checkCalls(t, "matrix", r.call.hungUp(), "internal error")
	})
	t.Run("in the teardown", func(t *testing.T) {
		o := options()
		o.BeforeLeave = func(Outcome) bool { panic("boom") }
		r := ringing(t, o)
		r.accept(t)
		r.wa.end("hung up by the peer")
		if out := r.wait(t); out.Result != Answered { // decided before
			t.Errorf("%s: %s", out.Result, out.Reason)
		}
		checkCalls(t, "matrix", r.call.hungUp(), "whatsapp: hung up by the peer")
	})
}

type panicSink struct{ frames }

func (*panicSink) SendLimit() int { panic("boom") }

// A panic on the cameras' goroutine ends the call, and its hangup does not hang.
func TestPanicInCameras(t *testing.T) {
	c, _, _, _, _ := cameraCall(t)
	c.SendVideoTo(&panicSink{})
	c.onCamera(vp8Pub("A"))
	<-c.Done()
	if r := c.EndReason(); r != "internal error" {
		t.Errorf("ended: %q", r)
	}
	// Under the call's own lock.
	c, _, _, _, _ = cameraCall(t)
	c.mu.Lock()
	c.pick.fwd = "gone"
	c.mu.Unlock()
	c.wake()
	<-c.Done()
}
