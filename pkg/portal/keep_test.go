package portal

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// newKeptEnv is newGroupEnv after a call in roomG that you hung up and that goes on.
func newKeptEnv(t *testing.T) *env {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.t.pendingWait = 100 * time.Millisecond
	e.sess.over = make(chan struct{})
	e.pressAndHangUp(t)
	if k := e.ghostJoined(t); k.cli.UserID != bot || k.For(owner) {
		t.Fatalf("kept by %s", k.cli.UserID)
	}
	return e
}

func (e *env) pressAndHangUp(t *testing.T) {
	t.Helper()
	e.ownerPresses(roomG, rtc.IntentVideo)
	e.ghostJoined(t)
	leg := e.dialled(t)
	leg.accept()
	waitFor(t, "the answer", func() bool { return e.logs.line("the callee accepted the WhatsApp call") != nil })
	e.ownerLeaves(roomG)
	e.waitCallOver(roomG)
	if len(leg.calls()) != 1 {
		t.Errorf("the WhatsApp leg: %q, want one hangup", leg.calls())
	}
}

// shown reports whether the bot is in roomG's call.
func (e *env) shown() bool {
	return len(e.hs.content(roomG, rtc.CallMemberType, rtc.StateKey(bot, BotDevice, "10"))) > 0
}

// The room shows your group call until it is over (D91), rings nobody for it, and takes a
// restart's marker along.
func TestKeptCall(t *testing.T) {
	e := newKeptEnv(t)
	if ms := e.kv.markers(t); !e.shown() || len(ms) != 1 || ms[0].User != bot {
		t.Errorf("shown %v, markers %v", e.shown(), ms)
	}
	if n := e.rings(); n != 0 {
		t.Errorf("%d rings", n)
	}
	close(e.sess.over)
	waitFor(t, "the bot to leave", func() bool { return !e.shown() && len(e.kv.markers(t)) == 0 })
	e.ownerJoins(roomG) // without a ring notification: your client's own rejoin
	if got := e.botNotices(t, 2)[1]; got != noticeRejoined("!wa").text {
		t.Errorf("notice %q", got)
	}
	if n := e.sess.dials.Load(); n != 1 {
		t.Errorf("%d dials, want 1", n)
	}
	e.groupLogClean(t)
}

// Joining the kept call goes into the running call without a ring notification, and only
// there: no members to call. Leaving again keeps it again.
func TestKeptCallJoined(t *testing.T) {
	e := newKeptEnv(t)
	for range 2 {
		e.ownerJoins(roomG)
		if c := e.ghostJoined(t); !c.For(owner) || !e.shown() {
			t.Fatal("not the call's own membership")
		}
		leg := e.dialled(t)
		if leg.group != groupG || len(leg.targets) != 0 {
			t.Errorf("dialled %q in %q", leg.targets, leg.group)
		}
		leg.accept()
		time.Sleep(20 * time.Millisecond)
		e.ownerLeaves(roomG)
		e.waitCallOver(roomG)
		e.ghostJoined(t) // kept again
		if ms := e.kv.markers(t); !e.shown() || len(ms) != 1 {
			t.Errorf("shown %v, markers %v", e.shown(), ms)
		}
	}
	e.sess.dialErr = errors.New("the call is over")
	e.ownerJoins(roomG)
	e.ghostJoined(t)
	e.waitCallOver(roomG)
	if got := e.hs.notices(roomG, bot); e.shown() || !strings.Contains(got[len(got)-1], "the call is over") {
		t.Errorf("shown %v, notices %q", e.shown(), got)
	}
}

// The command and an incoming call take the kept call's place.
func TestKeptCallReplaced(t *testing.T) {
	e := newKeptEnv(t)
	if reply := e.call(roomG, owner); !strings.HasPrefix(reply, "Answer the ring") {
		t.Fatalf("reply %q", reply)
	}
	if c := e.ghostJoined(t); !c.For(owner) {
		t.Error("not the call's own membership")
	}
	waitFor(t, "the ring", func() bool { return e.rings() == 1 })
	if !e.shown() || len(e.kv.markers(t)) != 1 {
		t.Errorf("shown %v, markers %v", e.shown(), e.kv.markers(t))
	}
}

// Not kept: a call that nobody is known to be in, one that ended with your connection lost,
// and none after Detach.
func TestNotKept(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.pressAndHangUp(t)
	e.sess.over, e.h.t.hold = make(chan struct{}), 20*time.Millisecond
	e.lost.Store(true)
	e.pressAndHangUp(t)
	if e.shown() || len(e.calls) != 0 {
		t.Error("kept")
	}
	e = newKeptEnv(t)
	e.h.Detach(e.l.key)
	if e.shown() || len(e.kv.markers(t)) != 0 {
		t.Errorf("after Detach: shown %v, markers %v", e.shown(), e.kv.markers(t))
	}
}
