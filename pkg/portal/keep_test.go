package portal

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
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

// left counts how often the room saw the bot leave roomG's call.
func (e *env) left() (n int) {
	for _, r := range e.hs.stateSent(roomG, rtc.CallMemberType) {
		if r.User == bot && len(r.Body) == 0 {
			n++
		}
	}
	return n
}

// lastNotice is the bot's latest notice in roomG.
func (e *env) lastNotice() string {
	if ns := e.hs.notices(roomG, bot); len(ns) > 0 {
		return ns[len(ns)-1]
	}
	return ""
}

func wantStillRuns(t *testing.T, got string) {
	t.Helper()
	if !strings.HasPrefix(got, "You left the WhatsApp call to "+groupName+" after 0:0") ||
		!strings.HasSuffix(got, ". It is still running: join this room's call to get back in.") {
		t.Errorf("notice %q", got)
	}
}

// The room shows your group call until it is over (D91), rings nobody for it, and takes a
// restart's marker along.
func TestKeptCall(t *testing.T) {
	e := newKeptEnv(t)
	if ms := e.kv.markers(t); !e.shown() || len(ms) != 1 || ms[0].User != bot {
		t.Errorf("shown %v, markers %v", e.shown(), ms)
	}
	if n := e.rings(); n != 0 || e.left() != 0 {
		t.Errorf("%d rings, left %d times", n, e.left())
	}
	wantStillRuns(t, e.lastNotice())
	close(e.sess.over)
	waitFor(t, "the bot to leave", func() bool { return !e.shown() && len(e.kv.markers(t)) == 0 })
	if n := len(e.hs.notices(roomG, bot)); n != 1 {
		t.Errorf("%d notices, want none for the call's end", n)
	}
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
// there: no members to call. Leaving again keeps it again, and the room never sees the bot leave
// in between.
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
		if ms := e.kv.markers(t); !e.shown() || e.left() != 0 || len(ms) != 1 {
			t.Errorf("shown %v, left %d times, markers %v", e.shown(), e.left(), ms)
		}
		wantStillRuns(t, e.lastNotice())
	}
	e.sess.dialErr = errors.New("the call is over")
	e.ownerJoins(roomG)
	e.ghostJoined(t)
	e.waitCallOver(roomG)
	if got := e.lastNotice(); e.shown() || len(e.kv.markers(t)) != 0 || !strings.Contains(got, "the call is over") {
		t.Errorf("shown %v, markers %v, notice %q", e.shown(), e.kv.markers(t), got)
	}
}

// All our memberships in the room's group call count from its start, however often you leave
// and go back in: Element Web's timer shows the oldest one's age. The next call starts anew.
func TestKeptCallStart(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.t.pendingWait = 100 * time.Millisecond
	e.sess.over = make(chan struct{})
	e.res.members = map[string]id.UserID{membersG[0]: ghostA}
	before := time.Now()
	e.ownerPresses(roomG, rtc.IntentVideo)
	c := e.ghostJoined(t)
	start := c.since
	if start.Before(before) || start.After(time.Now()) {
		t.Fatalf("start %v", start)
	}
	for i := range 3 {
		tile, unmark, err := c.people(t.Context(), membersG[0], bridge.VideoNone)
		if err != nil {
			t.Fatal(err)
		}
		if got := e.ghostJoined(t).since; !got.Equal(start) {
			t.Errorf("round %d: a person's tile counts from %v, want %v", i, got, start)
		}
		tile.Hangup("left the call")
		unmark()
		e.dialled(t).accept()
		time.Sleep(20 * time.Millisecond)
		e.ownerLeaves(roomG)
		e.waitCallOver(roomG)
		if got := e.ghostJoined(t).since; !got.Equal(start) {
			t.Errorf("round %d: the kept call counts from %v, want %v", i, got, start)
		}
		if i == 2 {
			break
		}
		e.ownerJoins(roomG)
		if c = e.ghostJoined(t); !c.since.Equal(start) {
			t.Errorf("round %d: back in, it counts from %v, want %v", i, c.since, start)
		}
	}
	close(e.sess.over)
	waitFor(t, "the bot to leave", func() bool { return !e.shown() && len(e.kv.markers(t)) == 0 })
	e.ownerPresses(roomG, rtc.IntentVideo)
	if c := e.ghostJoined(t); !c.since.After(start) {
		t.Errorf("the next call counts from %v", c.since)
	}
}

// failJoins makes our joins fail from now on, after the membership was handed over.
func (e *env) failJoins() {
	e.h.join = func(context.Context, *mautrix.Client, id.RoomID, joinOptions, zerolog.Logger) (bridge.MatrixCall, error) {
		return nil, errors.New("no room for you")
	}
}

// A join that fails after the handover does not leave the bot in the room's call: neither when
// the call is to be kept, which then ends like any other, nor when you go back in.
func TestKeptCallJoinFails(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.sess.over = make(chan struct{})
	e.ownerPresses(roomG, rtc.IntentVideo)
	e.ghostJoined(t)
	e.dialled(t).accept()
	waitFor(t, "the answer", func() bool { return e.logs.line("the callee accepted the WhatsApp call") != nil })
	e.failJoins()
	e.ownerLeaves(roomG)
	e.waitCallOver(roomG)
	if got := e.lastNotice(); e.shown() || len(e.kv.markers(t)) != 0 || !strings.HasSuffix(got, ". "+groupLeaveHint) {
		t.Errorf("not kept: shown %v, markers %v, notice %q", e.shown(), e.kv.markers(t), got)
	}

	e = newKeptEnv(t)
	e.failJoins()
	e.ownerJoins(roomG)
	waitFor(t, "the failure", func() bool { return strings.Contains(e.lastNotice(), "no room for you") })
	e.waitCallOver(roomG)
	if e.shown() || len(e.kv.markers(t)) != 0 || e.sess.dials.Load() != 1 {
		t.Errorf("going back: shown %v, markers %v, %d dials", e.shown(), e.kv.markers(t), e.sess.dials.Load())
	}
}

// A kept call that is just leaving is not taken over: the next join waits for the leave, which
// would otherwise clear it.
func TestKeptCallLeaving(t *testing.T) {
	leave := make(chan struct{})
	e := newGroupEnv(t, groupCalls(true), false)
	e.sess.over = make(chan struct{})
	e.pressAndHangUp(t)
	k := e.ghostJoined(t)
	k.mu.Lock()
	k.hangup = func() { <-leave }
	k.mu.Unlock()
	close(e.sess.over)
	waitFor(t, "the bot's leave to begin", func() bool {
		k.mu.Lock()
		defer k.mu.Unlock()
		return !k.hungUpAt.IsZero()
	})
	e.ownerJoins(roomG)
	time.Sleep(50 * time.Millisecond)
	if len(e.calls) != 0 {
		t.Error("joined before the bot had left")
	}
	close(leave)
	e.ghostJoined(t)
	if ms := e.kv.markers(t); !e.shown() || len(ms) != 1 {
		t.Errorf("shown %v, markers %v", e.shown(), ms)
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
