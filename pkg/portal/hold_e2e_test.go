//go:build e2e

package portal

import (
	"os"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// TestE2EHold is the portal's half of the hold (D75; pkg/bridge's TestE2EHold has the call's):
// your client is lost for good, the room keeps its call meanwhile, and a rejoin right after
// the end does not call the contact; a new call after LateRejoinWindow does.
func TestE2EHold(t *testing.T) {
	const script = "tests/hold/e2e.sh"
	if os.Getenv("WA_RTC_E2E_HOLD") == "" {
		t.Skip("WA_RTC_E2E_HOLD not set: run /home/vscode/.cache/m0-local/" + script)
	}
	e := newE2EEnv(t, e2eGetenv(t, script))
	e.setupRooms(t, "A")
	x := e.newHub(t, e.as.NewMautrixClient, nil, nil)
	room := e.rooms["A"]
	start := time.Now()

	l := e.lkTest(t, e.dir(t, "hold"), 5*time.Minute)
	leg := x.sess.dialled(t, 20*time.Second)
	leg.accept()
	e2eWaitFor(t, "bob's audio at WhatsApp", 20*time.Second, func() bool { return len(leg.recorded()) > 5*16000 })
	lost := time.Now()
	l.cmd.Process.Kill()
	const holding = "nobody is left in the Matrix call and nobody hung up (yet): holding the WhatsApp call"
	e2eWaitFor(t, "the hold", 40*time.Second, func() bool { return e.logs.line(holding) != nil })
	t.Logf("MEASURED held %.1f s after the loss", time.Since(lost).Seconds())
	held := time.Now()

	if got := x.h.CallCommand(t.Context(), room.ID, e.human.UserID, nil); got != replyInCall.text {
		t.Errorf("!wa call during the hold: %q", got)
	}
	key, _ := e.rawJoin(t, room.ID) // back by itself: the call goes on
	e2eWaitFor(t, "the resume", 10*time.Second, func() bool {
		return e.logs.line("back in the Matrix call: resuming the WhatsApp call") != nil
	})
	t.Logf("resumed %.1f s into the hold", time.Since(held).Seconds())
	time.Sleep(3 * time.Second)
	e.rawLost(t, e.human, room.ID, key)
	x.idle(t, room.ID, 45*time.Second)
	over := time.Now()
	if l := e.callOverLine(t, start); l["reason"] != "connection lost: nobody came back to the Matrix call within 30s" || l["holds"] != 2.0 {
		t.Errorf("call over %v", l)
	}
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call to "+e2eContact+" ended after ")

	time.Sleep(2 * time.Second)
	key, _ = e.rawJoin(t, room.ID) // too late
	e2eWaitFor(t, "the bot's notice", 10*time.Second, func() bool {
		return slices.Contains(e.notices(t, room.ID, e.botID, over), noticeCallEnded.text)
	})
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10")); len(c) > 0 {
		t.Error("the ghost joined for the late rejoin")
	}
	if n := x.sess.dials.Load(); n != 1 {
		t.Fatalf("dialled %d times after the late rejoin, want 1", n)
	}
	e.rawLeave(t, room.ID, key)

	time.Sleep(time.Until(over.Add(LateRejoinWindow + time.Second)))
	key, _ = e.rawJoin(t, room.ID) // a new call
	x.sess.dialled(t, 15*time.Second)
	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	if n := x.sess.dials.Load(); n != 2 {
		t.Errorf("dialled %d times, want 2", n)
	}
	e.testLostRejoin(t, x)
}

// testLostRejoin: the contact hangs up 10 s after your client was cut off, before your
// membership ended. The client is back after its leave and rejoins by itself: no call.
func (e *e2eEnv) testLostRejoin(t *testing.T, x *e2eHub) {
	room, key := e.rooms["A"], rtc.StateKey(e.human.UserID, "LKHUMAN", "10")
	l := e.lkTest(t, e.dir(t, "lost"), 5*time.Minute)
	leg := x.sess.dialled(t, 20*time.Second)
	leg.accept()
	e2eWaitFor(t, "bob's audio at WhatsApp", 20*time.Second, func() bool { return len(leg.recorded()) > 5*16000 })
	dials := x.sess.dials.Load()
	lost := time.Now()
	if err := l.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	defer l.cmd.Process.Signal(syscall.SIGCONT)
	time.Sleep(10 * time.Second)
	member := func() bool { return len(e.stateContent(t, room.ID, rtc.CallMemberType, key)) > 0 }
	if !member() {
		t.Error("the membership ended within 10 s: this tests nothing")
	}
	leg.end("hangup by peer")
	x.idle(t, room.ID, 15*time.Second)
	over := time.Now()
	e2eWaitFor(t, "the leave after the end", 20*time.Second, func() bool { return !member() })
	t.Logf("MEASURED the leave came %.1f s after the loss, %.1f s after the end", time.Since(lost).Seconds(), time.Since(over).Seconds())
	time.Sleep(10 * time.Second)
	if err := l.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	back := time.Now()
	e2eWaitFor(t, "the client's own rejoin", 20*time.Second, member)
	t.Logf("MEASURED rejoined %.1f s after the network was back, %.1f s after the end", time.Since(back).Seconds(), time.Since(over).Seconds())
	e2eWaitFor(t, "the bot's notice", 10*time.Second, func() bool {
		return slices.Contains(e.notices(t, room.ID, e.botID, over), noticeCallEnded.text)
	})
	time.Sleep(3 * time.Second)
	if n := x.sess.dials.Load(); n != dials {
		t.Errorf("the rejoin dialled: %d dials, want %d", n, dials)
	}
	l.cmd.Process.Signal(os.Interrupt)
	l.wait(t)
}
