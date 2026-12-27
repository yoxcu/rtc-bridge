//go:build e2e

package bridge

// The hold of a lost connection (D75) against the real Synapse and LiveKit: who hung up and
// whom LiveKit lost, in both orders, and what the call does then. A client is lost with
// SIGKILL (for good) or SIGSTOP (its network: no ICE, no websocket, no restart of its delayed
// leave; SIGCONT brings all back, and lk-test rejoins by itself as Element Call does).
// /home/vscode/.cache/m0-local/tests/hold/e2e.sh runs it, with pkg/portal's TestE2EHold.

import (
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const e2eNobodyBack = "connection lost: nobody came back to the Matrix call within 30s"

func TestE2EHold(t *testing.T) {
	if os.Getenv("WA_RTC_E2E_HOLD") == "" {
		t.Skip("WA_RTC_E2E_HOLD not set: run /home/vscode/.cache/m0-local/tests/hold/e2e.sh")
	}
	e := newE2EEnv(t, "hold")
	t.Run("hangup: lk-test", e.testHoldHangup)
	t.Run("hangup: LiveKit 20 ms before the leave", func(t *testing.T) { e.testHoldHangupOrder(t, 20*time.Millisecond, true) })
	t.Run("hangup: LiveKit 40 ms after the leave", func(t *testing.T) { e.testHoldHangupOrder(t, -40*time.Millisecond, true) })
	t.Run("hangup: LiveKit 4 s before the leave", func(t *testing.T) { e.testHoldHangupOrder(t, 4*time.Second, true) })
	t.Run("hangup: without a microphone", func(t *testing.T) { e.testHoldHangupOrder(t, 20*time.Millisecond, false) })
	t.Run("a short outage: no leave, no hold", func(t *testing.T) { e.testHoldOutage(t, 10*time.Second, 0) })
	t.Run("a 25 s outage", func(t *testing.T) { e.testHoldOutage(t, 25*time.Second, 0) })
	t.Run("back 10 s after the leave", func(t *testing.T) { e.testHoldOutage(t, 0, 10*time.Second) })
	t.Run("back 25 s after the leave", func(t *testing.T) { e.testHoldOutage(t, 0, 25*time.Second) })
	t.Run("nobody back, after a clean rejoin", e.testHoldNobodyBack)
	t.Run("the contact hangs up", e.testHoldFarEnds)
	t.Run("back on another device", e.testHoldNewDevice)
	t.Run("the contact hangs up 10 s after the loss", e.testLostFarEnds)
	t.Run("muted, and stalls", e.testLostMuteAndStall)
	t.Run("our own connection restarts", e.testLostOwnRestart)
}

// holdHuman is lk-test as the human on device, in the call for up to 5 minutes.
func (e *e2eEnv) holdHuman(t *testing.T, device string) *e2eLKTest {
	t.Helper()
	dir := filepath.Join(e.workdir, "hold-"+device)
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return e.lkTest(t, dir, 5*time.Minute, "-session", filepath.Join(e.workdir, "session-"+device+".json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", device)
}

// holdCall is an answered call with lk-test on device in it, whose audio WhatsApp hears.
func (e *e2eEnv) holdCall(t *testing.T, device string) (*e2eRun, *e2eLKTest) {
	t.Helper()
	c := e.start(t, time.Minute)
	e.waitRing(t, c.start)
	l := e.holdHuman(t, device)
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	c.hears(t, 20*time.Second)
	return c, l
}

// hears waits until the last second WhatsApp heard is the human's tone.
func (c *e2eRun) hears(t *testing.T, timeout time.Duration) {
	t.Helper()
	e2eWaitFor(t, "the human's audio at WhatsApp", timeout, func() bool {
		rec := c.wa.recorded()
		return len(rec) >= media.SampleRate && e2eGoertzel(rec[len(rec)-media.SampleRate:], e2eHumanHz) >= 0.1
	})
}

// at is when the call logged msg last; zero: never.
func (c *e2eRun) at(msg string) time.Time {
	lines := c.logs.lines(msg)
	if len(lines) == 0 {
		return time.Time{}
	}
	s, _ := lines[len(lines)-1]["time"].(string)
	at, _ := time.Parse(time.RFC3339Nano, s)
	return at
}

const (
	logLeft   = "left the Matrix call"
	logHold   = "nobody is left in the Matrix call and nobody hung up (yet): holding the WhatsApp call"
	logResume = "back in the Matrix call: resuming the WhatsApp call"
)

func (c *e2eRun) signal(t *testing.T, l *e2eLKTest, s os.Signal) time.Time {
	t.Helper()
	if err := l.cmd.Process.Signal(s); err != nil {
		t.Fatalf("lk-test: %v", err)
	}
	return time.Now()
}

// waitHold waits for the hold after a loss at lost.
func (c *e2eRun) waitHold(t *testing.T, lost time.Time) time.Time {
	t.Helper()
	e2eWaitFor(t, "the hold", 40*time.Second, func() bool { return c.at(logHold).After(lost) })
	at := c.at(logHold)
	c.pausedAfter(t, lost)
	t.Logf("lost: held %.1f s after the loss", at.Sub(lost).Seconds())
	return at
}

// pausedAfter checks that WhatsApp's media paused once since lost, about lk.LostAfter later.
func (c *e2eRun) pausedAfter(t *testing.T, lost time.Time) {
	t.Helper()
	since := c.pausesSince(lost)
	if len(since) != 1 {
		t.Fatalf("%d pauses and resumes since the loss, want one pause", len(since))
	}
	d := since[0].Sub(lost)
	t.Logf("MEASURED paused %v after the loss", d.Round(time.Millisecond))
	if d < lk.LostAfter-200*time.Millisecond || d > lk.LostAfter+500*time.Millisecond {
		t.Errorf("paused %v after the loss", d)
	}
}

func (c *e2eRun) pausesSince(at time.Time) []time.Time {
	return slices.DeleteFunc(c.wa.pauses(), func(p time.Time) bool { return p.Before(at) })
}

// testHoldHangup: lk-test ends its membership and leaves LiveKit; which of the two comes
// first here is chance.
func (e *e2eEnv) testHoldHangup(t *testing.T) {
	c, l := e.holdCall(t, "LKHUMAN")
	at := c.signal(t, l, os.Interrupt)
	out := c.wait(t, 20*time.Second)
	l.wait(t)
	e2eCheck(t, out, Answered, reasonEveryoneLeft)
	t.Logf("MEASURED lk-test: the far call ended %v after the leave came, %v after the Ctrl+C",
		out.Ended.Sub(c.at(logLeft)).Round(time.Millisecond), out.Ended.Sub(at).Round(time.Millisecond))
	if d := out.Ended.Sub(c.at(logLeft)); d > time.Second {
		t.Errorf("ended %v after the leave", d)
	}
	e.checkLeft(t)
}

// testHoldHangupOrder: the human leaves LiveKit lead before their membership ends (as
// NeoChat), or after it for a negative lead. LiveKit tells of it at once for someone with a
// microphone, and within 3 s for someone who publishes nothing.
func (e *e2eEnv) testHoldHangupOrder(t *testing.T, lead time.Duration, microphone bool) {
	c := e.start(t, time.Minute)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	room := e.holdJoin(t, "E2ERAW", microphone)
	e2eWaitFor(t, "the answer", 10*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	time.Sleep(3 * time.Second)
	at := time.Now()
	if lead > 0 {
		room.Close()
		time.Sleep(lead)
		e.rawLost(t, key)
	} else {
		e.rawLost(t, key)
		time.Sleep(-lead)
		room.Close()
	}
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, Answered, reasonEveryoneLeft)
	t.Logf("MEASURED LiveKit %v before the leave, microphone %v: the far call ended %v after the leave came, %v after the hangup began; pauses %d",
		lead, microphone, out.Ended.Sub(c.at(logLeft)).Round(time.Millisecond), out.Ended.Sub(at).Round(time.Millisecond), len(c.wa.pauses()))
	limit := time.Second
	if !microphone {
		limit = 4 * time.Second
	}
	if lead > 0 {
		limit += lead
		if n := len(c.wa.pauses()); microphone && n != 0 {
			t.Errorf("%d pauses for someone who hung up in LiveKit first", n)
		}
	}
	if d := out.Ended.Sub(at); d > limit {
		t.Errorf("ended %v after the hangup", d)
	}
}

// holdJoin joins LiveKit as the human on device, without a membership.
func (e *e2eEnv) holdJoin(t *testing.T, device id.DeviceID, microphone bool) *lk.Room {
	t.Helper()
	url, token := e.sfuAs(t, device)
	room, err := lk.Join(t.Context(), lk.Options{URL: url, Token: token, Log: e.log.With().Str("leg", string(device)).Logger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(room.Close)
	if !microphone {
		return room
	}
	if err := room.Publish(t.Context(), "e2e", media.NewClip(e2eSine(e2eHumanHz), true), media.RealClock{}); err != nil {
		t.Fatal(err)
	}
	return room
}

// testHoldOutage: the human's network is gone for outage, or until afterLeave after the
// homeserver ended their membership; the call goes on, and is held only after that leave.
func (e *e2eEnv) testHoldOutage(t *testing.T, outage, afterLeave time.Duration) {
	c, l := e.holdCall(t, "LKHUMAN")
	lost := c.signal(t, l, syscall.SIGSTOP)
	defer l.cmd.Process.Signal(syscall.SIGCONT)
	if afterLeave > 0 {
		held := c.waitHold(t, lost)
		time.Sleep(time.Until(held.Add(afterLeave)))
	} else {
		time.Sleep(outage)
	}
	held := c.at(logHold).After(lost)
	c.pausedAfter(t, lost)
	back := c.signal(t, l, syscall.SIGCONT)
	if want := outage != 10*time.Second; held != want {
		t.Errorf("held %v after %v, want %v", held, back.Sub(lost), want)
	}
	e2eWaitFor(t, "the resume", 25*time.Second, func() bool { return c.at(logResume).After(back) })
	t.Logf("MEASURED outage %.1f s: resumed %v after the network was back", back.Sub(lost).Seconds(),
		c.at(logResume).Sub(back).Round(time.Millisecond))
	time.Sleep(time.Second) // no old second of the tone
	c.hears(t, 40*time.Second)
	if n := len(c.wa.pauses()); n != 2 {
		t.Errorf("%d pauses and resumes, want one of each", n)
	}
	t.Logf("MEASURED WhatsApp hears the human again within %v of the network's return", time.Since(back).Round(100*time.Millisecond))
	c.signal(t, l, os.Interrupt)
	out := c.wait(t, 40*time.Second)
	l.wait(t)
	e2eCheck(t, out, Answered, reasonEveryoneLeft)
	if d := out.Ended.Sub(c.at(logLeft)); d > time.Second {
		t.Errorf("the hangup after the rejoin ended the call %v after the leave", d)
	}
	e2eCalls(t, c.wa.calls(), "answer", "hangup "+reasonEveryoneLeft)
}

// testHoldNobodyBack: an old session said goodbye at a rejoin (rule 2); the new one's loss
// is a loss all the same, and ends the call after the hold.
func (e *e2eEnv) testHoldNobodyBack(t *testing.T) {
	c := e.start(t, time.Minute)
	e.waitRing(t, c.start)
	old := e.holdJoin(t, "LKHUMAN", true)
	l := e.holdHuman(t, "LKHUMAN2")
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	c.hears(t, 20*time.Second)
	l.cmd.Process.Kill() // LKHUMAN2 is lost, but LKHUMAN comes before its leave
	key := rtc.StateKey(e.human.UserID, "LKHUMAN", e.roomVersion)
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.human.SendStateEvent(t.Context(), e.room, rtc.CallMemberEventType, key,
		rtc.MemberContent(e.human.UserID, "LKHUMAN", svc, e.room, rtc.IntentAudio)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.rawLost(t, key) })
	old.Close() // the goodbye of the first session
	time.Sleep(3 * time.Second)
	l = e.holdHuman(t, "LKHUMAN") // the same identity's new session
	time.Sleep(20 * time.Second)  // LKHUMAN2's leave comes: nothing changes
	c.hears(t, 10*time.Second)
	if !c.at(logHold).IsZero() {
		t.Error("held although LKHUMAN is in the call")
	}
	lost := time.Now()
	l.cmd.Process.Kill()
	held := c.waitHold(t, lost)
	out := c.wait(t, 45*time.Second)
	e2eCheck(t, out, Answered, e2eNobodyBack)
	t.Logf("MEASURED nobody back: ended %v after the leave, %v after the loss", out.Ended.Sub(held).Round(time.Millisecond),
		out.Ended.Sub(lost).Round(100*time.Millisecond))
	if d := out.Ended.Sub(held); d < 29*time.Second || d > 31*time.Second {
		t.Errorf("ended %v after the hold began", d)
	}
	if out.Lost.IsZero() || len(c.wa.pauses()) != 1 {
		t.Errorf("lost at %v, %d pauses", out.Lost, len(c.wa.pauses()))
	}
	e2eCalls(t, c.wa.calls(), "answer", "hangup "+e2eNobodyBack)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		"WhatsApp call from "+e2eCaller+" ended after "+minSec(out.Ended.Sub(out.Answered))+" (your connection was lost)")
}

// testHoldFarEnds: the contact hangs up during the hold.
func (e *e2eEnv) testHoldFarEnds(t *testing.T) {
	c, l := e.holdCall(t, "LKHUMAN")
	lost := time.Now()
	l.cmd.Process.Kill()
	c.waitHold(t, lost)
	time.Sleep(5 * time.Second)
	at := time.Now()
	c.wa.end("hangup by peer")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "whatsapp: hangup by peer")
	t.Logf("MEASURED the contact hangs up: ended %v later", out.Ended.Sub(at).Round(time.Millisecond))
	if d := out.Ended.Sub(at); d > time.Second || out.Lost.IsZero() {
		t.Errorf("ended %v after the contact's hangup, lost at %v", d, out.Lost)
	}
	e.checkLeft(t)
}

// testHoldNewDevice: the human is back on another device.
func (e *e2eEnv) testHoldNewDevice(t *testing.T) {
	c, l := e.holdCall(t, "LKHUMAN")
	lost := time.Now()
	l.cmd.Process.Kill()
	held := c.waitHold(t, lost)
	time.Sleep(5 * time.Second)
	l = e.holdHuman(t, "LKHUMAN2")
	e2eWaitFor(t, "the resume", 20*time.Second, func() bool { return c.at(logResume).After(held) })
	t.Logf("MEASURED another device: held for %v", c.at(logResume).Sub(held).Round(time.Millisecond))
	time.Sleep(time.Second)
	c.hears(t, 20*time.Second)
	c.signal(t, l, os.Interrupt)
	out := c.wait(t, 20*time.Second)
	l.wait(t)
	e2eCheck(t, out, Answered, reasonEveryoneLeft)
}

// testLostFarEnds: the contact hangs up before the human's membership ended.
func (e *e2eEnv) testLostFarEnds(t *testing.T) {
	c, l := e.holdCall(t, "LKHUMAN")
	lost := c.signal(t, l, syscall.SIGSTOP)
	time.Sleep(10 * time.Second)
	c.pausedAfter(t, lost)
	c.wa.end("hangup by peer")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "whatsapp: hangup by peer")
	if !c.at(logLeft).IsZero() || out.Lost.IsZero() {
		t.Errorf("membership left at %v, lost at %v; want an active one, and lost", c.at(logLeft), out.Lost)
	}
	c.signal(t, l, syscall.SIGCONT)
	c.signal(t, l, os.Interrupt)
	l.wait(t)
}

// testLostMuteAndStall: someone muted is not lost, nor are they after a stall of 1.5 s; of
// 4 s they are, and WhatsApp gets media again with their first packets.
func (e *e2eEnv) testLostMuteAndStall(t *testing.T) {
	c := e.start(t, time.Minute)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	room := e.holdJoin(t, "E2ERAW", true)
	c.hears(t, 20*time.Second)

	room.Mute(true)
	time.Sleep(10 * time.Second)
	room.Mute(false)
	time.Sleep(3 * time.Second)
	c.hears(t, 5*time.Second)
	if n := len(c.wa.pauses()); n != 0 {
		t.Errorf("%d pauses while muted", n)
	}
	room.Stall(1500 * time.Millisecond)
	time.Sleep(4 * time.Second)
	if n := len(c.wa.pauses()); n != 0 {
		t.Errorf("%d pauses for a stall of 1.5 s", n)
	}
	at := time.Now()
	room.Stall(4 * time.Second)
	time.Sleep(3 * time.Second)
	c.pausedAfter(t, at)
	time.Sleep(3 * time.Second)
	if p := c.pausesSince(at); len(p) != 2 {
		t.Errorf("%d pauses and resumes for a stall of 4 s, want one of each", len(p))
	} else {
		t.Logf("MEASURED resumed %v after the media came again", p[1].Sub(at.Add(4*time.Second)).Round(time.Millisecond))
	}
	c.hears(t, 5*time.Second)
	room.Close()
	e.rawLost(t, key)
	e2eCheck(t, c.wait(t, 20*time.Second), Answered, reasonEveryoneLeft)
}

// testLostOwnRestart: our own LiveKit connection restarts. Whatever pause that makes ends with
// the human's first packets, and the call goes on.
func (e *e2eEnv) testLostOwnRestart(t *testing.T) {
	c, l := e.holdCall(t, "LKHUMAN")
	at := time.Now()
	c.matrixCall().lk.(*lk.Room).Simulate(lksdk.SimulateNodeFailure)
	time.Sleep(10 * time.Second)
	c.hears(t, 10*time.Second)
	p := c.pausesSince(at)
	for _, p := range p {
		t.Logf("MEASURED a pause or resume %v after our connection broke", p.Sub(at).Round(time.Millisecond))
	}
	if len(p)%2 != 0 {
		t.Error("still paused")
	}
	c.signal(t, l, os.Interrupt)
	e2eCheck(t, c.wait(t, 20*time.Second), Answered, reasonEveryoneLeft)
	l.wait(t)
}
