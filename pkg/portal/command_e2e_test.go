//go:build e2e

package portal

// m7-plan §6.2's portal scenarios: E9's D32 half (a call bob starts with the video
// intent is dialled as a WhatsApp video call) and E16-E18, `!wa call` (D42), which the
// test runs as the glue would, Hub.CallCommand. tests/m7/e2e.sh runs them
// (TestE2E/(camera|command)); tests/m5/e2e.sh with the rest.

import (
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// e2eRingbackHz is media.Ringback's tone.
const e2eRingbackHz = 425

// rawJoinIntent is rawJoin with the membership's m.call.intent.
func (e *e2eEnv) rawJoinIntent(t *testing.T, room id.RoomID, intent rtc.Intent) string {
	t.Helper()
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	key := rtc.StateKey(e.human.UserID, "E2ERAW", "10")
	if _, err := e.human.SendStateEvent(t.Context(), room, rtc.CallMemberEventType, key,
		rtc.MemberContent(e.human.UserID, "E2ERAW", svc, room, intent)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.rawLost(t, e.human, room, key) })
	return key
}

// rawPress is rawJoin with the ring notification that Element Call sends when a person starts
// the call.
func (e *e2eEnv) rawPress(t *testing.T, room id.RoomID) string {
	t.Helper()
	key, member := e.rawJoin(t, room)
	if _, err := e.human.SendMessageEvent(t.Context(), room, rtc.NotificationEventType,
		rtc.NotificationContent(member, nil, 90*time.Second, time.Now(), rtc.IntentAudio)); err != nil {
		t.Fatal(err)
	}
	return key
}

// ghostJoins are the ghost's non-empty call.member events in room since since.
func (e *e2eEnv) ghostJoins(t *testing.T, room Room, since time.Time) []*event.Event {
	t.Helper()
	return slices.DeleteFunc(e.timeline(t, room.ID, since), func(evt *event.Event) bool {
		return evt.Type.Type != rtc.CallMemberType || evt.Sender != room.Ghost || len(evt.Content.Raw) == 0
	})
}

// ringsIn are the ring notifications sent in room since since.
func (e *e2eEnv) ringsIn(t *testing.T, room id.RoomID, since time.Time) []*event.Event {
	t.Helper()
	return slices.DeleteFunc(e.timeline(t, room, since), func(evt *event.Event) bool {
		return evt.Type.Type != rtc.NotificationType
	})
}

// gateFree reports whether the login's gate admits a call now (and releases it again).
func (x *e2eHub) gateFree() bool {
	ok, _ := x.l.gate.Admit()
	if ok {
		x.l.gate.Release()
	}
	return ok
}

// callOverLine is the hubs' last call over line since since (nil: none).
func (e *e2eEnv) callOverLine(t *testing.T, since time.Time) map[string]any {
	t.Helper()
	l := e.lastLine(t, "call over")
	if at, err := time.Parse(time.RFC3339Nano, l["time"].(string)); err != nil || at.Before(since) {
		return nil
	}
	return l
}

// testVideoTrigger (E9, D32): bob's call.member with the intent "video" is the trigger
// of a WhatsApp video call: the ghost joins with "video" and the Dialer gets video=true.
func (e *e2eEnv) testVideoTrigger(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	n := int(x.sess.dials.Load())
	key := e.rawJoinIntent(t, room.ID, rtc.IntentVideo)
	x.sess.dialled(t, 15*time.Second)
	videos := x.sess.dialVideos(n)
	t.Logf("a video trigger: the Dialer's video %v", videos)
	if !slices.Equal(videos, []bool{true}) {
		t.Errorf("the Dialer's video %v, want one video dial", videos)
	}
	e.checkIntent(t, room, "video")
	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	e.checkNotices(t, room.ID, room.Ghost, start, "Call to "+e2eContact+" cancelled")
	if l := e.callOverLine(t, start); l == nil || l["start"] != "membership" {
		t.Errorf("call over %v, want start=membership", l)
	}
	time.Sleep(e2ePause)
}

// e2eRingbackThenAccept checks bob's recording of the ghost's track: the ringback's
// 425 Hz bursts and none of the callee's 440 Hz before the callee's audio starts, then
// the callee. The ringback loops (1 s on, 4 s off): every 5 s before the callee holds a
// burst, so one that plays once fails once the recording before the accept is longer
// than a period. It returns where the callee starts.
func e2eRingbackThenAccept(t *testing.T, rec []float32) time.Duration {
	t.Helper()
	const block = 200 * time.Millisecond // whole periods of both tones
	n := media.Samples(block)
	var ring, callee []bool
	for i := 0; i+n <= len(rec); i += n {
		w := rec[i : i+n]
		r, c := e2eGoertzel(w, e2eRingbackHz), e2eGoertzel(w, e2eWAHz)
		ring = append(ring, r >= 0.1 && c <= r/5)
		callee = append(callee, c >= 0.1 && r <= c/5)
	}
	at := -1
	for i := 0; i+5 <= len(callee); i++ {
		if !slices.Contains(callee[i:i+5], false) {
			at = i
			break
		}
	}
	if at < 0 {
		t.Errorf("no second of the callee's %d Hz in bob's recording", e2eWAHz)
		return 0
	}
	rang, early := 0, 0
	for i := range at {
		if ring[i] {
			rang++
		}
		if callee[i] {
			early++
		}
	}
	t.Logf("bob heard %v of ringback, then the callee from %v into the recording", time.Duration(rang)*block,
		time.Duration(at)*block)
	if rang*int(block/time.Millisecond) < 600 || early > 0 {
		t.Errorf("before the accept: %v of ringback (want ≥ 0.6 s), %d blocks of the callee's tone (want 0)",
			time.Duration(rang)*block, early)
	}
	period := int(5 * time.Second / block)
	for i := 0; i+period <= at; i++ {
		n := 0
		for _, r := range ring[i : i+period] {
			if r {
				n++
			}
		}
		if time.Duration(n)*block < 600*time.Millisecond {
			t.Errorf("%v of ringback in the 5 s from %v into the recording, want ≥ 0.6 s (one burst a period)",
				time.Duration(n)*block, time.Duration(i)*block)
			break
		}
	}
	return time.Duration(at) * block
}

// testCommandAnswer (E16): `!wa call` makes the ghost join with the intent "audio" and
// ring bob once; nothing is dialled until bob joins (lk-test), then once with
// video=false; bob hears the ringback until the callee accepts, then the callee; tones
// both ways; bob's leave ends the call as answered, with the end notice; the gate is free.
func (e *e2eEnv) testCommandAnswer(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	n := int(x.sess.dials.Load())
	if got := x.h.CallCommand(t.Context(), room.ID, e.human.UserID, nil); got != "" {
		t.Fatalf("CallCommand = %q, want the ring", got)
	}
	ring := e.waitRing(t, start)
	e.checkRing(t, ring)
	if ring.Content["m.call.intent"] != "audio" {
		t.Errorf("the ring's m.call.intent %v, want audio", ring.Content["m.call.intent"])
	}
	e.checkIntent(t, room, "audio")
	time.Sleep(2 * time.Second)
	if d := x.sess.dials.Load(); int(d) != n {
		t.Fatalf("dialled %d times before bob joined", int(d)-n)
	}
	joined := time.Now()
	dir := e.dir(t, "command")
	lkt := e.lkTest(t, dir, 25*time.Second) // bob answers the ring
	leg := x.sess.dialled(t, 20*time.Second)
	t.Logf("dialled %v after bob's lk-test started", time.Since(joined).Round(time.Millisecond))
	time.Sleep(8 * time.Second) // WhatsApp rings; bob hears the ringback
	leg.accept()
	lkt.wait(t)
	x.idle(t, room.ID, 15*time.Second)
	if videos := x.sess.dialVideos(n); !slices.Equal(videos, []bool{false}) {
		t.Errorf("the Dialer's video %v, want one voice dial", videos)
	}
	if rs := e.ringsIn(t, room.ID, start); len(rs) != 1 || len(e.ghostJoins(t, room, start)) != 1 {
		t.Errorf("%d rings and %d joins of the ghost's, want one each", len(rs), len(e.ghostJoins(t, room, start)))
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call to "+e2eContact+" ended after ")
	if l := e.callOverLine(t, start); l == nil || l["result"] != "answered" || l["start"] != "command" {
		t.Errorf("call over %v, want answered, start=command", l)
	}
	if !x.gateFree() {
		t.Error("the gate is still closed after the call")
	}
	e2eTone(t, "fake WhatsApp leg (what the callee hears)", e2eTrim(leg.recorded(), 2*time.Second, time.Second), e2eHumanHz, e2eWAHz)
	rec := e.recording(t, dir)
	if at := e2eRingbackThenAccept(t, rec); at > 0 && media.Samples(at+3*time.Second) < len(rec) {
		e2eTone(t, "lk-test recording after the accept (what bob hears)", e2eTrim(rec[media.Samples(at):], time.Second,
			time.Second), e2eWAHz, e2eHumanHz, e2eRingbackHz)
	}
	time.Sleep(e2ePause)
}

// testCommandUnanswered (E17): bob declines the command's ring: nothing is dialled, the
// call ends as caller gone with the cancelled notice. Then the ring times out with nobody
// joining: nothing dialled; bob's call.member 2 s later is a late answer inside
// LateAnswerWindow, refused as call_ended, nothing dialled.
func (e *e2eEnv) testCommandUnanswered(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	n := x.sess.dials.Load()
	t.Run("declined", func(t *testing.T) {
		start := time.Now()
		if got := x.h.CallCommand(t.Context(), room.ID, e.human.UserID, nil); got != "" {
			t.Fatalf("CallCommand = %q, want the ring", got)
		}
		ring := e.waitRing(t, start)
		e.decline(t, room.ID, ring.ID)
		x.idle(t, room.ID, 15*time.Second)
		e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
		e.checkNotices(t, room.ID, room.Ghost, start, "Call to "+e2eContact+" cancelled")
		if l := e.callOverLine(t, start); l == nil || l["result"] != "caller gone" || l["start"] != "command" {
			t.Errorf("call over %v, want caller gone, start=command", l)
		}
		time.Sleep(e2ePause)
	})
	t.Run("rung out, then a late answer", func(t *testing.T) {
		x.h.t.ring, x.h.t.lateAnswer = 5*time.Second, LateAnswerWindow // read by the call's goroutine, started after this
		defer func() {
			x.h.t.ring, x.h.t.lateAnswer = bridge.MaxRingTimeout, e2eLateAnswer
			x.h.mu.Lock()
			delete(x.h.late, room.ID)
			x.h.mu.Unlock()
		}()
		start := time.Now()
		if got := x.h.CallCommand(t.Context(), room.ID, e.human.UserID, nil); got != "" {
			t.Fatalf("CallCommand = %q, want the ring", got)
		}
		ring := e.waitRing(t, start)
		if lt, _ := ring.Content["lifetime"].(float64); lt != 5000 {
			t.Errorf("ring lifetime %v ms, want the 5 s ring timeout", ring.Content["lifetime"])
		}
		x.idle(t, room.ID, 15*time.Second)
		e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
		if l := e.callOverLine(t, start); l == nil || l["result"] != "caller gone" {
			t.Errorf("call over %v, want caller gone", l)
		}
		time.Sleep(2 * time.Second)
		late := time.Now()
		key := e.rawJoinIntent(t, room.ID, rtc.IntentAudio)
		e2eWaitFor(t, "the refusal notice", 10*time.Second, func() bool {
			return len(e.notices(t, room.ID, e.botID, late)) > 0
		})
		if got := e.notices(t, room.ID, e.botID, late); !slices.Equal(got, []string{noticeCallEnded.text}) {
			t.Errorf("bot notices %q, want the late answer's", got)
		}
		if j := e.ghostJoins(t, room, late); len(j) > 0 {
			t.Error("the ghost joined for the late answer")
		}
		e.rawLeave(t, room.ID, key)
		time.Sleep(time.Second)
	})
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Errorf("dialled %d times", d)
	}
	time.Sleep(e2ePause)
}

// testCommandRefused (E18): a second command while the first rings gets the "already
// ringing" text (still one ring, one join); the command in portal B while A rings gets
// the busy text; an argument gets the usage; with calls off the calls_off text. None of
// them joins or rings.
func (e *e2eEnv) testCommandRefused(t *testing.T, x *e2eHub) {
	a, b := e.rooms["A"], e.rooms["B"]
	start := time.Now()
	n := x.sess.dials.Load()
	if got := x.h.CallCommand(t.Context(), a.ID, e.human.UserID, nil); got != "" {
		t.Fatalf("CallCommand = %q, want the ring", got)
	}
	ring := e.waitRing(t, start)
	for _, c := range []struct {
		room Room
		args []string
		want string
	}{
		{a, nil, replyInCall.text},
		{b, nil, noticeBusy.text},
		{a, []string{"+10000000002"}, waNet.replyUsage("!wa").text},
	} {
		if got := x.h.CallCommand(t.Context(), c.room.ID, e.human.UserID, c.args); got != c.want {
			t.Errorf("CallCommand %v in %s = %q, want %q", c.args, c.room.ID, got, c.want)
		}
	}
	time.Sleep(2 * time.Second)
	if r, j := e.ringsIn(t, a.ID, start), e.ghostJoins(t, a, start); len(r) != 1 || len(j) != 1 {
		t.Errorf("portal A: %d rings, %d joins of the ghost's; want one each", len(r), len(j))
	}
	if r, j := e.ringsIn(t, b.ID, start), e.ghostJoins(t, b, start); len(r) != 0 || len(j) != 0 {
		t.Errorf("portal B: %d rings, %d joins of the ghost's; want none", len(r), len(j))
	}
	e.decline(t, a.ID, ring.ID)
	x.idle(t, a.ID, 15*time.Second)
	time.Sleep(e2ePause)

	e.setting(t, x, "off")
	off := time.Now()
	if got, want := x.h.CallCommand(t.Context(), a.ID, e.human.UserID, nil), noticeCallsOff("!wa").text; got != want {
		t.Errorf("CallCommand with calls off = %q, want %q", got, want)
	}
	time.Sleep(2 * time.Second)
	if r, j := e.ringsIn(t, a.ID, off), e.ghostJoins(t, a, off); len(r) != 0 || len(j) != 0 {
		t.Errorf("calls off: %d rings, %d joins of the ghost's; want none", len(r), len(j))
	}
	refused := strings.Count(e.logs.String(), `"message":"call command refused"`)
	t.Logf("%d \"call command refused\" lines in the run", refused)
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Errorf("dialled %d times", d)
	}
	if !x.gateFree() {
		t.Error("the gate is closed after the refusals")
	}
	time.Sleep(e2ePause)
}
