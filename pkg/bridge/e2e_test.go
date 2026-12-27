//go:build e2e

package bridge

// The local end-to-end of m3-plan §8 and m4-plan §4: RunInbound and RunOutbound with
// the real Matrix leg (the bot is a harness user), a fake WhatsApp leg that says 440 Hz
// and records what it hears (outbound: handed out by a fake Dialer), and a second
// harness user as the human, either through the M2 lk-test binary (real LiveKit media,
// publishing 660 Hz) or through raw client-API requests. The video scenarios of m6-plan
// §8.2 add the fake leg's camera (e2evideo.Source, the Main clip at 15 fps) and watch the
// bot's camera track with in-process LiveKit viewers (e2evideo.Subscriber). The harness
// scripts /home/vscode/.cache/m0-local/tests/m3/e2e.sh, tests/m4/e2e.sh and
// tests/m6/e2e.sh set the environment:
//
//	WA_RTC_E2E_HS           homeserver base URL
//	WA_RTC_E2E_ROOM         the unencrypted call room both users are joined to
//	WA_RTC_E2E_BOT_TOKEN    access token of the bot (its device is the call identity)
//	WA_RTC_E2E_HUMAN_TOKEN  access token of the human (raw requests, /notifications)
//	WA_RTC_E2E_HUMAN_PASSWORD, WA_RTC_E2E_LKTEST, WA_RTC_E2E_WORKDIR
//	                        the human's password for lk-test's first login, the
//	                        rtc-bridge binary and a directory for its sessions,
//	                        logs and recordings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

const (
	e2eCaller     = "E2E caller (+10000000001)"
	e2eCallee     = "E2E callee (+10000000002)"
	e2eCallerHz   = 440 // what the fake WhatsApp side says, caller or callee
	e2eHumanHz    = 660 // what lk-test publishes as the human
	e2eRingbackHz = 425 // media.Ringback
)

// e2eEnv is one test run against the harness.
type e2eEnv struct {
	hs, workdir, lktest, password string
	room                          id.RoomID
	bot, human                    *mautrix.Client
	roomVersion                   string // for state keys
	matrix                        *Matrix
	matrixLogs                    *logBuf // matrix's log (the LiveKit rooms' lines), all calls
	router                        *e2eRouter
	log                           zerolog.Logger
	console                       io.Writer           // log's writer; each call's log also goes to its run's logs
	clip                          [][]byte            // the fake leg's camera: pkg/media's Main clip
	rings                         map[id.EventID]bool // rings already seen
	lastEnd                       time.Time           // when the previous call's RunInbound returned
}

// e2ePause spaces the calls: each sends about five events as the bot, and the
// harness's rc_message (0.5/s, burst 30, as on the test server) would refuse some of a quick
// series with 429. Back-to-back runs still need a minute in between.
const e2ePause = 8 * time.Second

func TestE2E(t *testing.T) {
	e := newE2EEnv(t, "m3")

	// Each scenario starts from an empty call; they run in this order.
	t.Run("answer, audio both ways, everyone left", e.testAnswerAudio)
	t.Run("decline", e.testDecline)
	t.Run("ring timeout", e.testRingTimeout)
	t.Run("caller gone", e.testCallerGone)
	t.Run("everyone left (raw membership)", e.testEveryoneLeftRaw)
	t.Run("human already in the call", e.testAlreadyPresent)
	t.Run("interrupted", e.testInterrupted)
	t.Run("caller hangs up after the answer", e.testCallerGoneAfterAnswer)
	t.Run("matrix leg superseded before the answer", e.testSuperseded)

	// Outbound (m4-plan §4).
	t.Run("outbound: ringback, accept, audio both ways, everyone left", e.testOutAnswerAudio)
	t.Run("outbound: human already in the call", e.testOutAlreadyPresent)
	t.Run("outbound: decline of the ring", e.testOutDecline)
	t.Run("outbound: ring timeout", e.testOutRingTimeout)
	t.Run("outbound: dial error", e.testOutDialError)
	t.Run("outbound: callee rejects", e.testOutReject)
	t.Run("outbound: dial timeout", e.testOutDialTimeout)
	t.Run("outbound: human leaves while WhatsApp rings", e.testOutLeaveWhileRinging)

	// Video (m6-plan §8.2): WhatsApp's camera in LiveKit.
	t.Run("video: answer, camera off and on, idle, resume", e.testAnswerVideo)
	t.Run("video: a viewer's PLI, a late joiner", e.testVideoPLI)
	t.Run("video: switch to video after the answer", e.testUpgradeVideo)
	t.Run("video: outbound, video from the accept", e.testOutAnswerVideo)
	t.Run("video: a call that bridges no video (VideoNone)", e.testNoVideo)
	t.Run("video: a turned picture rotated, then passed through again", e.testRotateVideo)

	// The Matrix camera toward WhatsApp (m7-plan §6.2, camera_e2e_test.go).
	t.Run("camera: inbound video call, request, mute, pause (E1, E3, E4, E14)", e.testCameraInbound)
	t.Run("camera: layers and sizes (E2, E6)", e.testCameraLayers)
	t.Run("camera: two cameras (E5)", e.testCameraTwo)
	t.Run("camera: both ways (E7)", e.testCameraBothWays)
	t.Run("camera: a call that bridges no video (E8)", e.testCameraNone)
	t.Run("camera: outbound, from the accept (E9)", e.testCameraOutbound)
	t.Run("camera: ffmpeg missing (E10)", e.testCameraNoFFmpeg)
	t.Run("camera: reconnect (E11)", e.testCameraReconnect)
	t.Run("camera: membership re-sent (E12)", e.testCameraMemberResent)
	t.Run("camera: published muted, unpublished (E13)", e.testCameraPublishedMuted)
	t.Run("camera: left ringing (E15)", e.testCameraLeftRinging)
}

// newE2EEnv connects to the harness, which tests/<script>/e2e.sh sets up (skipping the
// test without it): the bot's Matrix with its /sync and router, and the human's client.
func newE2EEnv(t *testing.T, script string) *e2eEnv {
	t.Helper()
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s not set: run /home/vscode/.cache/m0-local/tests/%s/e2e.sh", k, script)
		}
		return v
	}
	console := zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}
	e := &e2eEnv{hs: get("WA_RTC_E2E_HS"), room: id.RoomID(get("WA_RTC_E2E_ROOM")),
		workdir: get("WA_RTC_E2E_WORKDIR"), lktest: get("WA_RTC_E2E_LKTEST"), password: get("WA_RTC_E2E_HUMAN_PASSWORD"),
		log: zerolog.New(console).With().Timestamp().Logger(), console: console, clip: e2evideo.MainClip(t),
		rings: map[id.EventID]bool{}}
	zerolog.DurationFieldUnit = time.Second // as cmd's logger
	zerolog.TimeFieldFormat = time.RFC3339Nano
	ctx := t.Context()
	lk.SetSDKLogger(e.log.Level(zerolog.WarnLevel))
	e.bot = e2eClient(t, e.hs, get("WA_RTC_E2E_BOT_TOKEN"))
	e.human = e2eClient(t, e.hs, get("WA_RTC_E2E_HUMAN_TOKEN"))
	info, err := rtc.Prepare(ctx, e.human, e.room, e.log)
	if err != nil {
		t.Fatalf("human: %v", err)
	}
	e.roomVersion = info.Version
	e.matrixLogs = &logBuf{}
	if e.matrix, err = NewMatrix(ctx, e.bot, e.room, &http.Client{},
		e.log.Output(zerolog.MultiLevelWriter(console, e.matrixLogs))); err != nil {
		t.Fatalf("NewMatrix: %v", err)
	}
	e.router = e2eStartSync(t, ctx, e.bot, e.room, e.log)
	return e
}

// testAnswerAudio: the human joins with lk-test (660 Hz) after the ring, WhatsApp is
// answered, audio flows both ways, and the human's leave ends the call.
func (e *e2eEnv) testAnswerAudio(t *testing.T) {
	c := e.start(t, 60*time.Second)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 60*time.Second, rtc.IntentAudio)

	dir := filepath.Join(e.workdir, "answer")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	viewer := e.subscribe(t, "E2EVIEWER")
	lkt := e.lkTest(t, dir, 15*time.Second, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	e.checkIntent(t, rtc.IntentAudio) // a WhatsApp voice call (m6-plan D12)
	e.checkVoiceOnly(t, viewer)
	out := c.wait(t, 90*time.Second)
	lkt.wait(t)

	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	if out.FirstJoin.IsZero() || out.Answered.Sub(out.FirstJoin) > 2*time.Second {
		t.Errorf("answered %v after the first join (first join at %v)", out.Answered.Sub(out.FirstJoin), out.FirstJoin)
	}
	if out.Bound.IsZero() || out.Ready.IsZero() || out.Rang.IsZero() {
		t.Errorf("bound %v, ready %v, rang %v: want all set", out.Bound, out.Ready, out.Rang)
	}
	e2eCalls(t, c.wa.calls(), "answer", "hangup everyone left the Matrix call")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		fmt.Sprintf("WhatsApp call from %s ended after %s", e2eCaller, minSec(out.Ended.Sub(out.Answered))))

	// WhatsApp heard the human: lk-test sends its call.member before its LiveKit
	// connection is up, so its audio starts a little after the answer.
	heard := c.wa.recorded()
	first := slices.IndexFunc(heard, func(v float32) bool { return v > 0.05 || v < -0.05 })
	t.Logf("fake WhatsApp leg recorded %.1f s after the answer; the human's audio started %v after it",
		media.Duration(len(heard)).Seconds(), media.Duration(first).Round(10*time.Millisecond))
	e2eTone(t, "fake WhatsApp leg (what the caller hears)", e2eTrim(heard, 3*time.Second, time.Second), e2eHumanHz, e2eCallerHz)

	// The human heard the caller: lk-test's recording of the bot's track.
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's track)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("lk-test recorded %.1f s of the bot's track (%s)", media.Duration(len(rec)).Seconds(), filepath.Base(files[0]))
	e2eTone(t, "lk-test recording (what the human hears)", e2eTrim(rec, 2*time.Second, time.Second), e2eCallerHz, e2eHumanHz)
}

// testDecline: a decline of another notification is ignored, one of ours rejects
// WhatsApp and leaves Matrix.
func (e *e2eEnv) testDecline(t *testing.T) {
	c := e.start(t, 60*time.Second)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 60*time.Second, rtc.IntentAudio)

	e.decline(t, e.botMemberEventID(t)) // any event but our ring
	select {
	case out := <-c.out:
		t.Fatalf("a decline of another notification ended the call: %+v", out)
	case <-time.After(2 * time.Second):
	}
	e.decline(t, ring.ID)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Declined, "declined by "+string(e.human.UserID))
	if out.Err != nil {
		t.Errorf("Err = %v", out.Err)
	}
	e2eCalls(t, c.wa.calls(), "reject", "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Declined WhatsApp call from "+e2eCaller)
}

// testRingTimeout: nobody joins; the bot leaves, WhatsApp is left ringing.
func (e *e2eEnv) testRingTimeout(t *testing.T) {
	c := e.start(t, 5*time.Second)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 5*time.Second, rtc.IntentAudio)
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, Missed, "nobody joined within 5s")
	if d := out.Ended.Sub(out.Rang); d < 5*time.Second || d > 7*time.Second {
		t.Errorf("ended %v after the ring, want the 5 s ring timeout", d)
	}
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Missed WhatsApp call from "+e2eCaller)
}

// testCallerGone: the WhatsApp leg ends while ringing; the bot leaves.
func (e *e2eEnv) testCallerGone(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	c.wa.end("terminated by the caller")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "whatsapp: terminated by the caller")
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Missed WhatsApp call from "+e2eCaller)
}

// testEveryoneLeftRaw: the human joins and leaves with plain call.member events (no
// LiveKit), as a client whose media never connects would.
func (e *e2eEnv) testEveryoneLeftRaw(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	time.Sleep(2 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e2eCalls(t, c.wa.calls(), "answer", "hangup everyone left the Matrix call")
	e.checkLeft(t)
}

// testAlreadyPresent: the human is in the call before the bot joins: answered
// without ringing.
func (e *e2eEnv) testAlreadyPresent(t *testing.T) {
	key := e.rawJoin(t)
	c := e.startBusy(t, 60*time.Second)
	e2eWaitFor(t, "the answer", 15*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	if !out.Rang.IsZero() {
		t.Errorf("rang at %v, want no ring", out.Rang)
	}
	e.checkLeft(t)
}

// testInterrupted: shutdown before the answer leaves WhatsApp ringing and Matrix.
func (e *e2eEnv) testInterrupted(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	c.cancel()
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Interrupted, "interrupted")
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Missed WhatsApp call from "+e2eCaller)
}

// testCallerGoneAfterAnswer: the WhatsApp leg ends during the call; the bot leaves.
func (e *e2eEnv) testCallerGoneAfterAnswer(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	e.rawJoin(t)
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	c.wa.end("terminated by the caller")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "whatsapp: terminated by the caller")
	e2eCalls(t, c.wa.calls(), "answer")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		fmt.Sprintf("WhatsApp call from %s ended after %s", e2eCaller, minSec(out.Ended.Sub(out.Answered))))
}

// testSuperseded: a second instance joins LiveKit as the bot's own device (lk-test
// with the bot's token), so LiveKit disconnects ours as a duplicate identity. Before
// the answer that fails the call and leaves WhatsApp ringing; the bot abandons the
// membership it now shares with the other instance, which leaves it in the end.
func (e *e2eEnv) testSuperseded(t *testing.T) {
	dir := filepath.Join(e.workdir, "superseded")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	session := filepath.Join(dir, "bot-session.json")
	raw, _ := json.Marshal(map[string]string{"homeserver": e.hs, "user_id": string(e.bot.UserID),
		"device_id": string(e.bot.DeviceID), "access_token": e.bot.AccessToken})
	if err := os.WriteFile(session, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	lkt := e.lkTest(t, dir, 5*time.Second, "-session", session)
	var out Outcome
	select {
	case out = <-c.out:
		t.Logf("outcome %s (%s), err %v", out.Result, out.Reason, out.Err)
	case err := <-lkt.done: // it never got as far as LiveKit (e.g. 429 on its call.member)
		t.Fatalf("lk-test as the bot exited before taking over (%v); see %s", err, lkt.log)
	case <-time.After(30 * time.Second):
		t.Fatal("RunInbound did not return")
	}
	if out.Result != Failed || !strings.HasPrefix(out.Reason, "livekit: ") || out.Err == nil {
		t.Errorf("outcome = %q (%q, err %v), want failed with a livekit reason", out.Result, out.Reason, out.Err)
	}
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		fmt.Sprintf("WhatsApp call from %s failed: %s", e2eCaller, out.Reason))
	lkt.wait(t)
	e.checkLeft(t)
}

// e2eAcceptAfter is how long the callee lets WhatsApp ring in the audio scenario:
// long enough for the human to hear a whole ringback burst (1 s every 5 s).
const e2eAcceptAfter = 10 * time.Second

// testOutAnswerAudio: the human joins with lk-test (660 Hz) after the ring, WhatsApp is
// dialled once, the human hears the ringback until the callee accepts, then audio
// flows both ways, and the human's leave ends the call.
func (e *e2eEnv) testOutAnswerAudio(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 60*time.Second, rtc.IntentAudio)

	dir := filepath.Join(e.workdir, "outbound")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	viewer := e.subscribe(t, "E2EVIEWER")
	lkt := e.lkTest(t, dir, 25*time.Second, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	c.waitDial(t)
	e.checkIntent(t, rtc.IntentAudio) // outgoing calls are voice calls (m6-plan D13)
	time.Sleep(e2eAcceptAfter)
	c.wa.accept()
	e.checkVoiceOnly(t, viewer)
	out := c.wait(t, 60*time.Second)
	lkt.wait(t)

	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	c.checkDials(t, 1)
	if out.FirstJoin.IsZero() || out.Dialed.Sub(out.FirstJoin) > 2*time.Second {
		t.Errorf("dialled %v after the first join (first join at %v)", out.Dialed.Sub(out.FirstJoin), out.FirstJoin)
	}
	if d := out.Answered.Sub(out.Dialed); d < e2eAcceptAfter || d > e2eAcceptAfter+time.Second {
		t.Errorf("answered %v after the dial, want the callee's accept after %v", d, e2eAcceptAfter)
	}
	if out.Bound.IsZero() || out.Ready.IsZero() || out.Rang.IsZero() || out.FirstJoin.Before(out.Rang) {
		t.Errorf("bound %v, ready %v, rang %v, first join %v: want all set, the join after the ring",
			out.Bound, out.Ready, out.Rang, out.FirstJoin)
	}
	e2eCalls(t, c.wa.calls(), "hangup everyone left the Matrix call")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call",
		fmt.Sprintf("WhatsApp call to %s ended after %s", e2eCallee, minSec(out.Ended.Sub(out.Answered))))

	// The callee heard the human (recorded from the accept on).
	heard := c.wa.recorded()
	t.Logf("fake WhatsApp leg recorded %.1f s after the accept", media.Duration(len(heard)).Seconds())
	e2eTone(t, "fake WhatsApp leg (what the callee hears)", e2eTrim(heard, 2*time.Second, time.Second),
		e2eHumanHz, e2eCallerHz, e2eRingbackHz)

	// The human heard the ringback, then the callee.
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's track)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("lk-test recorded %.1f s of the bot's track (%s)", media.Duration(len(rec)).Seconds(), filepath.Base(files[0]))
	if at := e2eRingbackThenCallee(t, rec); at > 0 {
		e2eTone(t, "lk-test recording after the accept (what the human hears)",
			e2eTrim(rec[media.Samples(at):], time.Second, time.Second), e2eCallerHz, e2eHumanHz, e2eRingbackHz)
	}
}

// testOutAlreadyPresent: the human is in the call before the bot joins: dialled
// without ringing.
func (e *e2eEnv) testOutAlreadyPresent(t *testing.T) {
	key := e.rawJoin(t)
	c := e.dialBusy(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	c.waitDial(t)
	c.wa.accept()
	time.Sleep(2 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	c.checkDials(t, 1)
	if !out.Rang.IsZero() {
		t.Errorf("rang at %v, want no ring", out.Rang)
	}
	e2eCalls(t, c.wa.calls(), "hangup everyone left the Matrix call")
	e.checkLeft(t)
}

// testOutDecline: a decline of another notification is ignored, one of ours ends the
// call before anything is dialled.
func (e *e2eEnv) testOutDecline(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	ring := e.waitRing(t, c.start)
	e.decline(t, e.botMemberEventID(t)) // any event but our ring
	select {
	case out := <-c.out:
		t.Fatalf("a decline of another notification ended the call: %+v", out)
	case <-time.After(2 * time.Second):
	}
	e.decline(t, ring.ID)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "declined by "+string(e.human.UserID))
	c.checkDials(t, 0)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", "Call to "+e2eCallee+" cancelled")
}

// testOutRingTimeout: nobody joins; the bot leaves without dialling.
func (e *e2eEnv) testOutRingTimeout(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 5 * time.Second}, nil)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 5*time.Second, rtc.IntentAudio)
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, CallerGone, "nobody joined within 5s")
	if d := out.Ended.Sub(out.Rang); d < 5*time.Second || d > 7*time.Second {
		t.Errorf("ended %v after the ring, want the 5 s ring timeout", d)
	}
	c.checkDials(t, 0)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", "Call to "+e2eCallee+" cancelled")
}

// testOutDialError: the Dialer fails for the first joiner.
func (e *e2eEnv) testOutDialError(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, errors.New("e2e: no device could be keyed"))
	e.waitRing(t, c.start)
	e.rawJoin(t)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Failed, "dialling WhatsApp: e2e: no device could be keyed")
	if out.Err == nil || !out.Dialed.IsZero() {
		t.Errorf("Err %v, dialled at %v: want an error and no dial time", out.Err, out.Dialed)
	}
	c.checkDials(t, 1)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call",
		"Call to "+e2eCallee+" failed: dialling WhatsApp: e2e: no device could be keyed")
}

// testOutReject: the callee rejects while WhatsApp rings.
func (e *e2eEnv) testOutReject(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	e.waitRing(t, c.start)
	e.rawJoin(t)
	c.waitDial(t)
	time.Sleep(time.Second)
	c.wa.end("rejected")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Declined, "whatsapp: rejected")
	if out.Err != nil {
		t.Errorf("Err = %v", out.Err)
	}
	c.checkDials(t, 1)
	e2eCalls(t, c.wa.calls()) // nothing: the leg ended by itself
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", e2eCallee+" declined the WhatsApp call")
}

// testOutDialTimeout: the callee never answers; our dial timeout hangs WhatsApp up.
func (e *e2eEnv) testOutDialTimeout(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second, Network: Network{DialTimeout: 5 * time.Second}}, nil)
	e.waitRing(t, c.start)
	e.rawJoin(t)
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, Missed, "no answer on WhatsApp within 5s")
	if d := out.Ended.Sub(out.Dialed); out.Dialed.IsZero() || d < 5*time.Second || d > 6*time.Second {
		t.Errorf("ended %v after the dial (at %v), want the 5 s dial timeout", d, out.Dialed)
	}
	c.checkDials(t, 1)
	e2eCalls(t, c.wa.calls(), "hangup no answer on WhatsApp within 5s")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", e2eCallee+" did not answer on WhatsApp")
}

// testOutLeaveWhileRinging: the human leaves while WhatsApp rings; the call is
// cancelled on WhatsApp.
func (e *e2eEnv) testOutLeaveWhileRinging(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	c.waitDial(t)
	time.Sleep(2 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "everyone left the Matrix call")
	c.checkDials(t, 1)
	e2eCalls(t, c.wa.calls(), "hangup everyone left the Matrix call")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", "Call to "+e2eCallee+" cancelled")
}

// testAnswerVideo (m6-plan §8.2): a WhatsApp video call, with the human in lk-test
// (660 Hz), so audio flows both ways the whole time: video must not stall it (V3).
// After the answer the fake leg's camera writes the Main clip and a viewer watches the
// bot's camera track: its label, the first unit, the frame rate, the RTP clock, the
// bytes, the delay and the mute state before the first frame (checkCamera). Then the
// contact's camera goes off and on (stanzas), the picture stops without one (idle mute)
// and comes back mid-GOP with P frames that stay muted until the key frame is written.
func (e *e2eEnv) testAnswerVideo(t *testing.T) {
	c := e.startVideo(t, 60*time.Second, VideoCall) // a WhatsApp video call: rings and joins as one (D12)
	e.checkRing(t, e.waitRing(t, c.start), 60*time.Second, rtc.IntentVideo)
	e.checkIntent(t, rtc.IntentVideo)
	dir := filepath.Join(e.workdir, "answer-video")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	viewer := e.subscribe(t, "E2EVIEWER")
	lkt := e.lkTest(t, dir, 90*time.Second, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	started := time.Now()
	c.wa.Start(false) // a video call: the picture from the answer on
	e.checkCamera(t, viewer, c.wa.Source, started)

	// Camera off: muted at once, frames dropped while the fake goes on writing.
	off := time.Now()
	c.wa.SetActive(false)
	muted := e2eVideoEvent(t, viewer, "muted", off, time.Second)
	t.Logf("camera off: muted at the viewer %v after the stanza", muted.Sub(off).Round(time.Millisecond))
	time.Sleep(2 * time.Second)
	if n := len(viewer.UnitsSince(muted.Add(200 * time.Millisecond))); n > 0 {
		t.Errorf("%d access units reached the viewer while the camera was off", n)
	}
	// Camera on, 1.3 s into a GOP (the clip's next IDR is 2.7 s away): one request, the
	// fake's IDR in answer to it, unmuted.
	e2eIntoGOP(t, c.wa.Source)
	on := time.Now()
	c.wa.SetActive(true)
	unmuted := e2eVideoEvent(t, viewer, "unmuted", on, 1500*time.Millisecond)
	e2evideo.Wait(t, "frames again after the camera came on", 1500*time.Millisecond, func() bool {
		return len(viewer.UnitsSince(on)) > 0
	})
	if u := viewer.UnitsSince(on)[0]; !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("the first unit after the camera came on has NAL types %v, want SPS, PPS, IDR", media.NALTypes(u.Data))
	} else if w, ok := c.wa.WriteOf(u.Data, u.At); !ok || !w.Answer || len(c.wa.RequestsSince(on)) == 0 {
		t.Errorf("the first unit after the camera came on: answer to a request %v, %d requests since; want the "+
			"fake's answer to the writer's request", w.Answer, len(c.wa.RequestsSince(on)))
	}
	t.Logf("camera on: unmuted at the viewer %v after the stanza, first unit after %v", unmuted.Sub(on).Round(time.Millisecond),
		viewer.UnitsSince(on)[0].At.Sub(on).Round(time.Millisecond))

	// No stanza: the picture stops, the camera mutes after cameraIdle (5 s, checked every 250 ms).
	time.Sleep(2 * time.Second)
	c.wa.Pause()
	ws := c.wa.Writes()
	last := ws[len(ws)-1].At
	idle := e2eVideoEvent(t, viewer, "muted", last, 7*time.Second)
	t.Logf("no frames: muted at the viewer %v after the last one", idle.Sub(last).Round(time.Millisecond))
	if d := idle.Sub(last); d < 5*time.Second || d > 6*time.Second {
		t.Errorf("muted %v after the last frame, want 5-6 s (cameraIdle)", d.Round(time.Millisecond))
	}
	time.Sleep(time.Second)
	// P frames resume (no stanza) and the fake ignores requests for 1 s: the P frames are
	// dropped and ask for an IDR every 500 ms; the camera stays muted and nothing reaches
	// the viewer until the key frame is written, which unmutes (D17).
	resume := time.Now()
	c.wa.ResumeP(time.Second)
	unmuted = e2eVideoEvent(t, viewer, "unmuted", resume, 2500*time.Millisecond)
	e2evideo.Wait(t, "frames after the resume", 2500*time.Millisecond, func() bool { return len(viewer.UnitsSince(resume)) > 0 })
	var p int // P frames before the answer's IDR
	var idr e2evideo.Write
	for _, w := range c.wa.Writes() {
		if w.At.Before(resume) {
			continue
		}
		if w.Key {
			idr = w
			break
		}
		p++
	}
	asked := slices.DeleteFunc(c.wa.RequestsSince(resume), func(r time.Time) bool { return r.After(idr.At) })
	t.Logf("after the resume: %d P frames, %d keyframe requests, the IDR written %v after it, unmuted at the viewer %v "+
		"after the IDR", p, len(asked), idr.At.Sub(resume).Round(time.Millisecond), unmuted.Sub(idr.At).Round(time.Millisecond))
	if idr.At.IsZero() || p < 10 || len(asked) < 2 {
		t.Errorf("after the resume: %d P frames and %d requests before the IDR (%v); want ≥ 10 and ≥ 2 (1 s of P frames)",
			p, len(asked), idr.At)
	}
	for i := 1; i < len(asked); i++ {
		if d := asked[i].Sub(asked[i-1]); d < 450*time.Millisecond {
			t.Errorf("keyframe requests %d and %d %v apart, want ≥ 500 ms (keyframeRetry)", i-1, i, d.Round(time.Millisecond))
		}
	}
	if unmuted.Before(idr.At) {
		t.Errorf("unmuted at the viewer %v before the key frame was written", idr.At.Sub(unmuted).Round(time.Millisecond))
	}
	if u := viewer.UnitsSince(resume)[0]; !media.KeyFrame(u.Data) || u.At.Before(idr.At) {
		t.Errorf("the first unit after the resume has NAL types %v at %v, want the key frame written at %v",
			media.NALTypes(u.Data), u.At, idr.At)
	}
	time.Sleep(2 * time.Second)

	lkt.leave(t)
	out := c.wait(t, 15*time.Second)
	lkt.wait(t)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	// Audio both ways the whole time (every second a clean tone, as testAnswerAudio).
	e2eTone(t, "fake WhatsApp leg (what the caller hears)", e2eTrim(c.wa.recorded(), 3*time.Second, time.Second),
		e2eHumanHz, e2eCallerHz)
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's microphone)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	e2eTone(t, "lk-test recording (what the human hears)", e2eTrim(rec, 2*time.Second, time.Second), e2eCallerHz, e2eHumanHz)
	line := c.callOver()
	t.Logf("call over: %v", line)
	if n, _ := line["lk_video_frames"].(float64); n == 0 || line["lk_camera_subscribed"] != true ||
		line["video_keyframe_requests"] == float64(0) {
		t.Errorf("call over: lk_video_frames %v, lk_camera_subscribed %v, video_keyframe_requests %v",
			line["lk_video_frames"], line["lk_camera_subscribed"], line["video_keyframe_requests"])
	}
}

// testVideoPLI (m6-plan §8.2): a viewer's own PLI 1.3 s into a GOP (what an adaptive-
// stream re-show or an unmute does) reaches the fake leg, its IDR reaches the viewer
// and the recording from it decodes cleanly; then a second viewer joins 1.3 s into a GOP.
func (e *e2eEnv) testVideoPLI(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	viewer := e.subscribe(t, "E2EVIEWER")
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	c.wa.Start(false)
	e2evideo.Wait(t, "the camera at the viewer", 3*time.Second, func() bool { tr, _, _ := viewer.Camera(); return tr != nil })
	time.Sleep(5 * time.Second) // subscribed for more than 5 s: the SFU's own keyframe requests are over

	e2eIntoGOP(t, c.wa.Source)
	pli := time.Now()
	viewer.PLI(t)
	e2evideo.Wait(t, "the PLI at the fake leg", time.Second, func() bool { return len(c.wa.RequestsSince(pli)) > 0 })
	request := c.wa.RequestsSince(pli)[0].Sub(pli)
	if request > 200*time.Millisecond {
		t.Errorf("the fake leg got the keyframe request %v after the PLI, want ≤ 200 ms", request.Round(time.Millisecond))
	}
	var first e2evideo.Unit
	e2evideo.Wait(t, "an IDR with SPS+PPS after the PLI", time.Second, func() bool {
		i := slices.IndexFunc(viewer.UnitsSince(pli), func(u e2evideo.Unit) bool {
			return media.KeyFrame(u.Data) && media.HasParameterSets(u.Data)
		})
		if i >= 0 {
			first = viewer.UnitsSince(pli)[i]
		}
		return i >= 0
	})
	if d := first.At.Sub(pli); d > 500*time.Millisecond {
		t.Errorf("the IDR reached the viewer %v after the PLI, want ≤ 500 ms", d.Round(time.Millisecond))
	}
	time.Sleep(3 * time.Second)
	rec := viewer.UnitsSince(first.At)
	dir := filepath.Join(e.workdir, "video")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	frames, errs := e2evideo.Decode(t, rec, filepath.Join(dir, "pli.h264"))
	t.Logf("PLI: request after %v, IDR at the viewer after %v; %d units from it decode to %d frames (%s)",
		request.Round(time.Millisecond),
		first.At.Sub(pli).Round(time.Millisecond), len(rec), frames, filepath.Join(dir, "pli.h264"))
	if errs != "" || frames != len(rec) {
		t.Errorf("ffmpeg decoded %d frames of %d units; errors: %s", frames, len(rec), errs)
	}

	// A late joiner: the SFU asks for a key frame for it, the fake answers.
	e2eIntoGOP(t, c.wa.Source)
	joined := time.Now()
	late := e.subscribe(t, "E2EVIEWER2")
	e2evideo.Wait(t, "the late joiner's first frame", 3*time.Second, func() bool { return len(late.Units()) > 0 })
	_, _, subscribed := late.Camera()
	u := late.Units()[0]
	t.Logf("late joiner: subscribed %v after the join, first unit %v after the subscription",
		subscribed.Sub(joined).Round(time.Millisecond), u.At.Sub(subscribed).Round(time.Millisecond))
	if d := u.At.Sub(subscribed); d > time.Second || !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("late joiner: first unit %v after the subscription with NAL types %v, want ≤ 1 s, SPS, PPS, IDR",
			d.Round(time.Millisecond), media.NALTypes(u.Data))
	}
	if len(c.wa.RequestsSince(joined)) == 0 {
		t.Error("the fake leg got no keyframe request for the late joiner")
	}
	if w, ok := c.wa.WriteOf(u.Data, u.At); !ok || !w.Answer {
		t.Errorf("late joiner: its first unit is the clip's periodic IDR (written %v after the join), not the answer "+
			"to a request", w.At.Sub(joined).Round(time.Millisecond))
	}

	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
}

// testUpgradeVideo (m6-plan §8.2): a voice call the contact switches to video 3 s after
// the answer: the camera appears then, on the track published at join.
func (e *e2eEnv) testUpgradeVideo(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	viewer := e.subscribe(t, "E2EVIEWER")
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	time.Sleep(3 * time.Second)
	e.checkVoiceOnly(t, viewer)
	switched := time.Now()
	c.wa.Start(true)
	e2evideo.Wait(t, "the camera after the switch", 2*time.Second, func() bool { return len(viewer.Units()) > 0 })
	u := viewer.Units()[0]
	t.Logf("switch to video: first unit at the viewer %v after it", u.At.Sub(switched).Round(time.Millisecond))
	if !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("the first unit has NAL types %v, want SPS, PPS, IDR", media.NALTypes(u.Data))
	}
	e.checkIntent(t, rtc.IntentAudio) // D12: the switch keeps the voice call's intent
	time.Sleep(3 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	if line := c.callOver(); line["video_upgrades"] != float64(1) {
		t.Errorf("call over: video_upgrades %v, want 1", line["video_upgrades"])
	}
	// Nothing was published at the switch: the camera track is the one from the join.
	var pubs []time.Time
	for _, l := range e.matrixLogs.lines("camera track published") {
		if at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(l["time"])); err == nil && !at.Before(c.start) {
			pubs = append(pubs, at)
		}
	}
	if len(pubs) != 1 || !pubs[0].Before(switched) {
		t.Errorf("camera track published at %v in this call, want once, before the switch at %v", pubs, switched)
	}
}

// testOutAnswerVideo (m6-plan §8.2): an outgoing call; the callee's camera comes on
// with the accept (Connect wires video only then) and appears in LiveKit.
func (e *e2eEnv) testOutAnswerVideo(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	viewer := e.subscribe(t, "E2EVIEWER")
	c.waitDial(t)
	time.Sleep(2 * time.Second)
	accepted := time.Now()
	c.wa.accept()
	c.wa.Start(true) // D13: a voice call, the callee switches the camera on at once
	e2evideo.Wait(t, "the camera after the accept", 2*time.Second, func() bool { return len(viewer.Units()) > 0 })
	u := viewer.Units()[0]
	t.Logf("outbound: first unit at the viewer %v after the accept", u.At.Sub(accepted).Round(time.Millisecond))
	if !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("the first unit has NAL types %v, want SPS, PPS, IDR", media.NALTypes(u.Data))
	}
	e.checkIntent(t, rtc.IntentAudio) // D12, D13: video from the callee keeps the voice call's intent
	time.Sleep(3 * time.Second)
	e.checkPassThrough(t, viewer, c.wa.Source)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	c.checkDials(t, 1)
	e.checkLeft(t)
}

// testNoVideo (m6-plan D21 "voice"): a call with VideoNone publishes no camera although
// the far side sends frames; the viewer sees the bot's microphone only, the call rings and
// joins as a voice call, and no keyframe request reaches the WhatsApp side.
func (e *e2eEnv) testNoVideo(t *testing.T) {
	c := e.startVideo(t, 60*time.Second, VideoNone)
	e.checkRing(t, e.waitRing(t, c.start), 60*time.Second, rtc.IntentAudio)
	e.checkIntent(t, rtc.IntentAudio)
	key := e.rawJoin(t)
	viewer := e.subscribe(t, "E2EVIEWER")
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	if n := c.wa.VideoRefusals(); n != 1 {
		t.Errorf("the leg's video was refused %d times before the answer, want 1 (m6-plan B7)", n)
	}
	started := time.Now()
	c.wa.Start(false) // a WhatsApp video call, bridged as a voice call
	e.checkVoiceOnly(t, viewer)
	time.Sleep(2 * time.Second)
	if n := len(viewer.Units()); n > 0 {
		t.Errorf("%d access units reached the viewer", n)
	}
	if r := c.wa.RequestsSince(started); len(r) > 0 {
		t.Errorf("%d keyframe requests reached the WhatsApp side", len(r))
	}
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	if line := c.callOver(); line["lk_camera_published"] != false || !(line["video_frames"].(float64) > 0) {
		t.Errorf("call over: lk_camera_published %v, video_frames %v; want false and > 0",
			line["lk_camera_published"], line["video_frames"])
	}
	if e.matrixLogs.line("no camera track: this call bridges no video") == nil {
		t.Error("no \"no camera track\" line")
	}
}

// testRotateVideo (m6-plan §14.8, M6b): the fake phone reports its frames turned
// (orientation 1). The viewer gets them upright, re-encoded by the rotate stage as
// Constrained Baseline 212x320 at the clip's pace (RTP deltas 6000), still labelled
// 42e01f; a viewer's PLI 1.3 s into a GOP reaches the fake leg and comes back as its
// IDR, turned into ours (-force_key_frames source); back at orientation 0 the stage asks
// for a key frame and passes the clip's bytes through again from the fake's answer
// (320x212). The whole recording, across both size changes, decodes cleanly; lk-test's
// tones are checked both ways meanwhile (V3).
func (e *e2eEnv) testRotateVideo(t *testing.T) {
	c := e.startVideo(t, 60*time.Second, VideoCall)
	e.waitRing(t, c.start)
	dir := filepath.Join(e.workdir, "rotate-video")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	viewer := e.subscribe(t, "E2EVIEWER")
	lkt := e.lkTest(t, dir, 60*time.Second, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	c.wa.SetOrientation(1)
	started := time.Now()
	c.wa.Start(false)
	e2evideo.Wait(t, "the camera at the viewer", 3*time.Second, func() bool { return len(viewer.Units()) > 0 })
	tr, _, subscribed := viewer.Camera()
	if codec := tr.Codec(); !strings.Contains(codec.SDPFmtpLine, "profile-level-id=42e01f") {
		t.Errorf("camera codec %s %q, want 42e01f", codec.MimeType, codec.SDPFmtpLine)
	}
	u0 := viewer.Units()[0]
	t.Logf("rotated: first unit %v after the first write, %v after the subscription",
		u0.At.Sub(started).Round(time.Millisecond), u0.At.Sub(subscribed).Round(time.Millisecond))
	if w, h, ok := media.VideoSize(u0.Data); !media.KeyFrame(u0.Data) || !ok || w != 212 || h != 320 {
		t.Errorf("the first unit: NAL types %v, size %dx%d; want SPS, PPS, IDR at 212x320", media.NALTypes(u0.Data), w, h)
	}
	time.Sleep(5 * time.Second)

	// A viewer's PLI, 1.3 s into the fake's GOP: the answer comes back through the encoder.
	e2eIntoGOP(t, c.wa.Source)
	pli := time.Now()
	viewer.PLI(t)
	e2evideo.Wait(t, "the PLI at the fake leg", time.Second, func() bool { return len(c.wa.RequestsSince(pli)) > 0 })
	var pliKey e2evideo.Unit
	e2evideo.Wait(t, "an IDR after the PLI", time.Second, func() bool {
		i := slices.IndexFunc(viewer.UnitsSince(pli), func(u e2evideo.Unit) bool { return media.KeyFrame(u.Data) })
		if i >= 0 {
			pliKey = viewer.UnitsSince(pli)[i]
		}
		return i >= 0
	})
	if d := pliKey.At.Sub(pli); d > 500*time.Millisecond || !media.HasParameterSets(pliKey.Data) {
		t.Errorf("the IDR after the PLI: %v after it, NAL types %v; want ≤ 500 ms with SPS+PPS",
			d.Round(time.Millisecond), media.NALTypes(pliKey.Data))
	}
	time.Sleep(2 * time.Second)

	// Upright again: the stage asks for a key frame and passes the fake's answer on.
	upright := time.Now()
	c.wa.SetOrientation(0)
	var back e2evideo.Unit
	e2evideo.Wait(t, "the clip's bytes at the viewer again", 1500*time.Millisecond, func() bool {
		i := slices.IndexFunc(viewer.UnitsSince(upright), func(u e2evideo.Unit) bool {
			_, ok := c.wa.WriteOf(u.Data, u.At)
			return ok
		})
		if i >= 0 {
			back = viewer.UnitsSince(upright)[i]
		}
		return i >= 0
	})
	wBack, _ := c.wa.WriteOf(back.Data, back.At)
	t.Logf("upright: passed through again %v after the change", back.At.Sub(upright).Round(time.Millisecond))
	if w, h, ok := media.VideoSize(back.Data); !wBack.Answer || !media.HasParameterSets(back.Data) || !ok || w != 320 ||
		h != 212 {
		t.Errorf("the first unit passed through: answer %v, NAL types %v, %dx%d; want the fake's answering IDR with "+
			"SPS+PPS at 320x212", wBack.Answer, media.NALTypes(back.Data), w, h)
	}
	time.Sleep(3 * time.Second)
	// The recording ends here: when the bot's track goes, the SFU sends the viewer blank
	// frames of its own.
	units := viewer.Units()

	lkt.leave(t)
	out := c.wait(t, 15*time.Second)
	lkt.wait(t)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	e2eTone(t, "fake WhatsApp leg (what the caller hears)", e2eTrim(c.wa.recorded(), 3*time.Second, time.Second),
		e2eHumanHz, e2eCallerHz)
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's microphone)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	e2eTone(t, "lk-test recording (what the human hears)", e2eTrim(rec, 2*time.Second, time.Second), e2eCallerHz, e2eHumanHz)

	// The recording: rotated units up to back, the clip's bytes from it on.
	split := slices.IndexFunc(units, func(u e2evideo.Unit) bool { return u.At.Equal(back.At) && u.RTP == back.RTP })
	rotated, passed := units[:split], units[split:]
	for i := 1; i < len(units); i++ {
		if d := units[i].RTP - units[i-1].RTP; d != e2evideo.RTPStep {
			t.Errorf("RTP delta %d between units %d and %d (switch back at %d), want %d", d, i-1, i, split, e2evideo.RTPStep)
			break
		}
	}
	if n := len(rotated); n < 13*int(upright.Sub(u0.At).Seconds()) {
		t.Errorf("%d rotated units over %v, want ≥ 13 fps", n, upright.Sub(u0.At).Round(time.Millisecond))
	}
	// The viewer's RTP time is the fake's plus one offset (the camera follows the sender's
	// deltas, D16, and the SFU adds its own): the pass-through units give it, and it times
	// each rotated unit by its write.
	offset := back.RTP - wBack.RTP
	writes := map[uint32]e2evideo.Write{}
	for _, w := range c.wa.Writes() {
		writes[w.RTP] = w
	}
	var rotDelays, passDelays []time.Duration
	for _, u := range rotated {
		if _, ok := c.wa.WriteOf(u.Data, u.At); ok {
			t.Errorf("a unit before the switch back is the clip's own (not re-encoded): NAL types %v", media.NALTypes(u.Data))
			break
		}
		if w, ok := writes[u.RTP-offset]; ok {
			rotDelays = append(rotDelays, u.At.Sub(w.At))
		}
	}
	for _, u := range passed {
		w, ok := c.wa.WriteOf(u.Data, u.At)
		if !ok {
			t.Errorf("a unit after the switch back is none the fake leg wrote: NAL types %v", media.NALTypes(u.Data))
			break
		}
		passDelays = append(passDelays, u.At.Sub(w.At))
	}
	if w, ok := writes[pliKey.RTP-offset]; !ok || !w.Answer {
		t.Errorf("the IDR after the PLI is not the fake's answer (write %+v, found %v)", w, ok)
	}
	median := func(d []time.Duration) time.Duration {
		if len(d) == 0 {
			return -1
		}
		d = slices.Clone(d)
		slices.Sort(d)
		return d[len(d)/2]
	}
	rotMed, passMed := median(rotDelays), median(passDelays)
	t.Logf("recording: %d rotated units (%d timed), %d passed through; write → viewer median %v rotated, %v passed "+
		"through", len(rotated), len(rotDelays), len(passed), rotMed.Round(time.Millisecond), passMed.Round(time.Millisecond))
	if len(rotDelays) < len(rotated)*9/10 || rotMed > 300*time.Millisecond || rotMed-passMed > 20*time.Millisecond {
		t.Errorf("write → viewer: rotated median %v over %d of %d units, passed through %v; want ≤ 300 ms and at most "+
			"20 ms more than passed through", rotMed, len(rotDelays), len(rotated), passMed)
	}
	if p, w, h := e2evideo.Probe(t, rotated, filepath.Join(dir, "rotated.h264")); p != "Constrained Baseline" || w != 212 || h != 320 {
		t.Errorf("rotated: %s %dx%d, want Constrained Baseline 212x320", p, w, h)
	}
	if p, w, h := e2evideo.Probe(t, passed, filepath.Join(dir, "passed.h264")); p != "Main" || w != 320 || h != 212 {
		t.Errorf("passed through: %s %dx%d, want Main 320x212", p, w, h)
	}
	frames, errs := e2evideo.Decode(t, units, filepath.Join(dir, "all.h264"))
	t.Logf("the whole recording: %d units decode to %d frames (%s)", len(units), frames, filepath.Join(dir, "all.h264"))
	if errs != "" || frames != len(units) {
		t.Errorf("ffmpeg decoded %d frames of %d units; errors: %s", frames, len(units), errs)
	}

	line := c.callOver()
	t.Logf("call over: %v", line)
	if line["rotate_starts"] != 1.0 || !(line["rotate_frames"].(float64) > 0) || line["rotate_failed"] != nil {
		t.Errorf("call over: rotate_starts %v, rotate_frames %v, rotate_failed %v; want 1, > 0, none",
			line["rotate_starts"], line["rotate_frames"], line["rotate_failed"])
	}
	since := func(msg string) (n int, last map[string]any) {
		for _, l := range e.matrixLogs.lines(msg) {
			if at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(l["time"])); err == nil && !at.Before(c.start) {
				n, last = n+1, l
			}
		}
		return n, last
	}
	if n, l := since("rotating video"); n != 1 || l["filter"] != "transpose=clock" || l["orientation"] != 1.0 {
		t.Errorf("%d \"rotating video\" lines, the last %v", n, l)
	}
	if n, _ := since("video passed through again"); n != 1 {
		t.Errorf("%d \"video passed through again\" lines", n)
	}
}

// subscribe joins LiveKit as an in-process viewer of the human's (lk-jwt's identity
// is user:device, so device tells two viewers apart; LiveKit refuses a duplicate
// identity). It sends no call.member: the bridge does not count it as in the call.
func (e *e2eEnv) subscribe(t *testing.T, device id.DeviceID) *e2evideo.Subscriber {
	t.Helper()
	url, token := e.sfuAs(t, device)
	return e2evideo.Join(t, url, token, e.log.With().Str("leg", string(device)).Logger())
}

// botIdentity is the bot's LiveKit identity (lk-jwt: user:device).
func (e *e2eEnv) botIdentity() string { return string(e.bot.UserID) + ":" + string(e.bot.DeviceID) }

// checkVoiceOnly checks that the viewer sees the bot's microphone and nothing else:
// the camera is published at join, muted and frameless, so the SFU shows it to no one
// (m6-plan D15).
func (e *e2eEnv) checkVoiceOnly(t *testing.T, viewer *e2evideo.Subscriber) {
	t.Helper()
	e2evideo.Wait(t, "the bot's microphone at the viewer", 10*time.Second, func() bool {
		return len(viewer.Tracks(e.botIdentity())) > 0
	})
	time.Sleep(time.Second)
	if got := viewer.Tracks(e.botIdentity()); !slices.Equal(got, []string{"audio/MICROPHONE"}) {
		t.Errorf("the viewer sees the bot's tracks %q, want only its microphone", got)
	}
	if ev := viewer.VideoEvents(); len(ev) > 0 {
		t.Errorf("the viewer saw a video track: %v", ev)
	}
}

// checkCamera checks the bot's camera at the viewer, the fake leg writing since started
// (m6-plan §8.2 testAnswerVideo): the bot's CAMERA track labelled H.264 42e01f
// packetization-mode 1; the first unit a key frame with SPS+PPS ≤ 1.5 s after the
// subscription; ≥ 13 fps over 10 s with RTP deltas of exactly 6000; the bytes passed
// through, ≤ 300 ms after the write (median); and no unmuted interval longer than 300 ms
// before the first frame.
func (e *e2eEnv) checkCamera(t *testing.T, viewer *e2evideo.Subscriber, src *e2evideo.Source, started time.Time) {
	t.Helper()
	e2evideo.Wait(t, "the camera at the viewer", 3*time.Second, func() bool { return len(viewer.Units()) > 0 })
	tr, identity, subscribed := viewer.Camera()
	t.Logf("camera: subscribed %v after the first write", subscribed.Sub(started).Round(time.Millisecond))
	if identity != e.botIdentity() {
		t.Errorf("the camera is %s's, want the bot's (%s)", identity, e.botIdentity())
	}
	if codec := tr.Codec(); !strings.EqualFold(codec.MimeType, "video/H264") ||
		!strings.Contains(codec.SDPFmtpLine, "packetization-mode=1") || !strings.Contains(codec.SDPFmtpLine, "profile-level-id=42e01f") {
		t.Errorf("camera codec %s %q, want H.264 packetization-mode=1 profile-level-id=42e01f", codec.MimeType, codec.SDPFmtpLine)
	}
	ev := viewer.VideoEvents()
	if i := slices.IndexFunc(ev, func(e e2evideo.Event) bool { return e.What == "subscribed" }); i < 0 || ev[i].Source.String() != "CAMERA" {
		t.Errorf("video events %v: want a CAMERA track subscribed", ev)
	}
	time.Sleep(11 * time.Second)

	units := viewer.Units()
	u0 := units[0]
	if d := u0.At.Sub(subscribed); d > 1500*time.Millisecond || !media.KeyFrame(u0.Data) || !media.HasParameterSets(u0.Data) {
		t.Errorf("first unit %v after the subscription, NAL types %v; want ≤ 1.5 s, SPS, PPS, IDR",
			d.Round(time.Millisecond), media.NALTypes(u0.Data))
	}
	var window []e2evideo.Unit
	for _, u := range units {
		if u.At.Sub(u0.At) < 10*time.Second {
			window = append(window, u)
		}
	}
	if len(window) < 130 {
		t.Errorf("%d access units in the first 10 s, want ≥ 130 (13 fps)", len(window))
	}
	for i := 1; i < len(window); i++ {
		if d := window[i].RTP - window[i-1].RTP; d != e2evideo.RTPStep {
			t.Errorf("RTP delta %d between units %d and %d, want %d", d, i-1, i, e2evideo.RTPStep)
			break
		}
	}
	e.checkPassThrough(t, viewer, src)

	// The mute state before the first frame: the camera may appear unmuted (our unmute
	// can reach the SFU before it publishes the track) but not long before a frame.
	var unmuted time.Time
	for _, x := range ev {
		if x.At.After(u0.At) {
			break
		}
		switch {
		case (x.What == "published" && !x.Muted) || x.What == "unmuted":
			if unmuted.IsZero() {
				unmuted = x.At
			}
		case x.What == "muted":
			unmuted = time.Time{}
		}
	}
	if !unmuted.IsZero() && u0.At.Sub(unmuted) > 300*time.Millisecond {
		t.Errorf("the camera was unmuted %v before its first frame, want ≤ 300 ms", u0.At.Sub(unmuted).Round(time.Millisecond))
	}
	t.Logf("camera: %d units in the first 10 s, first %v after the subscription, unmuted %v before it; events %v",
		len(window), u0.At.Sub(subscribed).Round(time.Millisecond), e2eSince(unmuted, u0.At), ev)
}

// checkPassThrough checks that every unit the viewer got is one the fake leg wrote,
// byte for byte (no transcoding, M6a), and that the median delay from the write is
// ≤ 300 ms.
func (e *e2eEnv) checkPassThrough(t *testing.T, viewer *e2evideo.Subscriber, src *e2evideo.Source) {
	t.Helper()
	var delays []time.Duration
	for i, u := range viewer.Units() {
		w, ok := src.WriteOf(u.Data, u.At)
		if !ok {
			t.Errorf("access unit %d (%d bytes, NAL types %v) is none the fake leg wrote", i, len(u.Data), media.NALTypes(u.Data))
			return
		}
		delays = append(delays, u.At.Sub(w.At))
	}
	slices.Sort(delays)
	med := delays[len(delays)/2]
	t.Logf("pass-through: %d units equal to the fake leg's; write → viewer median %v, max %v",
		len(delays), med.Round(time.Millisecond), delays[len(delays)-1].Round(time.Millisecond))
	if med > 300*time.Millisecond {
		t.Errorf("write → viewer median %v, want ≤ 300 ms", med.Round(time.Millisecond))
	}
}

// e2eVideoEvent waits up to timeout for the viewer's first video event what after
// since and returns its time.
func e2eVideoEvent(t *testing.T, viewer *e2evideo.Subscriber, what string, since time.Time, timeout time.Duration) time.Time {
	t.Helper()
	var at time.Time
	e2evideo.Wait(t, "the camera "+what+" at the viewer", timeout, func() bool {
		for _, x := range viewer.VideoEvents() {
			if x.What == what && !x.At.Before(since) {
				at = x.At
				return true
			}
		}
		return false
	})
	return at
}

// e2eIntoGOP waits until 1.3 s after the fake leg's last IDR: the clip's next one is
// 2.7 s away, so a key frame sooner answers a request.
func e2eIntoGOP(t *testing.T, src *e2evideo.Source) {
	t.Helper()
	e2evideo.Wait(t, "1.3 s into a GOP", 10*time.Second, func() bool {
		d := time.Since(src.LastKey())
		return d >= 1300*time.Millisecond && d < 1400*time.Millisecond
	})
}

// e2eSince is to - from for the log, "never" for a zero from.
func e2eSince(from, to time.Time) string {
	if from.IsZero() {
		return "never"
	}
	return to.Sub(from).Round(time.Millisecond).String()
}

// e2eRingbackThenCallee checks the human's recording of the bot's track around the
// accept: before it the ringback's 425 Hz bursts and none of the callee's 440 Hz, after
// it the callee. It returns where in rec the callee's audio starts (0: not found).
func e2eRingbackThenCallee(t *testing.T, rec []float32) time.Duration {
	t.Helper()
	const block = 200 * time.Millisecond // whole periods of both tones
	n := media.Samples(block)
	var ring, callee []bool
	for i := 0; i+n <= len(rec); i += n {
		w := rec[i : i+n]
		r, c := e2eGoertzel(w, e2eRingbackHz), e2eGoertzel(w, e2eCallerHz)
		ring = append(ring, r >= 0.1 && c <= r/5)
		callee = append(callee, c >= 0.1 && r <= c/5)
	}
	// The accept: the first whole second of the callee.
	at := -1
	for i := 0; i+5 <= len(callee); i++ {
		if !slices.Contains(callee[i:i+5], false) {
			at = i
			break
		}
	}
	if at < 0 {
		t.Errorf("no second of the callee's %d Hz in the human's recording", e2eCallerHz)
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
	t.Logf("the human heard %v of ringback, then the callee from %v into the recording",
		time.Duration(rang)*block, time.Duration(at)*block)
	if rang*int(block/time.Millisecond) < 600 || early > 0 {
		t.Errorf("before the accept: %v of %d Hz ringback (want ≥ 0.6 s), %d blocks of the callee's %d Hz (want 0)",
			time.Duration(rang)*block, e2eRingbackHz, early, e2eCallerHz)
	}
	return time.Duration(at) * block
}

// e2eRun is one RunInbound or RunOutbound in the background.
type e2eRun struct {
	wa     *e2eWA // inbound: the caller; outbound: the callee, handed out by the Dialer; nil: another far leg
	dials  atomic.Int32
	start  time.Time
	cancel context.CancelFunc
	out    chan Outcome
	log    zerolog.Logger // the call's log (CallOptions.Log): the console and logs
	logs   *logBuf
	video  VideoMode // CallOptions.Video

	farCamera *e2evideo.Source // the far side's camera; nil: wa's, if any

	mu      sync.Mutex
	call    *matrixCall // JoinCall's (e2eRoom)
	stats   []e2eStats  // OnStats's, oldest first
	dialled []bool      // the Dialer's video argument, per dial
}

// e2eStats is one OnStats call.
type e2eStats struct {
	at time.Time
	s  Stats
}

// e2eRoom is the standalone room as RunInbound and RunOutbound see it; it hands the test
// the Matrix call it joined, unwrapped (its optional interfaces are the call's own).
type e2eRoom struct {
	*Matrix
	c *e2eRun
}

func (r e2eRoom) JoinCall(ctx context.Context, video VideoMode) (MatrixCall, error) {
	call, err := r.Matrix.JoinCall(ctx, video)
	if err == nil {
		r.c.mu.Lock()
		r.c.call = call.(*matrixCall)
		r.c.mu.Unlock()
	}
	return call, err
}

// matrixCall is the call's Matrix leg (nil before the join).
func (c *e2eRun) matrixCall() *matrixCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.call
}

// statsSince sums the camera's and the VP8 stage's counters of the intervals that ended
// at or after from, and before to (zero: no end); switches are the forwarded camera's.
func (c *e2eRun) statsSince(from, to time.Time) (cam lk.CameraStats, vp8 transcode.Stats, switches int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, st := range c.stats {
		if st.at.Before(from) || !to.IsZero() && !st.at.Before(to) {
			continue
		}
		cam.Add(st.s.Matrix.LK.RemoteCameras)
		vp8.Add(st.s.Matrix.Transcode)
		switches += st.s.Matrix.CameraSwitches
	}
	return cam, vp8, switches
}

// reconnectsSince sums the LiveKit room's reconnects (a resume or a restart) of the
// intervals that ended at or after from.
func (c *e2eRun) reconnectsSince(from time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, st := range c.stats {
		if !st.at.Before(from) {
			n += st.s.Matrix.LK.Reconnects
		}
	}
	return n
}

// sizes are the camera's newest key frame size of each interval that ended at or after
// from and has one, oldest first.
func (c *e2eRun) sizes(from time.Time) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, st := range c.stats {
		if r := st.s.Matrix.LK.RemoteCameras; !st.at.Before(from) && r.W > 0 {
			out = append(out, fmt.Sprintf("%dx%d", r.W, r.H))
		}
	}
	return out
}

// start waits until nobody is in the call, then runs an incoming voice call.
func (e *e2eEnv) start(t *testing.T, ringTimeout time.Duration) *e2eRun {
	t.Helper()
	return e.startVideo(t, ringTimeout, VideoBridged)
}

// startVideo is start with the call's VideoMode (m6-plan D12, D21).
func (e *e2eEnv) startVideo(t *testing.T, ringTimeout time.Duration, video VideoMode) *e2eRun {
	t.Helper()
	e.waitEmpty(t)
	return e.launchInbound(t, ringTimeout, video)
}

// startBusy runs an incoming call without waiting for an empty one.
func (e *e2eEnv) startBusy(t *testing.T, ringTimeout time.Duration) *e2eRun {
	t.Helper()
	return e.launchInbound(t, ringTimeout, VideoBridged)
}

func (e *e2eEnv) launchInbound(t *testing.T, ringTimeout time.Duration, video VideoMode) *e2eRun {
	t.Helper()
	return e.launch(t, newE2EWA(e.clip), func(ctx context.Context, c *e2eRun, events <-chan *event.Event) Outcome {
		c.video = video
		o := e.options(c, e2eCaller, ringTimeout)
		o.Video = video
		return RunInbound(ctx, c.wa, e2eRoom{e.matrix, c}, events, o)
	})
}

// dial waits until nobody is in the call, then runs an outgoing call (o's Peer, Log
// and OnStats are set here).
func (e *e2eEnv) dial(t *testing.T, o CallOptions, dialErr error) *e2eRun {
	t.Helper()
	e.waitEmpty(t)
	return e.dialBusy(t, o, dialErr)
}

// dialBusy runs an outgoing call without waiting for an empty one. Its Dialer counts
// the dials and fails with dialErr, or hands out the fake leg, which never accepts by
// itself.
func (e *e2eEnv) dialBusy(t *testing.T, o CallOptions, dialErr error) *e2eRun {
	t.Helper()
	return e.launch(t, newE2EWA(e.clip), func(ctx context.Context, c *e2eRun, events <-chan *event.Event) Outcome {
		full := e.options(c, e2eCallee, o.RingTimeout)
		full.Network, full.Video, c.video = o.Network, o.Video, o.Video
		return RunOutbound(ctx, func(_ context.Context, video bool) (OutboundLeg, error) {
			c.dials.Add(1)
			c.mu.Lock()
			c.dialled = append(c.dialled, video)
			c.mu.Unlock()
			if dialErr != nil {
				return nil, dialErr
			}
			return c.wa, nil
		}, e2eRoom{e.matrix, c}, events, full)
	})
}

func (e *e2eEnv) options(c *e2eRun, peer string, ringTimeout time.Duration) CallOptions {
	return CallOptions{Peer: peer, RingTimeout: ringTimeout, Log: c.log, OnStats: func(now time.Time, s Stats) {
		for tr, rs := range s.Matrix.Rings {
			e.log.Debug().Str("identity", tr.Identity).Int("in", rs.In).Int("underruns", rs.Underruns).Msg("mixer input")
		}
		c.mu.Lock()
		c.stats = append(c.stats, e2eStats{now, s})
		c.mu.Unlock()
	}}
}

func (e *e2eEnv) waitEmpty(t *testing.T) {
	t.Helper()
	e2eWaitFor(t, "an empty call", 30*time.Second, func() bool { return len(e.present(t)) == 0 })
}

// launch runs a call in the background, with wa as its far leg (start, dial), or with
// nil for a far leg that run makes itself (signal_e2e_test.go). A failed test still
// waits for the call to return, so calls never overlap.
func (e *e2eEnv) launch(t *testing.T, wa *e2eWA, run func(context.Context, *e2eRun, <-chan *event.Event) Outcome) *e2eRun {
	t.Helper()
	time.Sleep(time.Until(e.lastEnd.Add(e2ePause)))
	ctx, cancel := context.WithCancel(t.Context())
	c := &e2eRun{wa: wa, start: time.Now(), cancel: cancel, out: make(chan Outcome, 1), logs: &logBuf{}}
	c.log = e.log.Output(zerolog.MultiLevelWriter(e.console, c.logs))
	returned := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-returned
		if wa != nil {
			wa.close()
		}
	})
	events := make(chan *event.Event, 64)
	e.router.setActive(events) // before the call, as cmd does
	go func() {
		defer close(returned)
		defer func() { e.router.setActive(nil); e.lastEnd = time.Now() }()
		c.out <- run(ctx, c, events)
	}()
	return c
}

// wait waits for the call's outcome and checks its call over line (checkCallOver).
func (c *e2eRun) wait(t *testing.T, timeout time.Duration) Outcome {
	t.Helper()
	select {
	case out := <-c.out:
		t.Logf("outcome %s (%s), err %v", out.Result, out.Reason, out.Err)
		c.checkCallOver(t, out)
		return out
	case <-time.After(timeout):
		t.Fatal("the call did not return")
		return Outcome{}
	}
}

// checkCallOver checks the video part of the call over line (m6-plan §7, §8.2): the
// video fields only when the fake WhatsApp leg's camera wrote frames (another far leg
// writes none), and the camera track published and bound on every call that talked
// (voice calls too, D15) unless it is VideoNone.
func (c *e2eRun) checkCallOver(t *testing.T, out Outcome) {
	t.Helper()
	line := c.logs.line("call over")
	if line == nil {
		t.Error("no call over line")
		return
	}
	_, fields := line["video_frames"]
	frames := 0
	if c.wa != nil {
		frames = len(c.wa.Writes())
	} else if c.farCamera != nil {
		frames = len(c.farCamera.Writes())
	}
	if fields != (frames > 0) {
		t.Errorf("call over has the video fields: %v, with %d frames from the fake leg", fields, frames)
	}
	camera := c.video != VideoNone // VideoNone publishes no camera (m6-plan D21)
	if !out.Answered.IsZero() && out.Ended.Sub(out.Answered) >= 2*time.Second &&
		(line["lk_camera_published"] != camera || line["lk_camera_bound"] != camera) {
		t.Errorf("call over: lk_camera_published %v, lk_camera_bound %v; want both %v",
			line["lk_camera_published"], line["lk_camera_bound"], camera)
	}
}

// callOver is the call's call over line (nil before it ended).
func (c *e2eRun) callOver() map[string]any { return c.logs.line("call over") }

// waitDial waits for the Dialer's first call.
func (c *e2eRun) waitDial(t *testing.T) {
	t.Helper()
	e2eWaitFor(t, "the dial", 10*time.Second, func() bool { return c.dials.Load() > 0 })
}

func (c *e2eRun) checkDials(t *testing.T, want int32) {
	t.Helper()
	if n := c.dials.Load(); n != want {
		t.Errorf("dialled %d times, want %d", n, want)
	}
}

// present is the call's active memberships other than the bot's.
func (e *e2eEnv) present(t *testing.T) map[string]id.UserID {
	t.Helper()
	members, err := rtc.CallMembers(t.Context(), e.bot, e.room, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]id.UserID{}
	for k, cm := range members {
		if cm.Active && cm.Sender != e.bot.UserID {
			m[k] = cm.Sender
		}
	}
	return m
}

// e2eRing is a ring notification as the human's /notifications lists it.
type e2eRing struct {
	ID      id.EventID
	Content map[string]any
	Actions []any
}

// waitRing waits for the human's /notifications to list a new ring sent after since.
func (e *e2eEnv) waitRing(t *testing.T, since time.Time) e2eRing {
	t.Helper()
	var resp struct {
		Notifications []struct {
			Actions []any `json:"actions"`
			Event   struct {
				ID      id.EventID     `json:"event_id"`
				Type    string         `json:"type"`
				TS      int64          `json:"origin_server_ts"`
				Content map[string]any `json:"content"`
			} `json:"event"`
		} `json:"notifications"`
	}
	u := e.human.BuildURLWithQuery(mautrix.ClientURLPath{"v3", "notifications"}, map[string]string{"limit": "20"})
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		resp.Notifications = nil
		if _, err := e.human.MakeRequest(t.Context(), http.MethodGet, u, nil, &resp); err != nil {
			t.Fatalf("GET /notifications: %v", err)
		}
		for _, n := range resp.Notifications {
			if n.Event.Type == rtc.NotificationType && n.Event.TS >= since.UnixMilli() && !e.rings[n.Event.ID] {
				e.rings[n.Event.ID] = true
				return e2eRing{ID: n.Event.ID, Content: n.Event.Content, Actions: n.Actions}
			}
		}
	}
	t.Fatal("the human's /notifications never listed the ring")
	return e2eRing{}
}

// checkRing compares the ring with m3-plan §2.4 exactly (with the call's intent, m6-plan
// D12), and its push actions with Synapse's msc4075 rule: notify with sound "ring".
func (e *e2eEnv) checkRing(t *testing.T, r e2eRing, lifetime time.Duration, intent rtc.Intent) {
	t.Helper()
	member := e.botMemberEventID(t)
	ts, _ := r.Content["sender_ts"].(float64)
	if d := time.Since(time.UnixMilli(int64(ts))); ts != math.Trunc(ts) || d < 0 || d > 30*time.Second {
		t.Errorf("sender_ts = %v (%v ago), want integer ms, now", r.Content["sender_ts"], d)
	}
	want := map[string]any{
		"m.mentions":        map[string]any{"user_ids": []any{string(e.human.UserID)}, "room": false},
		"notification_type": "ring",
		"m.relates_to":      map[string]any{"rel_type": "m.reference", "event_id": string(member)},
		"sender_ts":         ts,
		"lifetime":          float64(lifetime.Milliseconds()),
		"m.call.intent":     string(intent),
	}
	if !reflect.DeepEqual(r.Content, want) {
		got, _ := json.Marshal(r.Content)
		exp, _ := json.Marshal(want)
		t.Errorf("ring content\n got %s\nwant %s", got, exp)
	}
	wantActions := []any{"notify", map[string]any{"set_tweak": "sound", "value": "ring"}}
	if !reflect.DeepEqual(r.Actions, wantActions) {
		got, _ := json.Marshal(r.Actions)
		t.Errorf("push actions = %s, want notify + sound ring", got)
	}
}

// botMemberEventID is the event ID of the bot's current call.member state event.
func (e *e2eEnv) botMemberEventID(t *testing.T) id.EventID {
	t.Helper()
	var state []*event.Event
	if _, err := e.bot.MakeRequest(t.Context(), http.MethodGet, e.bot.BuildClientURL("v3", "rooms", e.room, "state"), nil, &state); err != nil {
		t.Fatal(err)
	}
	key := strings.TrimPrefix(rtc.StateKey(e.bot.UserID, e.bot.DeviceID, e.roomVersion), "_")
	for _, evt := range state {
		if evt.Type.Type == rtc.CallMemberType && strings.TrimPrefix(evt.GetStateKey(), "_") == key {
			return evt.ID
		}
	}
	t.Fatal("the bot has no call.member event")
	return ""
}

// checkIntent checks the m.call.intent of the bot's call.member, read from the room state.
func (e *e2eEnv) checkIntent(t *testing.T, want rtc.Intent) {
	t.Helper()
	var content map[string]any
	key := rtc.StateKey(e.bot.UserID, e.bot.DeviceID, e.roomVersion)
	if err := e.bot.StateEvent(t.Context(), e.room, rtc.CallMemberEventType, key, &content); err != nil {
		t.Fatal(err)
	}
	if content["m.call.intent"] != string(want) {
		t.Errorf("the bot's call.member has m.call.intent %v, want %q", content["m.call.intent"], want)
	}
}

// checkLeft checks that the bot's membership is gone right after RunInbound returned.
func (e *e2eEnv) checkLeft(t *testing.T) {
	t.Helper()
	if content := e.botMember(t); len(content) != 0 {
		t.Errorf("the bot's call.member is %v after the call, want {}", content)
	}
}

// botMember is the bot's call.member content ({} once it left).
func (e *e2eEnv) botMember(t *testing.T) map[string]any {
	t.Helper()
	key := rtc.StateKey(e.bot.UserID, e.bot.DeviceID, e.roomVersion)
	var content map[string]any
	if err := e.bot.StateEvent(t.Context(), e.room, rtc.CallMemberEventType, key, &content); err != nil {
		t.Fatal(err)
	}
	return content
}

// checkNotices compares the bot's notices since start with want.
func (e *e2eEnv) checkNotices(t *testing.T, start time.Time, want ...string) {
	t.Helper()
	resp, err := e.human.Messages(t.Context(), e.room, "", "", mautrix.DirectionBackward, nil, 50)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, evt := range resp.Chunk {
		if evt.Type.Type == event.EventMessage.Type && evt.Sender == e.bot.UserID && evt.Timestamp >= start.UnixMilli() {
			if body, _ := evt.Content.Raw["body"].(string); body != "" {
				got = append(got, body)
			}
		}
	}
	slices.Reverse(got)
	if !slices.Equal(got, want) {
		t.Errorf("notices = %q, want %q", got, want)
	}
}

// decline sends a decline of notification as the human, in Element X's shape.
func (e *e2eEnv) decline(t *testing.T, notification id.EventID) {
	t.Helper()
	content := map[string]any{"m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": notification}}
	if _, err := e.human.SendMessageEvent(t.Context(), e.room, rtc.DeclineEventType, content); err != nil {
		t.Fatal(err)
	}
}

// rawJoin sends a call.member for the human without joining LiveKit.
func (e *e2eEnv) rawJoin(t *testing.T) string {
	t.Helper()
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	key := rtc.StateKey(e.human.UserID, "E2ERAW", e.roomVersion)
	if _, err := e.human.SendStateEvent(t.Context(), e.room, rtc.CallMemberEventType, key,
		rtc.MemberContent(e.human.UserID, "E2ERAW", svc, e.room, rtc.IntentAudio)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.rawLost(t, key) })
	return key
}

// rawLeave ends rawJoin's membership as a hangup: the participant leaves LiveKit first.
func (e *e2eEnv) rawLeave(t *testing.T, key string) {
	t.Helper()
	url, token := e.sfuAs(t, "E2ERAW")
	e2evideo.HangUp(t, url, token)
	e.rawLost(t, key)
}

// rawLost ends a membership as the homeserver does for a client it lost.
func (e *e2eEnv) rawLost(t *testing.T, key string) {
	if _, err := e.human.SendStateEvent(context.Background(), e.room, rtc.CallMemberEventType, key, map[string]any{}); err != nil {
		t.Error(err)
	}
}

// e2eLKTest is lk-test running as the human.
type e2eLKTest struct {
	log  string
	cmd  *exec.Cmd
	done chan error
}

// lkTest starts lk-test in dir with the login flags login: it joins, publishes
// 660 Hz, records the others' tracks and leaves after dur.
func (e *e2eEnv) lkTest(t *testing.T, dir string, dur time.Duration, login ...string) *e2eLKTest {
	t.Helper()
	logf, err := os.Create(filepath.Join(dir, "lk-test.log"))
	if err != nil {
		t.Fatal(err)
	}
	args := append([]string{"lk-test"}, login...)
	args = append(args, "-tone", fmt.Sprint(e2eHumanHz), "-max-duration", dur.String(), "-record-dir", dir, string(e.room))
	cmd := exec.Command(e.lktest, args...)
	cmd.Env = append(os.Environ(), "WA_RTC_PASSWORD="+e.password, "NO_COLOR=1")
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	l := &e2eLKTest{log: logf.Name(), cmd: cmd, done: make(chan error, 1)}
	go func() { l.done <- cmd.Wait(); logf.Close() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	return l
}

// leave makes lk-test leave the call now (Ctrl+C), before its duration is up.
func (l *e2eLKTest) leave(t *testing.T) {
	t.Helper()
	if err := l.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Errorf("lk-test: %v", err)
	}
}

func (l *e2eLKTest) wait(t *testing.T) {
	t.Helper()
	select {
	case err := <-l.done:
		t.Logf("lk-test exited: %v (log: %s)", err, l.log)
	case <-time.After(30 * time.Second):
		t.Error("lk-test did not exit")
	}
}

// e2eWA is the fake WhatsApp leg: once answered (inbound) or accepted (outbound) its
// far side says a steady 440 Hz (before, AudioOut has nothing, as wa.Leg's rx ring),
// and it pulls what it sends in 60 ms frames, as meowcaller does (also before the
// answer), recording it from the answer on. It is a VideoSource and a VideoTarget, as
// wa.Leg: its camera writes only once a video scenario starts it, and what the Matrix
// camera sends toward WhatsApp goes to its Capture (m7-plan §6.2).
type e2eWA struct {
	*e2evideo.Source
	capture  e2evideo.Capture
	say      *media.Clip
	tx       media.Switch
	ready    chan struct{}
	accepted chan struct{}
	done     chan struct{}
	stop     chan struct{}

	mu       sync.Mutex
	log      []string  // "answer", "reject", "hangup <reason>", "play nil"
	unwired  time.Time // the first Play(nil)
	answered bool
	rec      []float32
	reason   string
	closed   bool
	paused   []time.Time // PauseMedia's calls: a pause, a resume, and so on
}

// PauseMedia is not in log: a hangup whose leave comes first pauses for its milliseconds.
func (w *e2eWA) PauseMedia(bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.paused = append(w.paused, time.Now())
}

func (w *e2eWA) pauses() []time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.paused)
}

func newE2EWA(clip [][]byte) *e2eWA {
	w := &e2eWA{Source: e2evideo.NewSource(clip), say: media.NewClip(e2eSine(e2eCallerHz), true),
		ready: make(chan struct{}), accepted: make(chan struct{}), done: make(chan struct{}), stop: make(chan struct{})}
	go w.pull()
	return w
}

func (w *e2eWA) pull() {
	tick := time.NewTicker(60 * time.Millisecond)
	defer tick.Stop()
	buf := make([]float32, media.Samples(60*time.Millisecond))
	for {
		select {
		case <-w.stop:
			return
		case <-w.done:
			return
		case <-tick.C:
		}
		if !w.tx.ReadPCM(buf) {
			clear(buf)
		}
		w.mu.Lock()
		if w.answered {
			w.rec = append(w.rec, buf...)
		}
		w.mu.Unlock()
	}
}

func (w *e2eWA) record(s string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.log = append(w.log, s)
}

func (w *e2eWA) calls() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.log)
}

func (w *e2eWA) recorded() []float32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.rec)
}

func (w *e2eWA) end(reason string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.done:
	default:
		w.reason = reason
		close(w.done)
	}
}

func (w *e2eWA) close() {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.stop)
	}
	w.mu.Unlock()
	w.Source.Close()
}

func (w *e2eWA) Play(src media.Source) {
	if src == nil {
		w.record("play nil")
		w.mu.Lock()
		if w.unwired.IsZero() {
			w.unwired = time.Now()
		}
		w.mu.Unlock()
	}
	w.tx.Set(src)
}

// VideoIn implements VideoTarget: the Capture.
func (w *e2eWA) VideoIn(requestKeyframe func()) media.VideoSink {
	return w.capture.VideoIn(requestKeyframe)
}

// unwiredAt is when Disconnect (or the teardown) first unwired the leg's audio.
func (w *e2eWA) unwiredAt() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.unwired
}
func (w *e2eWA) AudioOut() media.Source { return w }

// ReadPCM is AudioOut: the caller's tone once answered.
func (w *e2eWA) ReadPCM(dst []float32) bool {
	w.mu.Lock()
	answered := w.answered
	w.mu.Unlock()
	return answered && w.say.ReadPCM(dst)
}
func (w *e2eWA) Hangup(reason string)  { w.record("hangup " + reason); w.end(reason) }
func (w *e2eWA) Done() <-chan struct{} { return w.done }
func (w *e2eWA) EndReason() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reason
}
func (w *e2eWA) Answer() error {
	w.record("answer")
	w.pickUp()
	return nil
}

// accept is the callee accepting the outgoing call.
func (w *e2eWA) accept() {
	w.pickUp()
	close(w.accepted)
}

// pickUp starts the far side's audio and the recording.
func (w *e2eWA) pickUp() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.answered {
		w.answered = true
		close(w.ready)
	}
}
func (w *e2eWA) Accepted() <-chan struct{} { return w.accepted }
func (w *e2eWA) Refused() bool             { return strings.HasPrefix(w.EndReason(), "server:") } // as wa.Leg
func (w *e2eWA) Reject() error             { w.record("reject"); w.end("rejected"); return nil }
func (w *e2eWA) Ready() <-chan struct{}    { return w.ready }

// Stats reports a second of inbound audio per call once answered, so the watchdog
// stays quiet.
func (w *e2eWA) Stats() (rx, tx media.RingStats) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.answered {
		rx.In = media.SampleRate
	}
	return rx, tx
}

var (
	_ VideoSource = (*e2eWA)(nil)
	_ VideoTarget = (*e2eWA)(nil)
)

// e2eRouter hands the room's events from /sync to the active call, as cmd's router
// (Routed).
type e2eRouter struct {
	room id.RoomID
	log  zerolog.Logger

	mu     sync.Mutex
	active chan<- *event.Event
}

func (r *e2eRouter) setActive(ch chan<- *event.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active = ch
}

func (r *e2eRouter) handle(_ context.Context, evt *event.Event) {
	if evt.RoomID != r.room || !Routed(evt) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log.Debug().Str("type", evt.Type.Type).Stringer("sender", evt.Sender).Bool("active", r.active != nil).Msg("sync event")
	if r.active != nil {
		select {
		case r.active <- evt:
		default:
			r.log.Warn().Msg("event dropped")
		}
	}
}

// e2eStartSync syncs cli as cmd's run does (initial sync skipped) and returns once the
// initial sync is done, so nothing after it is missed. The filter is cmd's plus a
// per-run type: Synapse reuses the filter ID of an identical filter and serves an
// identical initial /sync from its response cache for 2 min, whose old next_batch
// would replay the previous run's events into the first call.
func e2eStartSync(t *testing.T, ctx context.Context, cli *mautrix.Client, room id.RoomID, log zerolog.Logger) *e2eRouter {
	t.Helper()
	r := &e2eRouter{room: room, log: log}
	syncer := cli.Syncer.(*mautrix.DefaultSyncer)
	none := &mautrix.FilterPart{NotTypes: []event.Type{{Type: "*"}, {Type: fmt.Sprintf("wa-rtc-e2e.%d", time.Now().UnixNano())}}}
	syncer.FilterJSON = &mautrix.Filter{AccountData: none, Presence: none, Room: &mautrix.RoomFilter{
		Rooms: []id.RoomID{room}, Timeline: &mautrix.FilterPart{Limit: 50}, Ephemeral: none, AccountData: none}}
	first := make(chan struct{})
	var once sync.Once
	syncer.OnSync(func(context.Context, *mautrix.RespSync, string) bool { once.Do(func() { close(first) }); return true })
	syncer.OnSync(cli.DontProcessOldEvents)
	syncer.OnEvent(r.handle)
	go func() {
		if err := cli.SyncWithContext(ctx); err != nil && ctx.Err() == nil {
			log.Error().Err(err).Msg("sync ended")
		}
	}()
	select {
	case <-first:
	case <-time.After(30 * time.Second):
		t.Fatal("no initial sync")
	}
	return r
}

func e2eClient(t *testing.T, hs, token string) *mautrix.Client {
	t.Helper()
	cli, err := mautrix.NewClient(hs, "", token)
	if err != nil {
		t.Fatal(err)
	}
	who, err := cli.Whoami(t.Context())
	if err != nil {
		t.Fatalf("whoami: %v", err)
	}
	cli.UserID, cli.DeviceID = who.UserID, who.DeviceID
	return cli
}

func e2eCheck(t *testing.T, o Outcome, res Result, reason string) {
	t.Helper()
	if o.Result != res || o.Reason != reason {
		t.Errorf("outcome = %q (%q), want %q (%q)", o.Result, o.Reason, res, reason)
	}
}

func e2eCalls(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("WhatsApp leg calls = %q, want %q", got, want)
	}
}

func e2eWaitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !cond(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// e2eSine is one second of a 0.3 sine at hz (a whole number of periods: it loops
// without a click).
func e2eSine(hz int) []float32 {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = 0.3 * float32(math.Sin(2*math.Pi*float64(hz)*float64(i)/media.SampleRate))
	}
	return s
}

func e2eTrim(x []float32, head, tail time.Duration) []float32 {
	h, tl := media.Samples(head), media.Samples(tail)
	if len(x) < h+tl {
		return nil
	}
	return x[h : len(x)-tl]
}

// e2eTone checks that every whole second of x carries want (amplitude ≥ 0.1, the
// sources send 0.3) and none of others (each ≤ a tenth of want).
func e2eTone(t *testing.T, what string, x []float32, want int, others ...int) {
	t.Helper()
	secs := len(x) / media.SampleRate
	if secs < 5 {
		t.Errorf("%s: only %d whole seconds of audio", what, secs)
		return
	}
	var amps []float64
	bad := 0
	for i := range secs {
		w := x[i*media.SampleRate : (i+1)*media.SampleRate]
		a := e2eGoertzel(w, want)
		amps = append(amps, a)
		msg := fmt.Sprintf("%d Hz %.3f", want, a)
		clean := a >= 0.1
		for _, other := range others {
			o := e2eGoertzel(w, other)
			msg += fmt.Sprintf(", %d Hz %.3f", other, o)
			clean = clean && o <= a/10
		}
		if !clean {
			bad++
			t.Logf("%s: second %d: %s", what, i, msg)
		}
	}
	sort.Float64s(amps)
	t.Logf("%s: %d Hz amplitude min %.3f median %.3f over %d s; %d bad seconds", what, want, amps[0], amps[len(amps)/2], secs, bad)
	if bad > 0 {
		t.Errorf("%s: %d of %d seconds lack a clean %d Hz", what, bad, secs, want)
	}
}

// e2eGoertzel is the amplitude of the hz component of x (exact for a whole number of
// periods in x).
func e2eGoertzel(x []float32, hz int) float64 {
	c := 2 * math.Cos(2*math.Pi*float64(hz)/media.SampleRate)
	var s1, s2 float64
	for _, v := range x {
		s1, s2 = float64(v)+c*s1-s2, s1
	}
	return 2 * math.Sqrt(s1*s1+s2*s2-c*s1*s2) / float64(len(x))
}
