//go:build e2e

package lk

// m7-plan S6's live check: lk-test -camera (cmd/rtc-bridge, this package's camera
// code) as the bot in the harness room, and e2evideo's Publisher as one more device of
// the human, publishing Element Call's three VP8 layers. lk-test must receive MEDIUM
// from the first key frame on, or within 1.5 s (the SFU may start a new downtrack on
// another layer's key frame, review row S6), get a key frame for each of its requests,
// after a PLI (the Publisher answers one with one key frame, as a browser does),
// follow the publisher's mute and unmute, and hand on nothing of the SFU's 8×8 blank
// frames after the unpublish; its recording must decode. The harness script
// /home/vscode/.cache/m0-local/tests/m7/lk-camera.sh builds lk-test and runs it:
//
//	WA_RTC_E2E_HS, WA_RTC_E2E_ROOM   the harness homeserver and its room
//	WA_RTC_E2E_BOT_TOKEN             lk-test's login (alice)
//	WA_RTC_E2E_HUMAN_TOKEN           the publisher's (bob, device E2EPUBLISHER: lk-jwt)
//	WA_RTC_E2E_LKTEST                the rtc-bridge binary
//	WA_RTC_E2E_WORKDIR               lk-test's log, session and recording

import (
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

func TestE2ELKTestCamera(t *testing.T) {
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s not set: run /home/vscode/.cache/m0-local/tests/m7/lk-camera.sh", k)
		}
		return v
	}
	hs, room, work := get("WA_RTC_E2E_HS"), id.RoomID(get("WA_RTC_E2E_ROOM")), get("WA_RTC_E2E_WORKDIR")
	bot, human, lktest := matrixClient(t, hs, get("WA_RTC_E2E_BOT_TOKEN")), matrixClient(t, hs, get("WA_RTC_E2E_HUMAN_TOKEN")), get("WA_RTC_E2E_LKTEST")
	log := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}).With().Timestamp().Logger()
	SetSDKLogger(log.Level(zerolog.WarnLevel))

	// The human's camera is in the call before the bot joins, as for a call you start.
	human.DeviceID = "E2EPUBLISHER"
	svc, err := rtc.ServiceURL(t.Context(), human)
	if err != nil {
		t.Fatal(err)
	}
	sfu, err := rtc.GetSFU(t.Context(), &http.Client{}, human, svc, room)
	if err != nil {
		t.Fatal(err)
	}
	pub := e2evideo.Publish(t, sfu.URL, sfu.JWT, log.With().Str("leg", "publisher").Logger())

	session, logPath, ivf := filepath.Join(work, "lk-camera-session.json"), filepath.Join(work, "lk-camera.log"),
		filepath.Join(work, "lk-camera.ivf")
	raw, _ := json.Marshal(map[string]string{"homeserver": hs, "user_id": string(bot.UserID),
		"device_id": string(bot.DeviceID), "access_token": bot.AccessToken})
	if err := os.WriteFile(session, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	logf, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer logf.Close()
	cmd := exec.Command(lktest, "lk-test", "-session", session, "-record-dir", work, "-max-duration", "2m",
		"-camera", "-camera-ivf", ivf, string(room))
	cmd.Env, cmd.Stdout, cmd.Stderr = append(os.Environ(), "NO_COLOR=1"), logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	lines := func(msg string) []string {
		b, _ := os.ReadFile(logPath)
		var out []string
		for _, l := range strings.Split(string(b), "\n") {
			if strings.Contains(l, msg) {
				out = append(out, l)
			}
		}
		return out
	}
	e2evideo.Wait(t, "lk-test's first camera key frame", 30*time.Second, func() bool {
		return len(lines("remote camera: first key frame")) > 0
	})
	time.Sleep(11 * time.Second) // two of lk-test's requests, 5 s apart
	pub.SetMuted(true)
	time.Sleep(3 * time.Second)
	pub.SetMuted(false)
	time.Sleep(4 * time.Second) // lk-test's request 2-3 s after the unmute, answered
	pub.Unpublish(t)
	time.Sleep(2 * time.Second)
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done: // its verdict fails: the publisher sends no audio
	case <-time.After(30 * time.Second):
		t.Fatal("lk-test did not leave")
	}

	field := func(line, name string) int {
		m := regexp.MustCompile(` ` + name + `=(\d+)`).FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("no %s in %q", name, line)
		}
		n, _ := strconv.Atoi(m[1])
		return n
	}
	if l := lines("remote camera published"); len(l) != 1 || !strings.Contains(l[0], "320x180@160k 640x360@450k 1280x720@1700k") {
		t.Errorf("published: %q", l)
	}
	first := lines("remote camera: first key frame")[0]
	if w := field(first, "width"); w != 320 && w != 640 && w != 1280 {
		t.Errorf("the first key frame is none of the layers: %q", first)
	}
	t.Logf("first key frame %dx%d, %d ms after the subscribe", field(first, "width"), field(first, "height"), field(first, "after_ms"))
	// Every request is the browser's to answer: lk-test does not ask inside the SFU's
	// PLI throttle after an unmute (cameraAskQuiet), so pkg/lk's first PLI reaches it.
	answers, plied := lines("remote camera: key frame for our request"), 0
	for _, l := range answers {
		if field(l, "after_ms") > 1000 || field(l, "width") != 640 {
			t.Errorf("answer: %q", l)
		}
		if strings.Contains(l, " pli=true") {
			plied++
		}
	}
	if plied < 2 || len(lines("no key frame for our request")) > 0 || pub.PLIs(livekit.VideoQuality_MEDIUM) < 2 {
		t.Errorf("our requests: %d answered after a PLI (%q), the publisher's MEDIUM layer got %d PLIs", plied, answers,
			pub.PLIs(livekit.VideoQuality_MEDIUM))
	}
	if len(lines("remote camera muted")) != 1 || len(lines("remote camera unmuted")) != 1 ||
		len(lines("remote camera unpublished")) != 1 {
		t.Errorf("mute, unmute, unpublish: %q %q %q", lines("remote camera muted"), lines("remote camera unmuted"),
			lines("remote camera unpublished"))
	}
	quiet := 0
	for _, l := range lines(" camera ") {
		if strings.Contains(l, " INF camera ") && field(l, "frames") == 0 {
			quiet++
		}
	}
	if quiet < 2 {
		t.Errorf("%d seconds without frames, want the mute's", quiet)
	}
	verdict := lines("remote camera frames")
	if len(verdict) != 1 || !strings.Contains(verdict[0], "PASS") ||
		!regexp.MustCompile(`sizes ((320x180|1280x720) )?640x360\)`).MatchString(verdict[0]) {
		t.Errorf("verdict %q: want PASS and 640x360, maybe after another layer", verdict)
	}
	t.Logf("lk-test: %s", strings.Join(append(verdict, lines("remote camera key frame requests")...), "; "))

	// The recording decodes, and every frame is MEDIUM, after at most 1.5 s of another layer.
	out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "frame=width,height",
		"-of", "csv=p=0", ivf).Output()
	if err != nil {
		t.Fatalf("ffprobe %s: %v", ivf, err)
	}
	sizes := strings.Fields(string(out))
	other := 0
	for other < len(sizes) && (sizes[other] == "320,180" || sizes[other] == "1280,720") {
		other++
	}
	medium := len(sizes) - other
	if other > 45 || medium == 0 || slices.ContainsFunc(sizes[other:], func(s string) bool { return s != "640,360" }) {
		t.Errorf("recorded %d frames of another layer first (%v), then %d: %v", other, sizes[:other], medium, sizes[other:])
	}
	if b, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-xerror", "-i", ivf, "-f", "null", "-").CombinedOutput(); err != nil {
		t.Errorf("ffmpeg -xerror %s: %v %s", ivf, err, b)
	}
	t.Logf("recorded %d frames of another layer, then %d at 640x360", other, medium)
}

// matrixClient is a client for token, with its user and device.
func matrixClient(t *testing.T, hs, token string) *mautrix.Client {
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
