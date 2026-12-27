//go:build e2e

package bridge

// The local end-to-end of m7-plan §6.2, E1-E15: the human's camera toward WhatsApp. The
// human publishes a VP8 camera from one more device (e2evideo.Publisher: Element Call's
// simulcast layers, lk-jwt's token, no call.member), the bot forwards it through the VP8
// stage, and the fake WhatsApp leg's Capture records what would go to the phone (its
// VideoIn: units, SetVideoActive, and a keyframe request at the first unit after an off
// or a 5 s gap, as wa.Leg). The Capture is not wa.Leg: the leg's send half is pkg/wa's
// tests' (and the test server's blocks 2 and 5). tests/m7/e2e.sh runs these scenarios
// (TestE2E/camera); tests/m3 and tests/m4 run them with the rest.

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The human's camera devices (lk-jwt's identity is user:device).
const (
	e2eCamera  id.DeviceID = "E2EPUBLISHER"
	e2eCamera2 id.DeviceID = "E2EPUBLISHER2"
)

const medium = livekit.VideoQuality_MEDIUM

// sfuAs is the call's LiveKit URL and a token for the human's device.
func (e *e2eEnv) sfuAs(t *testing.T, device id.DeviceID) (url, token string) {
	t.Helper()
	cli, err := mautrix.NewClient(e.hs, e.human.UserID, e.human.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	cli.DeviceID = device
	svc, err := rtc.ServiceURL(t.Context(), cli)
	if err != nil {
		t.Fatal(err)
	}
	sfu, err := rtc.GetSFU(t.Context(), &http.Client{}, cli, svc, e.room)
	if err != nil {
		t.Fatal(err)
	}
	return sfu.URL, sfu.JWT
}

// publish publishes the human's camera from device, as Element Call does.
func (e *e2eEnv) publish(t *testing.T, device id.DeviceID, o e2evideo.PublishOptions) *e2evideo.Publisher {
	t.Helper()
	url, token := e.sfuAs(t, device)
	return e2evideo.PublishWith(t, url, token, o, e.log.With().Str("leg", string(device)).Logger())
}

// humanLKTest starts lk-test as the human for dur: 660 Hz, recording the bot's track.
func (e *e2eEnv) humanLKTest(t *testing.T, name string, dur time.Duration) (*e2eLKTest, string) {
	t.Helper()
	dir := filepath.Join(e.workdir, name)
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return e.lkTest(t, dir, dur, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN"), dir
}

// checkTones checks the audio both ways after the human's lk-test left (V3): every
// second a clean tone, as testAnswerAudio.
func (e *e2eEnv) checkTones(t *testing.T, c *e2eRun, dir string) {
	t.Helper()
	e2eTone(t, "fake WhatsApp leg (what the caller hears)", e2eTrim(c.wa.recorded(), 3*time.Second, time.Second),
		e2eHumanHz, e2eCallerHz)
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Errorf("lk-test recordings %q, want one (the bot's microphone)", files)
		return
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	e2eTone(t, "lk-test recording (what the human hears)", e2eTrim(rec, 2*time.Second, time.Second), e2eCallerHz, e2eHumanHz)
}

// matrixLines are the Matrix legs' log lines msg since since.
func (e *e2eEnv) matrixLines(msg string, since time.Time) []map[string]any {
	return slices.DeleteFunc(e.matrixLogs.lines(msg), func(l map[string]any) bool {
		at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(l["time"]))
		return err != nil || at.Before(since)
	})
}

// e2eFailedLine is the VP8 stage's Error (m7-plan §5).
const e2eFailedLine = "sending your camera to WhatsApp failed: no picture for the rest of the call"

// e2eSPS is the profile_idc, constraint flags and level_idc of the first SPS in au.
func e2eSPS(au []byte) (profile, constraints, level byte, ok bool) {
	for i := 0; i+6 < len(au); i++ {
		if au[i] == 0 && au[i+1] == 0 && au[i+2] == 1 && au[i+3]&0x1f == 7 {
			return au[i+4], au[i+5], au[i+6], true
		}
	}
	return 0, 0, 0, false
}

// checkPhoneShape checks units, from a key frame on, as the phone was shown them
// (D26): every IDR with SPS+PPS, the SPS Constrained Baseline 3.1 at w×h, no SEI, and
// ffmpeg -xerror decodes every unit.
func (e *e2eEnv) checkPhoneShape(t *testing.T, units []e2evideo.CapUnit, w, h int, name string) {
	t.Helper()
	if len(units) == 0 {
		t.Error("no units")
		return
	}
	for i, u := range units {
		types := media.NALTypes(u.Data)
		if slices.Contains(types, 6) {
			t.Errorf("unit %d has an SEI: NAL types %v", i, types)
			break
		}
		if !media.KeyFrame(u.Data) {
			continue
		}
		pf, cf, lv, ok := e2eSPS(u.Data)
		uw, uh, sized := media.VideoSize(u.Data)
		if !media.HasParameterSets(u.Data) || !ok || pf != 66 || cf&0x40 == 0 || lv != 31 || !sized || uw != w || uh != h {
			t.Errorf("IDR %d: NAL types %v, profile %d constraints %#x level %d, %dx%d; want SPS+PPS, Constrained "+
				"Baseline 3.1 at %dx%d", i, types, pf, cf, lv, uw, uh, w, h)
			break
		}
	}
	dir := filepath.Join(e.workdir, "camera")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name+".h264")
	plain := e2evideo.Plain(units)
	profile, pw, ph := e2evideo.Probe(t, plain, path)
	frames, errs := e2evideo.Decode(t, plain, path)
	t.Logf("%d units: %s %dx%d, decode to %d frames (%s)", len(units), profile, pw, ph, frames, path)
	if profile != "Constrained Baseline" || pw != w || ph != h || errs != "" || frames != len(units) {
		t.Errorf("%s %dx%d, %d frames of %d units; errors: %s", profile, pw, ph, frames, len(units), errs)
	}
}

// fromKey is us from its first IDR on (nil: none), where a decoder can start.
func fromKey(us []e2evideo.CapUnit) []e2evideo.CapUnit {
	i := slices.IndexFunc(us, func(u e2evideo.CapUnit) bool { return media.KeyFrame(u.Data) })
	if i < 0 {
		return nil
	}
	return us[i:]
}

// e2eIntoCaptureGOP waits until 1.3 s after the last IDR the Capture got (x264's own GOP
// is 6 s at 20 fps), so the next IDR within a frame answers a request.
func e2eIntoCaptureGOP(t *testing.T, cap *e2evideo.Capture) {
	t.Helper()
	e2evideo.Wait(t, "1.3 s into a GOP", 10*time.Second, func() bool {
		us := cap.Units()
		for j := len(us) - 1; j >= 0; j-- {
			if media.KeyFrame(us[j].Data) {
				d := time.Since(us[j].At)
				return d >= 1300*time.Millisecond && d < 1400*time.Millisecond
			}
		}
		return false
	})
}

// e2eAnswered checks that the keyframe request at asked was answered on the next frame:
// the first unit the stage made of a frame written after the request is an IDR, ≤ 100 ms
// after it (a unit of a frame written before it may come first: it was inside ffmpeg).
// It returns the delay.
func e2eAnswered(t *testing.T, cap *e2evideo.Capture, asked time.Time, what string) time.Duration {
	t.Helper()
	var u e2evideo.CapUnit
	e2evideo.Wait(t, what, time.Second, func() bool {
		for _, x := range cap.UnitsSince(asked) {
			if media.KeyFrame(x.Data) || !x.In.Before(asked) {
				u = x
				return true
			}
		}
		return false
	})
	d := u.At.Sub(asked)
	if !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) || d > 100*time.Millisecond {
		t.Errorf("%s: the next unit %v after the request, NAL types %v; want an IDR with SPS+PPS ≤ 100 ms after it",
			what, d.Round(time.Millisecond), media.NALTypes(u.Data))
	}
	return d
}

// e2eMaxGap is the longest time between two units of us, and where it ends.
func e2eMaxGap(us []e2evideo.CapUnit) (gap time.Duration, after time.Time) {
	for i := 1; i < len(us); i++ {
		if d := us[i].At.Sub(us[i-1].At); d > gap {
			gap, after = d, us[i].At
		}
	}
	return gap, after
}

// e2eRate is the frames a second of the times in [from, to).
func e2eRate(times []time.Time, from, to time.Time) float64 {
	n := 0
	for _, at := range times {
		if !at.Before(from) && at.Before(to) {
			n++
		}
	}
	return float64(n) / to.Sub(from).Seconds()
}

func capTimes(us []e2evideo.CapUnit) []time.Time {
	out := make([]time.Time, len(us))
	for i, u := range us {
		out[i] = u.At
	}
	return out
}

func pubTimes(ws []e2evideo.PubWrite) []time.Time {
	out := make([]time.Time, len(ws))
	for i, w := range ws {
		out[i] = w.At
	}
	return out
}

// testCameraInbound: an incoming WhatsApp video call, answered by the human's lk-test;
// then the human's camera comes on (E1), WhatsApp asks for a key frame (E3), the camera
// mutes and unmutes (E4) and pauses without a mute (E14). Tones both ways the whole time.
func (e *e2eEnv) testCameraInbound(t *testing.T) {
	c := e.startVideo(t, 60*time.Second, VideoCall)
	e.waitRing(t, c.start)
	lkt, dir := e.humanLKTest(t, "camera-inbound", 2*time.Minute)
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	cap := &c.wa.capture
	pub := e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	ok := t.Run("E1 send video", func(t *testing.T) { e.checkE1(t, c, pub) })
	t.Run("E3 keyframe request", func(t *testing.T) {
		if !ok {
			t.Skip("no units (E1)")
		}
		e2eIntoCaptureGOP(t, cap)
		plis := pub.PLIs(medium)
		asked := time.Now()
		cap.Ask()
		d := e2eAnswered(t, cap, asked, "the IDR for the request")
		time.Sleep(time.Second)
		_, vp8, _ := c.statsSince(asked, time.Time{})
		t.Logf("request 1.3 s into a GOP: the IDR %v after it; PLIs at the publisher %d → %d; stage IDRs %d, deferred %d",
			d.Round(time.Millisecond), plis, pub.PLIs(medium), vp8.IDRs, vp8.IDRDeferred)
		if n := pub.PLIs(medium); n != plis {
			t.Errorf("%d PLIs reached the publisher for the request, want none (D25: our encoder answers)", n-plis)
		}
	})
	t.Run("E4 mute, unmute", func(t *testing.T) {
		if !ok {
			t.Skip("no units (E1)")
		}
		e.checkE4(t, c, pub)
	})
	t.Run("E14 pause without a mute", func(t *testing.T) {
		if !ok {
			t.Skip("no units (E1)")
		}
		e.checkE14(t, c, pub)
	})
	lkt.leave(t)
	out := c.wait(t, 15*time.Second)
	lkt.wait(t)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	e.checkTones(t, c, dir)
	line := c.callOver()
	t.Logf("call over: %v", line)
	if line["transcode_starts"] != 1.0 || line["transcode_idr_late"] != 0.0 || line["transcode_failed"] != nil ||
		line["mx_camera_switches"] != 0.0 {
		t.Errorf("call over: transcode_starts %v, transcode_idr_late %v, transcode_failed %v, mx_camera_switches %v; "+
			"want 1, 0, none, 0", line["transcode_starts"], line["transcode_idr_late"], line["transcode_failed"],
			line["mx_camera_switches"])
	}
	if n := len(e.matrixLines(e2eFailedLine, c.start)); n > 0 {
		t.Errorf("%d stage failures logged", n)
	}
}

// checkE1 (m7-plan E1): the first unit an IDR with SPS+PPS ≤ 1.5 s after the publisher's
// first frame; Constrained Baseline 3.1, 640×360, decoding with -xerror; the frame rate
// within 10 % of the publisher's; every MEDIUM frame through, in order, at its RTP time
// (the deltas the publisher's); publisher → Capture median ≤ 300 ms. The RTP times
// cannot tell a camera that stays on LOW (one clock, LOW and MEDIUM both at 20 fps, and
// Match takes any one offset), nor can the shape (the stage scales LOW up): the bot's key
// frame sizes do, as in E2.
func (e *e2eEnv) checkE1(t *testing.T, c *e2eRun, pub *e2evideo.Publisher) {
	cap := &c.wa.capture
	e2evideo.Wait(t, "the first unit at the Capture", 5*time.Second, func() bool { return len(cap.Units()) > 0 })
	first := cap.Units()[0]
	firstWrite := pub.FirstWrite()
	d := first.At.Sub(firstWrite)
	t.Logf("first unit %v after the publisher's first frame, NAL types %v", d.Round(time.Millisecond), media.NALTypes(first.Data))
	if d > 1500*time.Millisecond || !media.KeyFrame(first.Data) || !media.HasParameterSets(first.Data) {
		t.Errorf("first unit %v after the publisher's first frame, NAL types %v; want ≤ 1.5 s, SPS, PPS, IDR",
			d.Round(time.Millisecond), media.NALTypes(first.Data))
	}
	time.Sleep(11 * time.Second)
	units := slices.DeleteFunc(cap.Units(), func(u e2evideo.CapUnit) bool { return u.At.Sub(first.At) >= 10*time.Second })
	e.checkPhoneShape(t, units, 640, 360, "e1")

	// From 1.5 s on, all of it MEDIUM: the SFU may start on another layer, whose frames have
	// another RTP offset, and switch at MEDIUM's next key frame, 1.0-1.05 s later (it passes
	// PLIs on once a second; review row S6).
	from, to := first.At.Add(1500*time.Millisecond), first.At.Add(10*time.Second)
	sizes := c.sizes(from)
	t.Logf("key frame sizes at the bot per second, from 1.5 s on: %v", sizes)
	if len(sizes) == 0 || slices.ContainsFunc(sizes, func(s string) bool { return s != "640x360" }) {
		t.Errorf("key frame sizes %v, want 640x360 only (MEDIUM, D23)", sizes)
	}
	writes := slices.DeleteFunc(pub.Writes(medium), func(w e2evideo.PubWrite) bool { return w.At.Before(from.Add(-time.Second)) })
	got, want := e2eRate(capTimes(units), from, to), e2eRate(pubTimes(writes), from, to)
	t.Logf("frame rate %.1f at the Capture, %.1f at the publisher (MEDIUM)", got, want)
	if got < 0.9*want || got > 1.1*want {
		t.Errorf("frame rate %.1f, want within 10 %% of the publisher's %.1f", got, want)
	}
	later := slices.DeleteFunc(slices.Clone(units), func(u e2evideo.CapUnit) bool { return u.At.Before(from) })
	matched, missing := e2evideo.Match(later, writes)
	var delays []time.Duration
	for _, m := range matched {
		delays = append(delays, m.At.Sub(m.From.At))
	}
	if missing > 0 || len(matched) == 0 {
		t.Errorf("%d of %d units are no MEDIUM frame of the publisher's at its RTP time", missing, len(later))
		return
	}
	// Every frame the publisher wrote between the first and the last matched one came
	// through, once and in order.
	span := slices.DeleteFunc(slices.Clone(writes), func(w e2evideo.PubWrite) bool {
		return w.At.Before(matched[0].From.At) || w.At.After(matched[len(matched)-1].From.At)
	})
	for i := range matched {
		if i >= len(span) || matched[i].From.RTP != span[i].RTP {
			t.Errorf("unit %d is the publisher's frame at RTP %d, want %d (the RTP deltas differ: a frame lost or "+
				"repeated)", i, matched[i].From.RTP, span[min(i, len(span)-1)].RTP)
			break
		}
	}
	if len(span) != len(matched) {
		t.Errorf("%d units for %d of the publisher's frames", len(matched), len(span))
	}
	slices.Sort(delays)
	med := delays[len(delays)/2]
	t.Logf("publisher → Capture: %d units, median %v, max %v; camera subscribed %d times",
		len(delays), med.Round(time.Millisecond), delays[len(delays)-1].Round(time.Millisecond), pub.Subscriptions())
	if med > 300*time.Millisecond {
		t.Errorf("publisher → Capture median %v, want ≤ 300 ms", med.Round(time.Millisecond))
	}
	if s := cap.States(); len(s) > 0 {
		t.Errorf("SetVideoActive %v, want none (the frames decide, M5)", s)
	}
	if pub.Subscriptions() == 0 {
		t.Error("the publisher was never told of a subscription (E8 checks that none comes)")
	}
}

// checkE4 (m7-plan E4): the mute turns our camera off ≤ 1 s with no unit after it; the
// unmute turns it on again and the units come back, in the same process (P frames: a VP8
// key frame in a running process is no IDR), the Capture's request at the first one
// answered on the next frame.
func (e *e2eEnv) checkE4(t *testing.T, c *e2eRun, pub *e2evideo.Publisher) {
	cap := &c.wa.capture
	muted := time.Now()
	pub.SetMuted(true)
	var off time.Time
	e2evideo.Wait(t, "SetVideoActive(false)", 2*time.Second, func() bool {
		for _, s := range cap.StatesSince(muted) {
			if !s.On {
				off = s.At
				return true
			}
		}
		return false
	})
	time.Sleep(3 * time.Second)
	late := len(cap.UnitsSince(off.Add(200 * time.Millisecond)))
	unmuted := time.Now()
	pub.SetMuted(false)
	var on time.Time
	e2evideo.Wait(t, "SetVideoActive(true)", 2*time.Second, func() bool {
		for _, s := range cap.StatesSince(unmuted) {
			if s.On {
				on = s.At
				return true
			}
		}
		return false
	})
	e2evideo.Wait(t, "units after the unmute", 3*time.Second, func() bool { return len(cap.UnitsSince(unmuted)) > 0 })
	u := cap.UnitsSince(unmuted)[0]
	asks := slices.DeleteFunc(cap.Asks(), func(a e2evideo.Ask) bool { return a.Own || a.At.Before(unmuted) })
	t.Logf("mute: off %v after it, %d units after it; unmute: on %v after it, the first unit %v after it (IDR %v), "+
		"the Capture asked %d times", off.Sub(muted).Round(time.Millisecond), late, on.Sub(unmuted).Round(time.Millisecond),
		u.At.Sub(unmuted).Round(time.Millisecond), media.KeyFrame(u.Data), len(asks))
	if d := off.Sub(muted); d > time.Second {
		t.Errorf("SetVideoActive(false) %v after the mute, want ≤ 1 s", d.Round(time.Millisecond))
	}
	if late > 0 {
		t.Errorf("%d units while muted", late)
	}
	if !media.KeyFrame(u.Data) {
		if len(asks) == 0 {
			t.Fatal("the Capture did not ask for a key frame at the first unit after the off")
		}
		d := e2eAnswered(t, cap, asks[0].At, "the IDR for the request at the unmute")
		t.Logf("the IDR %v after the request", d.Round(time.Millisecond))
	}
	time.Sleep(2 * time.Second)
	if _, vp8, _ := c.statsSince(muted, time.Time{}); vp8.Starts != 0 {
		t.Errorf("%d new processes after the unmute, want the same one", vp8.Starts)
	}
}

// checkE14 (m7-plan E14): the publisher stops sending for 7 s without a mute: no units,
// no SetVideoActive (the idle rule is the leg's), the stage keeps its process and logs
// no failure; it resumes with P frames, and the Capture's request at the first unit after
// the gap is answered on the next frame.
func (e *e2eEnv) checkE14(t *testing.T, c *e2eRun, pub *e2evideo.Publisher) {
	cap := &c.wa.capture
	paused := time.Now()
	pub.Pause(true)
	time.Sleep(7 * time.Second)
	late := len(cap.UnitsSince(paused.Add(300 * time.Millisecond)))
	resumed := time.Now()
	pub.Pause(false)
	e2evideo.Wait(t, "units after the resume", 3*time.Second, func() bool { return len(cap.UnitsSince(resumed)) > 0 })
	u := cap.UnitsSince(resumed)[0]
	t.Logf("pause: %d units during it; resume: the first unit %v after it, NAL types %v", late,
		u.At.Sub(resumed).Round(time.Millisecond), media.NALTypes(u.Data))
	if late > 0 {
		t.Errorf("%d units during the pause", late)
	}
	if !media.KeyFrame(u.Data) {
		asks := slices.DeleteFunc(cap.Asks(), func(a e2evideo.Ask) bool { return a.Own || a.At.Before(resumed) })
		if len(asks) == 0 {
			t.Fatal("the Capture did not ask for a key frame at the first unit after the gap")
		}
		d := e2eAnswered(t, cap, asks[0].At, "the IDR for the request after the gap")
		t.Logf("the IDR %v after the request", d.Round(time.Millisecond))
	}
	time.Sleep(3 * time.Second)
	// The SFU may forward LOW for a while after all layers paused: its own allocation (row
	// S10); the stage takes it into the running process (same aspect).
	t.Logf("key frame sizes at the bot per second from the pause on: %v", c.sizes(paused))
	if s := cap.StatesSince(paused); len(s) > 0 {
		t.Errorf("SetVideoActive %v during or after the pause, want none", s)
	}
	if _, vp8, _ := c.statsSince(paused, time.Time{}); vp8.Starts != 0 || vp8.Failed {
		t.Errorf("after the pause: %d new processes, failed %v; want the same process", vp8.Starts, vp8.Failed)
	}
	if n := len(e.matrixLines(e2eFailedLine, paused)); n > 0 {
		t.Errorf("%d stage failures logged", n)
	}
}

// startCamera runs an incoming WhatsApp video call answered by a raw membership of the
// human's, and returns the call and the membership's state key.
func (e *e2eEnv) startCamera(t *testing.T, video VideoMode) (*e2eRun, string) {
	t.Helper()
	c := e.startVideo(t, 60*time.Second, video)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	e2eWaitFor(t, "the answer", 10*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	return c, key
}

// endCamera ends a startCamera call with the human's leave.
func (e *e2eEnv) endCamera(t *testing.T, c *e2eRun, key string) map[string]any {
	t.Helper()
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	line := c.callOver()
	t.Logf("call over: %v", line)
	return line
}

// waitSize waits for an interval whose newest key frame at the bot is size, and returns
// when its stats came.
func waitSize(t *testing.T, c *e2eRun, since time.Time, size string, timeout time.Duration) {
	t.Helper()
	e2evideo.Wait(t, "a key frame of "+size+" at the bot", timeout, func() bool {
		return slices.Contains(c.sizes(since), size)
	})
}

// testCameraLayers (E2, E6): Element Call's three layers give MEDIUM, never HIGH after
// the first second; MEDIUM stopped (a browser under load) gives LOW at its key frame, a
// same-aspect switch that keeps the process, and MEDIUM again when it resumes; a switch
// to 4:3 at a key frame starts a new process whose IDR carries the new size; then a
// 640×480 webcam's two layers (MEDIUM 640×480 at 30 fps, 1.7 Mbit/s) give 640×480 with
// no hole given up.
func (e *e2eEnv) testCameraLayers(t *testing.T) {
	c, key := e.startCamera(t, VideoCall)
	cap := &c.wa.capture
	pub := e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "the first unit at the Capture", 5*time.Second, func() bool { return len(cap.Units()) > 0 })
	first := cap.Units()[0].At
	time.Sleep(6 * time.Second)
	t.Run("E2 three layers", func(t *testing.T) {
		sizes := c.sizes(first.Add(1500 * time.Millisecond))
		t.Logf("key frame sizes at the bot per second, from the first second on: %v (all: %v)", sizes, c.sizes(first.Add(-time.Second)))
		if len(sizes) == 0 || slices.ContainsFunc(sizes, func(s string) bool { return s != "640x360" }) {
			t.Errorf("key frame sizes %v, want 640x360 only (MEDIUM)", sizes)
		}
		cam, _, _ := c.statsSince(first.Add(1500*time.Millisecond), time.Time{})
		t.Logf("camera stats: %+v", cam)
		if cam.Lost > 0 {
			t.Errorf("%d holes given up", cam.Lost)
		}
	})
	t.Run("E6 same-aspect layer switch", func(t *testing.T) {
		stopped := time.Now()
		pub.PauseLayer(medium, true)
		waitSize(t, c, stopped, "320x180", 15*time.Second)
		low := time.Now()
		t.Logf("MEDIUM stopped: LOW at the bot after %v", low.Sub(stopped).Round(100*time.Millisecond))
		time.Sleep(2 * time.Second)
		pub.PauseLayer(medium, false)
		// The SFU counts MEDIUM active again after 10 s of its packets (its stream
		// tracker's 20 cycles of 500 ms, row S10).
		waitSize(t, c, low, "640x360", 20*time.Second)
		back := time.Now()
		t.Logf("MEDIUM resumed: MEDIUM at the bot after %v", back.Sub(low.Add(2*time.Second)).Round(100*time.Millisecond))
		time.Sleep(2 * time.Second)
		_, vp8, _ := c.statsSince(stopped, time.Time{})
		gap, at := e2eMaxGap(cap.UnitsSince(stopped))
		t.Logf("across both switches: %d new processes, %d frames, %d dropped; the longest gap at the Capture %v (at %s)",
			vp8.Starts, vp8.Frames, vp8.Dropped, gap.Round(time.Millisecond), at.Format("15:04:05.000"))
		if vp8.Starts != 0 {
			t.Errorf("%d new processes at a same-aspect layer switch, want none", vp8.Starts)
		}
		e.checkPhoneShape(t, fromKey(cap.UnitsSince(stopped)), 640, 360, "e6-same")
	})
	t.Run("E6 aspect change", func(t *testing.T) {
		switched := time.Now()
		pub.SetAspect(t, 4, 3)
		var u e2evideo.CapUnit
		e2evideo.Wait(t, "an IDR of 640x480", 5*time.Second, func() bool {
			for _, x := range cap.UnitsSince(switched) {
				if w, h, ok := media.VideoSize(x.Data); ok && w == 640 && h == 480 {
					u = x
					return true
				}
			}
			return false
		})
		time.Sleep(2 * time.Second)
		_, vp8, _ := c.statsSince(switched, time.Time{})
		t.Logf("4:3: the first 640x480 IDR %v after the switch; %d new processes", u.At.Sub(switched).Round(time.Millisecond), vp8.Starts)
		if vp8.Starts != 1 || !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
			t.Errorf("%d new processes, the 640x480 unit's NAL types %v; want one, an IDR with SPS+PPS", vp8.Starts,
				media.NALTypes(u.Data))
		}
		e.checkPhoneShape(t, cap.UnitsSince(u.At), 640, 480, "e6-aspect")
	})
	t.Run("E2 two layers", func(t *testing.T) {
		pub.Unpublish(t)
		time.Sleep(time.Second)
		two := time.Now()
		pub2 := e.publish(t, e2eCamera2, e2evideo.PublishOptions{Layers: e2evideo.TwoLayers})
		e2evideo.Wait(t, "the second camera's units", 5*time.Second, func() bool {
			return slices.ContainsFunc(cap.UnitsSince(two), func(u e2evideo.CapUnit) bool { return media.KeyFrame(u.Data) })
		})
		from := time.Now()
		time.Sleep(8 * time.Second)
		sizes := c.sizes(from.Add(time.Second))
		cam, vp8, _ := c.statsSince(from, time.Time{})
		units := cap.UnitsSince(from)
		rate := e2eRate(capTimes(units), from.Add(time.Second), from.Add(7*time.Second))
		t.Logf("two layers: key frame sizes %v, camera stats %+v, %d new processes, %.1f fps at the Capture", sizes, cam,
			vp8.Starts, rate)
		if len(sizes) == 0 || slices.ContainsFunc(sizes, func(s string) bool { return s != "640x480" }) || cam.Lost > 0 {
			t.Errorf("key frame sizes %v, %d holes given up; want 640x480 only (MEDIUM), none", sizes, cam.Lost)
		}
		if rate < 27 {
			t.Errorf("%.1f fps at the Capture, want the publisher's 30", rate)
		}
		e.checkPhoneShape(t, fromKey(units), 640, 480, "e2-two")
		pub2.Leave()
	})
	line := e.endCamera(t, c, key)
	if line["transcode_idr_late"] != 0.0 || line["transcode_failed"] != nil {
		t.Errorf("call over: transcode_idr_late %v, transcode_failed %v", line["transcode_idr_late"], line["transcode_failed"])
	}
}

// testCameraTwo (E5): a second camera that comes on changes nothing; when the first one
// mutes the second takes over at its key frame, with no off between; when it leaves too,
// our camera is off.
func (e *e2eEnv) testCameraTwo(t *testing.T) {
	c, key := e.startCamera(t, VideoCall)
	cap := &c.wa.capture
	a := e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "the first camera's units", 5*time.Second, func() bool { return len(cap.Units()) > 0 })
	joined := time.Now()
	b := e.publish(t, e2eCamera2, e2evideo.PublishOptions{})
	time.Sleep(3 * time.Second)
	_, _, sw := c.statsSince(joined, time.Time{})
	t.Logf("second camera on: subscribed %d times, %d switches, states %v", b.Subscriptions(), sw, cap.StatesSince(joined))
	if b.Subscriptions() != 0 || sw != 0 || len(cap.StatesSince(joined)) > 0 {
		t.Errorf("the second camera changed something: subscribed %d times, %d switches, states %v", b.Subscriptions(), sw,
			cap.StatesSince(joined))
	}
	before := len(cap.Units())
	muted := time.Now()
	a.SetMuted(true)
	time.Sleep(5 * time.Second)
	// The second camera's MEDIUM from 1.5 s after its first unit on, as in checkE1: the SFU
	// may start it on another layer.
	after := cap.UnitsSince(muted.Add(500 * time.Millisecond))
	if len(after) > 0 {
		after = cap.UnitsSince(after[0].At.Add(1500 * time.Millisecond))
	}
	matched, missing := e2evideo.Match(after, b.Writes(medium))
	gap, _ := e2eMaxGap(cap.UnitsSince(muted.Add(-time.Second)))
	_, vp8, sw := c.statsSince(muted, time.Time{})
	t.Logf("first muted: %d units before, %d from 1.5 s after the hand-over on (%d of the second camera's, %d not); the "+
		"longest gap %v; %d switches, %d new processes, states %v", before, len(after), len(matched), missing,
		gap.Round(time.Millisecond), sw, vp8.Starts, cap.StatesSince(muted))
	if len(after) < 40 || missing > 0 || sw != 1 || vp8.Starts != 0 || len(cap.StatesSince(muted)) > 0 {
		t.Errorf("the hand-over: %d units from 1.5 s after it on, %d not the second camera's, %d switches, %d new "+
			"processes, states %v; want ≥ 40, 0, 1, 0, none", len(after), missing, sw, vp8.Starts, cap.StatesSince(muted))
	}
	left := time.Now()
	b.Leave()
	var off time.Time
	e2evideo.Wait(t, "SetVideoActive(false)", 5*time.Second, func() bool {
		s := cap.StatesSince(left)
		if len(s) > 0 && !s[0].On {
			off = s[0].At
		}
		return !off.IsZero()
	})
	time.Sleep(2 * time.Second)
	late := cap.UnitsSince(off.Add(200 * time.Millisecond))
	t.Logf("second camera left: off %v after it, %d units after the off", off.Sub(left).Round(time.Millisecond), len(late))
	if len(late) > 0 || len(cap.StatesSince(left)) != 1 {
		t.Errorf("after the leave: %d units, states %v; want none, one off", len(late), cap.StatesSince(left))
	}
	line := e.endCamera(t, c, key)
	if line["mx_camera_switches"] != 1.0 || line["transcode_starts"] != 1.0 {
		t.Errorf("call over: mx_camera_switches %v, transcode_starts %v; want 1, 1", line["mx_camera_switches"],
			line["transcode_starts"])
	}
}

// testCameraBothWays (E7): the fake leg's Main clip turned (orientation 1) toward Matrix
// and the human's VP8 camera toward WhatsApp at once: one rotate process, one VP8 one,
// both pictures right, tones both ways.
func (e *e2eEnv) testCameraBothWays(t *testing.T) {
	c := e.startVideo(t, 60*time.Second, VideoCall)
	e.waitRing(t, c.start)
	url, token := e.sfuAs(t, "E2EVIEWER")
	viewer := e2evideo.JoinWatching(t, url, token, e.botIdentity(), e.log.With().Str("leg", "E2EVIEWER").Logger())
	lkt, dir := e.humanLKTest(t, "camera-both", 60*time.Second)
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	cap := &c.wa.capture
	c.wa.SetOrientation(1)
	c.wa.Start(false)
	e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "units at the viewer and the Capture", 5*time.Second, func() bool {
		return len(viewer.Units()) > 0 && len(cap.Units()) > 0
	})
	time.Sleep(8 * time.Second)
	rotated := viewer.Units()
	w, h, _ := media.VideoSize(rotated[0].Data)
	t.Logf("toward Matrix: %d units, the first %dx%d; toward WhatsApp: %d units", len(rotated), w, h, len(cap.Units()))
	if !media.KeyFrame(rotated[0].Data) || w != 212 || h != 320 || len(rotated) < 13*7 {
		t.Errorf("toward Matrix: %d units, the first %dx%d with NAL types %v; want ≥ 91, an IDR at 212x320",
			len(rotated), w, h, media.NALTypes(rotated[0].Data))
	}
	e.checkPhoneShape(t, cap.Units(), 640, 360, "e7")
	lkt.leave(t)
	out := c.wait(t, 15*time.Second)
	lkt.wait(t)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	e.checkTones(t, c, dir)
	line := c.callOver()
	t.Logf("call over: %v", line)
	if line["rotate_starts"] != 1.0 || line["transcode_starts"] != 1.0 || line["rotate_failed"] != nil ||
		line["transcode_failed"] != nil {
		t.Errorf("call over: rotate_starts %v, transcode_starts %v, rotate_failed %v, transcode_failed %v; want 1, 1, none",
			line["rotate_starts"], line["transcode_starts"], line["rotate_failed"], line["transcode_failed"])
	}
}

// testCameraNone (E8): a call that bridges no video (VideoNone, the setting voice)
// subscribes no camera: the publisher's track gets no subscriber, the Capture nothing,
// and WhatsApp is told once that the call takes no video.
func (e *e2eEnv) testCameraNone(t *testing.T) {
	pub := e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	c, key := e.startCamera(t, VideoNone)
	time.Sleep(5 * time.Second)
	cap := &c.wa.capture
	t.Logf("VideoNone: the camera subscribed %d times, %d units, states %v, %d refusals", pub.Subscriptions(),
		len(cap.Units()), cap.States(), c.wa.VideoRefusals())
	if pub.Subscriptions() != 0 || len(cap.Units()) > 0 || len(cap.States()) > 0 || c.wa.VideoRefusals() != 1 {
		t.Errorf("VideoNone: the camera subscribed %d times, %d units, states %v, %d refusals; want 0, 0, none, 1",
			pub.Subscriptions(), len(cap.Units()), cap.States(), c.wa.VideoRefusals())
	}
	if n := len(e.matrixLines("forwarding a Matrix camera", c.start)); n > 0 {
		t.Errorf("%d \"forwarding a Matrix camera\" lines", n)
	}
	line := e.endCamera(t, c, key)
	if _, ok := line["transcode_starts"]; ok {
		t.Errorf("call over has the camera's fields: %v", line)
	}
}

// testCameraOutbound (E9): a call the human starts with the video intent is dialled as a
// WhatsApp video call (D32); the camera is forwarded only from the accept on (Connect),
// so nothing is transcoded before it.
func (e *e2eEnv) testCameraOutbound(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second, Video: VideoCall}, nil)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	c.waitDial(t)
	cap := &c.wa.capture
	e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	time.Sleep(3 * time.Second)
	_, vp8, _ := c.statsSince(c.start, time.Time{})
	before := len(cap.Units())
	accepted := time.Now()
	c.wa.accept()
	e2evideo.Wait(t, "units after the accept", 3*time.Second, func() bool { return len(cap.Units()) > 0 })
	u := cap.Units()[0]
	time.Sleep(3 * time.Second)
	_, after, _ := c.statsSince(accepted, time.Time{})
	c.mu.Lock()
	dialled := slices.Clone(c.dialled)
	c.mu.Unlock()
	t.Logf("before the accept: %d units, %d processes; the first unit %v after the accept, NAL types %v; after it %d "+
		"processes; the Dialer's video %v", before, vp8.Starts, u.At.Sub(accepted).Round(time.Millisecond),
		media.NALTypes(u.Data), after.Starts, dialled)
	if before > 0 || vp8.Starts != 0 || after.Starts != 1 || !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("before the accept %d units and %d processes, after it %d processes, the first unit's NAL types %v; "+
			"want 0, 0, 1, SPS+PPS+IDR", before, vp8.Starts, after.Starts, media.NALTypes(u.Data))
	}
	if !slices.Equal(dialled, []bool{true}) {
		t.Errorf("the Dialer's video %v, want one video dial (D32)", dialled)
	}
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	c.checkDials(t, 1)
	e.checkLeft(t)
}

// testCameraNoFFmpeg (E10): without ffmpeg on PATH the VP8 stage fails at the camera's
// first key frame: one Error, no units, our camera off at the leg, and the audio as ever.
func (e *e2eEnv) testCameraNoFFmpeg(t *testing.T) {
	e2evideo.Clips(t, e2evideo.CameraLayers) // the publisher's clips need ffmpeg
	t.Setenv("PATH", t.TempDir())
	c := e.startVideo(t, 60*time.Second, VideoCall)
	e.waitRing(t, c.start)
	lkt, dir := e.humanLKTest(t, "camera-noffmpeg", 25*time.Second)
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	cap := &c.wa.capture
	e2evideo.Wait(t, "SetVideoActive(false)", 5*time.Second, func() bool { return len(cap.States()) > 0 })
	time.Sleep(3 * time.Second)
	errs := e.matrixLines(e2eFailedLine, c.start)
	t.Logf("no ffmpeg: %d Error lines (%v), %d units, states %v", len(errs), errs, len(cap.Units()), cap.States())
	if len(errs) != 1 || errs[0]["level"] != "error" || len(cap.Units()) > 0 ||
		!slices.EqualFunc(cap.States(), []bool{false}, func(s e2evideo.State, on bool) bool { return s.On == on }) {
		t.Errorf("no ffmpeg: %d Error lines, %d units, states %v; want 1, 0, one off", len(errs), len(cap.Units()), cap.States())
	}
	lkt.wait(t)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	e.checkTones(t, c, dir)
	if line := c.callOver(); line["transcode_failed"] != true || line["transcode_starts"] != 0.0 {
		t.Errorf("call over: transcode_failed %v, transcode_starts %v; want true, 0", line["transcode_failed"],
			line["transcode_starts"])
	}
}

// e2eBlock is the analysis block of e2eSilent: whole periods of both tones.
const e2eBlock = 100 * time.Millisecond

// e2eSilent is the longest run without hz in x (blocks of 100 ms below 0.1), and whether
// the last second carries it.
func e2eSilent(x []float32, hz int) (longest time.Duration, endsWith bool) {
	n := media.Samples(e2eBlock)
	run := 0
	var present []bool
	for i := 0; i+n <= len(x); i += n {
		ok := e2eGoertzel(x[i:i+n], hz) >= 0.1
		present = append(present, ok)
		if ok {
			run = 0
		} else {
			run++
			longest = max(longest, time.Duration(run)*e2eBlock)
		}
	}
	tail := present[max(0, len(present)-10):]
	return longest, len(tail) == 10 && !slices.Contains(tail, false)
}

// testCameraReconnect (E11): Simulate(NodeFailure) on the bot's LiveKit room mid-call:
// the SDK restarts without OnRestarting and pkg/lk re-asserts its subscriptions (D35).
// The restart happened (a reconnect counted, the re-assert logged, and the bot's
// microphone republished: lk-test records it as a second track; a resume keeps the
// track). The audio both ways and the camera are back within 5 s, our camera state is
// never touched meanwhile, at most one PLI goes out, and the VP8 stage keeps its process.
func (e *e2eEnv) testCameraReconnect(t *testing.T) {
	c := e.startVideo(t, 60*time.Second, VideoCall)
	e.waitRing(t, c.start)
	lkt, dir := e.humanLKTest(t, "camera-reconnect", 40*time.Second)
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	cap := &c.wa.capture
	e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "units", 5*time.Second, func() bool { return len(cap.Units()) > 0 })
	time.Sleep(5 * time.Second)
	trigger := time.Now()
	c.matrixCall().lk.(*lk.Room).Simulate(lksdk.SimulateNodeFailure)
	time.Sleep(10 * time.Second)
	gap, back := e2eMaxGap(cap.UnitsSince(trigger.Add(-time.Second)))
	cam, vp8, _ := c.statsSince(trigger, time.Time{})
	t.Logf("after the trigger: the longest gap at the Capture %v, back %v after the trigger; states %v; %d PLIs, "+
		"%d new processes; camera stats %+v", gap.Round(time.Millisecond), back.Sub(trigger).Round(time.Millisecond),
		cap.StatesSince(trigger), cam.PLIs, vp8.Starts, cam)
	if gap > 5*time.Second || len(cap.UnitsSince(trigger.Add(5*time.Second))) < 50 {
		t.Errorf("video: a gap of %v, %d units from 5 s after the trigger on; want ≤ 5 s, ≥ 50", gap,
			len(cap.UnitsSince(trigger.Add(5*time.Second))))
	}
	if len(cap.StatesSince(trigger)) > 0 || cam.PLIs > 1 || vp8.Starts != 0 || vp8.Failed {
		t.Errorf("states %v, %d PLIs, %d new processes, failed %v; want none, ≤ 1, 0, false", cap.StatesSince(trigger),
			cam.PLIs, vp8.Starts, vp8.Failed)
	}
	lkt.leave(t)
	out := c.wait(t, 15*time.Second)
	lkt.wait(t)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e.checkLeft(t)
	// The human's audio at the fake leg, which records from the answer on in real time.
	heard := c.wa.recorded()
	at := min(media.Samples(trigger.Sub(out.Answered)), len(heard))
	silent, ends := e2eSilent(heard[at:], e2eHumanHz)
	t.Logf("the human's audio at the fake leg after the trigger: longest gap %v, back at the end %v", silent, ends)
	if silent > 5*time.Second || !ends {
		t.Errorf("the human's audio at the fake leg: a gap of %v after the trigger, back at the end %v; want ≤ 5 s, true",
			silent, ends)
	}
	// The bot's audio at lk-test: one recording per track it got (the bot republishes
	// its microphone after the restart).
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	reconnects := c.reconnectsSince(trigger)
	reasserted := len(e.matrixLines("subscriptions re-asserted", trigger))
	t.Logf("the restart: %d reconnects, %d re-asserts, %d recordings at lk-test", reconnects, reasserted, len(files))
	if reconnects < 1 || reasserted < 1 || len(files) < 2 {
		t.Errorf("the restart: %d reconnects, %d re-asserts, %d recordings at lk-test; want ≥ 1, ≥ 1, ≥ 2 (the "+
			"microphone republished: no SDK restart, so D35 untested)", reconnects, reasserted, len(files))
	}
	var gaps []string
	for i, f := range files {
		rec, err := media.ReadWAVFile(f)
		if err != nil {
			t.Fatal(err)
		}
		silent, ends := e2eSilent(e2eTrim(rec, 2*time.Second, 500*time.Millisecond), e2eCallerHz)
		gaps = append(gaps, fmt.Sprintf("%s %.1f s: gap %v, ends with the tone %v", filepath.Base(f),
			media.Duration(len(rec)).Seconds(), silent, ends))
		if i == len(files)-1 && (silent > 5*time.Second || !ends) {
			t.Errorf("the bot's audio at lk-test (%s): a gap of %v, back at the end %v", filepath.Base(f), silent, ends)
		}
	}
	t.Logf("lk-test's recordings: %s", strings.Join(gaps, "; "))
	if line := c.callOver(); line["transcode_starts"] != 1.0 {
		t.Errorf("call over: transcode_starts %v, want 1 (the process kept)", line["transcode_starts"])
	}
}

// testCameraMemberResent (E12): the human's membership re-sent mid-call with the intent
// "video", then "audio" (Element Call's camera toggle): no hangup, no second answer, no
// second call; the camera flows on.
func (e *e2eEnv) testCameraMemberResent(t *testing.T) {
	c, key := e.startCamera(t, VideoCall)
	cap := &c.wa.capture
	e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "units", 5*time.Second, func() bool { return len(cap.Units()) > 0 })
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	resent := time.Now()
	for _, intent := range []rtc.Intent{rtc.IntentVideo, rtc.IntentAudio} {
		time.Sleep(2 * time.Second)
		if _, err := e.human.SendStateEvent(t.Context(), e.room, rtc.CallMemberEventType, key,
			rtc.MemberContent(e.human.UserID, "E2ERAW", svc, e.room, intent)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(3 * time.Second)
	select {
	case out := <-c.out:
		c.out <- out
		t.Fatalf("the call ended at the re-sent membership: %s (%s)", out.Result, out.Reason)
	default:
	}
	gap, _ := e2eMaxGap(cap.UnitsSince(resent))
	t.Logf("membership re-sent twice: WhatsApp leg calls %q, the longest gap at the Capture %v, states %v",
		c.wa.calls(), gap.Round(time.Millisecond), cap.StatesSince(resent))
	if !slices.Equal(c.wa.calls(), []string{"answer"}) || gap > 500*time.Millisecond || len(cap.StatesSince(resent)) > 0 {
		t.Errorf("WhatsApp leg calls %q, a gap of %v, states %v; want one answer, ≤ 500 ms, none", c.wa.calls(), gap,
			cap.StatesSince(resent))
	}
	e.endCamera(t, c, key)
	e2eCalls(t, c.wa.calls(), "answer", "hangup everyone left the Matrix call")
}

// testCameraPublishedMuted (E13): a camera published muted before the call (its first
// subscription would get padding only) turns nothing on and is not forwarded; unmuted it
// is; unpublished, our camera goes off, and the SFU's six 8×8 key frames reach the bot
// (dropped by pkg/lk's minimum size, else the filter is not tested) and start no process.
func (e *e2eEnv) testCameraPublishedMuted(t *testing.T) {
	pub := e.publish(t, e2eCamera, e2evideo.PublishOptions{Muted: true})
	c, key := e.startCamera(t, VideoCall)
	cap := &c.wa.capture
	time.Sleep(4 * time.Second)
	t.Logf("published muted: subscribed %d times, %d units, states %v, %d forwarding lines", pub.Subscriptions(),
		len(cap.Units()), cap.States(), len(e.matrixLines("forwarding a Matrix camera", c.start)))
	if pub.Subscriptions() != 0 || len(cap.Units()) > 0 || len(cap.States()) > 0 ||
		len(e.matrixLines("forwarding a Matrix camera", c.start)) > 0 {
		t.Errorf("published muted: subscribed %d times, %d units, states %v; want 0, 0, none (CC1)", pub.Subscriptions(),
			len(cap.Units()), cap.States())
	}
	unmuted := time.Now()
	pub.SetMuted(false)
	e2evideo.Wait(t, "units after the unmute", 3*time.Second, func() bool { return len(cap.Units()) > 0 })
	u := cap.Units()[0]
	t.Logf("unmuted: the first unit %v after it, NAL types %v", u.At.Sub(unmuted).Round(time.Millisecond), media.NALTypes(u.Data))
	if !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("the first unit's NAL types %v, want SPS, PPS, IDR", media.NALTypes(u.Data))
	}
	time.Sleep(3 * time.Second)
	gone := time.Now()
	pub.Unpublish(t)
	var off time.Time
	e2evideo.Wait(t, "SetVideoActive(false)", 3*time.Second, func() bool {
		s := cap.StatesSince(gone)
		if len(s) > 0 && !s[0].On {
			off = s[0].At
		}
		return !off.IsZero()
	})
	time.Sleep(3 * time.Second)
	cam, vp8, _ := c.statsSince(gone, time.Time{})
	late := len(cap.UnitsSince(off.Add(200 * time.Millisecond)))
	t.Logf("unpublished: off %v after it, %d units after the off, %d new processes, camera stats %+v",
		off.Sub(gone).Round(time.Millisecond), late, vp8.Starts, cam)
	if cam.Dropped < 6 {
		t.Errorf("after the unpublish: %d frames dropped, want the SFU's six 8x8 key frames (none came: the "+
			"minimum size untested)", cam.Dropped)
	}
	if late > 0 || vp8.Starts != 0 || slices.ContainsFunc(c.sizes(gone), func(s string) bool { return s != "640x360" }) {
		t.Errorf("after the unpublish: %d units, %d new processes, sizes %v; want none, none, 640x360 only", late,
			vp8.Starts, c.sizes(gone))
	}
	line := e.endCamera(t, c, key)
	if line["transcode_starts"] != 1.0 || line["mx_camera_size"] != "640x360" || len(cap.States()) != 1 {
		t.Errorf("call over: transcode_starts %v, mx_camera_size %v; states %v; want 1, 640x360, one off",
			line["transcode_starts"], line["mx_camera_size"], cap.States())
	}
}

// testCameraLeftRinging (E15): an incoming call the human's camera reaches while it
// rings (forwarded before the answer, by design: the leg's pre-answer gate drops it), then
// answered on another device: WhatsApp ends it unanswered, the call is left (D7) and
// Disconnect unwires the camera too: no unit reaches the ringing leg after it.
func (e *e2eEnv) testCameraLeftRinging(t *testing.T) {
	e.publish(t, e2eCamera, e2evideo.PublishOptions{})
	c := e.startVideo(t, 60*time.Second, VideoCall)
	e.waitRing(t, c.start)
	cap := &c.wa.capture
	e2evideo.Wait(t, "units while it rings", 10*time.Second, func() bool { return len(cap.Units()) > 0 })
	time.Sleep(2 * time.Second)
	c.wa.end(AnsweredElsewhere)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "whatsapp: "+AnsweredElsewhere)
	e2eCalls(t, c.wa.calls(), "play nil")
	unwired := c.wa.unwiredAt()
	time.Sleep(2 * time.Second)
	late := cap.UnitsSince(unwired.Add(20 * time.Millisecond))
	t.Logf("left ringing: %d units before the leave, %d after it, states %v", len(cap.Units())-len(late), len(late), cap.States())
	if len(late) > 0 || len(cap.Units()) == 0 {
		t.Errorf("%d units after the leave unwired the leg (of %d)", len(late), len(cap.Units()))
	}
	e.checkLeft(t)
}
