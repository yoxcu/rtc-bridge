//go:build e2e

package bridge_test

// The local end-to-end of sg6-plan step 9: Signal calls with both cameras, as sig-test
// -bridge -video runs them, over signal_e2e_test.go's harness. The Signal peer's camera is an
// e2evideo.Source of VP8 at 15 fps, and what the leg sends it goes to an e2evideo.Capture. An
// incoming call is a scripted sigtest.Call; an outgoing one goes over sigtest.Net (real
// pkg/sig on both sides). In Matrix, bob's camera is e2evideo's Publisher (Element Call's
// layers), and a viewer watches the bot's. Run by
// /home/vscode/.cache/m0-local/tests/sg6/e2e.sh (-run TestSignalVideoE2E, which no other
// suite's -run matches).

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg/sigtest"
)

func TestSignalVideoE2E(t *testing.T) {
	s := &sigE2E{bridge.NewE2E(t, "sg6")}

	// Each scenario starts from an empty call; they run in this order.
	t.Run("1 incoming video call, both cameras off and on, audio both ways", s.testVideoIn)
	t.Run("2 outgoing call, both cameras off and on, audio both ways", s.testVideoOut)
	t.Run("3 incoming voice call, the cameras come on later", s.testVideoLater)
	t.Run("4 the Signal picture upright, turned, upright", s.testVideoTurned)
	t.Run("5 two Matrix cameras, the hand-over", s.testVideoHandOver)
	t.Run("6 no video (sig-test without -video)", s.testVideoNone)
	t.Run("7 the Matrix camera's layer follows the peer's limit", s.testVideoLimit)
	t.Run("8 outgoing video call (!call video)", s.testVideoDialled)
}

const (
	sigCamW, sigCamH = 320, 180
	sigMedium        = livekit.VideoQuality_MEDIUM
)

// sigCams are a call's Signal side of the video: the peer's camera, and what it got of ours.
type sigCams struct {
	src *e2evideo.Source
	cap e2evideo.Capture
}

func newSigCams(t *testing.T) *sigCams {
	t.Helper()
	c := &sigCams{src: e2evideo.NewCodecSource(media.VP8, e2evideo.VP8Clip(t, sigCamW, sigCamH, e2evideo.FPS, 300))}
	t.Cleanup(c.src.Close)
	return c
}

// peerCamera is a Source's sink: the peer's own calls.
type peerCamera struct {
	frame func(media.VideoFrame)
	state func(on bool)
}

func (p peerCamera) WriteVideo(f media.VideoFrame) { p.frame(f) }
func (p peerCamera) SetVideoActive(on bool)        { p.state(on) }

// on turns the peer's camera on, and off off: a real client's sends nothing while off.
func (c *sigCams) on() {
	c.src.SetActive(true)
	c.src.Start(false)
}

func (c *sigCams) off() {
	c.src.SetActive(false)
	c.src.Pause()
}

// camCall is a sigtest.Call whose caller has cams.
type camCall struct {
	*sigtest.Call
	cams *sigCams
}

func (c *camCall) RequestKeyframe() {
	c.Call.RequestKeyframe()
	c.cams.src.RequestKeyframe()
}

func (c *camCall) SendVideo(f media.VideoFrame) error {
	err := c.Call.SendVideo(f)
	if err == nil {
		c.cams.cap.WriteVideo(f)
	}
	return err
}

func (c *camCall) SetCamera(on bool) error {
	err := c.Call.SetCamera(on)
	if err == nil {
		c.cams.cap.SetVideoActive(on)
	}
	return err
}

// startCams runs an incoming call in mode, once nobody is in the call.
func (s *sigE2E) startCams(t *testing.T, mode bridge.VideoMode) (*sigRun, *sigCams) {
	t.Helper()
	cams, call := newSigCams(t), sigtest.New(sigtest.Options{})
	cams.src.SendVideoTo(peerCamera{call.PeerFrame, call.PeerCamera})
	cams.cap.VideoIn(call.PeerKeyRequest)
	s.x.WaitEmpty(t)
	r := s.startCall(t, call, &camCall{call, cams}, sigRing, mode)
	if mode != bridge.VideoNone {
		r.CameraOf(cams.src)
	}
	return r, cams
}

// dialCams runs an outgoing call in mode (VideoBridged: a voice call that bridges the cameras,
// as !call's; VideoCall: !call video's) to a callee whose device 1 accepts sigAcceptAfter its
// proceed while 3 rings.
func (s *sigE2E) dialCams(t *testing.T, mode bridge.VideoMode) (*sigOut, *sigCams) {
	t.Helper()
	cams := newSigCams(t)
	r := s.dialMode(t, sigtest.NetOptions{Devices: map[sig.DeviceID]sigtest.Script{
		1: {Do: sigtest.Accept, After: sigAcceptAfter}, 3: {Do: sigtest.Ring}}}, sigleg.Network.DialTimeout, mode)
	r.CameraOf(cams.src)
	return r, cams
}

// connect wires cams to device 1's call, before its accept, so nothing of ours is missed.
func (c *sigCams) connect(t *testing.T, r *sigOut) *sig.Call {
	t.Helper()
	e2evideo.Wait(t, "device 1's call", sigWait, func() bool { return r.net.Device(1).Call() != nil })
	peer := r.net.Device(1).Call()
	c.cap.VideoIn(peer.RequestKeyframe)
	peer.SetVideo(sig.VideoHandler{Frame: c.cap.WriteVideo, Camera: c.cap.SetVideoActive, KeyRequest: c.src.RequestKeyframe})
	c.src.SendVideoTo(peerCamera{
		frame: func(f media.VideoFrame) { _ = peer.SendVideo(f) }, // fails once the call is over
		state: func(on bool) {
			if err := peer.SetCamera(on); err != nil {
				t.Errorf("the peer's SetCamera(%v): %v", on, err)
			}
		},
	})
	return peer
}

// videoDir is an empty directory for a scenario's recordings.
func (s *sigE2E) videoDir(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(s.x.Workdir(), name)
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// checkDecodes checks that ffmpeg decodes every one of units, from a key frame on.
func checkDecodes(t *testing.T, what string, units []e2evideo.Unit, path string) {
	t.Helper()
	if len(units) == 0 || !units[0].Key() {
		t.Errorf("%s: %d units, want a key frame first", what, len(units))
		return
	}
	frames, errs := e2evideo.Decode(t, units, path)
	t.Logf("%s: %d units decode to %d frames (%s)", what, len(units), frames, path)
	if errs != "" || frames != len(units) {
		t.Errorf("%s: ffmpeg decoded %d frames of %d units; errors: %s", what, frames, len(units), errs)
	}
}

// checkToMatrix watches the peer's camera at the viewer for 10 s: the bot's VP8 CAMERA track,
// a key frame first, ≥ 13 fps, the sender's RTP deltas, and the peer's frames byte for byte.
func (s *sigE2E) checkToMatrix(t *testing.T, viewer *e2evideo.Subscriber, cams *sigCams) {
	t.Helper()
	e2evideo.Wait(t, "the Signal camera at the viewer", 5*time.Second, func() bool { return len(viewer.Units()) > 0 })
	tr, identity, subscribed := viewer.Camera()
	if codec := tr.Codec().MimeType; !strings.EqualFold(codec, "video/VP8") || identity != s.x.BotIdentity() {
		t.Errorf("the camera is %s's in %s, want the bot's in VP8", identity, codec)
	}
	u0 := viewer.Units()[0]
	if w, h := u0.Size(); !u0.Key() || w != sigCamW || h != sigCamH || u0.At.Sub(subscribed) > 1500*time.Millisecond {
		t.Errorf("first unit: key %v, %dx%d, %v after the subscription; want a key frame of %dx%d within 1.5 s", u0.Key(),
			w, h, u0.At.Sub(subscribed).Round(time.Millisecond), sigCamW, sigCamH)
	}
	time.Sleep(time.Until(u0.At.Add(10500 * time.Millisecond)))
	units := slices.DeleteFunc(viewer.Units(), func(u e2evideo.Unit) bool { return u.At.Sub(u0.At) >= 10*time.Second })
	t.Logf("Signal camera at the viewer: %d units in 10 s, the first %v after the subscription", len(units),
		u0.At.Sub(subscribed).Round(time.Millisecond))
	if len(units) < 130 {
		t.Errorf("%d units in 10 s, want ≥ 130 (13 fps)", len(units))
	}
	for i := 1; i < len(units); i++ {
		if d := units[i].RTP - units[i-1].RTP; d != e2evideo.RTPStep {
			t.Errorf("RTP delta %d between units %d and %d, want %d", d, i-1, i, e2evideo.RTPStep)
			break
		}
	}
	s.x.CheckPassThrough(t, viewer, cams.src)
}

// checkToSignal checks what the peer got of bob's camera so far: told on once, before a key
// frame, then the publisher's frames byte for byte (no transcoder), MEDIUM after the first
// second and at the publisher's rate, each with its RTP time.
func checkToSignal(t *testing.T, r *sigRun, cams *sigCams, pub *e2evideo.Publisher) {
	t.Helper()
	units := cams.cap.Units()
	if len(units) == 0 {
		t.Error("the peer got no frame of bob's camera")
		return
	}
	first := units[0].At
	if st := cams.cap.States(); len(st) != 1 || !st[0].On || st[0].At.After(first) || !units[0].Key() {
		t.Errorf("our camera's states %v, the first unit at %v a key frame: %v; want on once, before a key frame", st, first,
			units[0].Key())
	}
	theirs := map[string]bool{}
	for _, l := range e2evideo.CameraLayers {
		for _, f := range e2evideo.VP8Clip(t, l.Width, l.Height, l.FPS, l.Kbps) {
			theirs[string(f)] = true
		}
	}
	if i := slices.IndexFunc(units, func(u e2evideo.CapUnit) bool { return !theirs[string(u.Data)] }); i >= 0 {
		t.Errorf("unit %d of %d is no frame bob's camera wrote", i, len(units))
	}
	if sizes := r.SizesSince(first.Add(1500 * time.Millisecond)); len(sizes) == 0 ||
		slices.ContainsFunc(sizes, func(s string) bool { return s != "640x360" }) {
		t.Errorf("key frame sizes at the bot %v, want 640x360 only (MEDIUM)", sizes)
	}
	from, to := first.Add(2*time.Second), units[len(units)-1].At
	writes := pub.Writes(sigMedium)
	var got, want []time.Time
	for _, u := range units {
		got = append(got, u.At)
	}
	for _, w := range writes {
		want = append(want, w.At)
	}
	g, w := bridge.E2ERate(got, from, to), bridge.E2ERate(want, from, to)
	later := slices.DeleteFunc(units, func(u e2evideo.CapUnit) bool { return u.At.Before(from) })
	matched, missing := e2evideo.Match(later, writes)
	var delays []time.Duration
	for _, m := range matched {
		delays = append(delays, m.At.Sub(m.From.At))
	}
	slices.Sort(delays)
	if len(delays) == 0 || missing > 0 {
		t.Errorf("%d of %d units have no RTP time of the publisher's", missing, len(later))
		return
	}
	med := delays[len(delays)/2]
	t.Logf("bob's camera at the peer: %d units, %.1f fps of the publisher's %.1f, publisher → peer median %v, max %v",
		len(units), g, w, med.Round(time.Millisecond), delays[len(delays)-1].Round(time.Millisecond))
	if g < 0.9*w || g > 1.1*w || med > 300*time.Millisecond {
		t.Errorf("%.1f fps of %.1f, median %v; want within 10 %% and ≤ 300 ms", g, w, med)
	}
}

// intoGOP waits until 1.3 s after last, the latest key frame (a GOP is 3 s in each camera's
// clip), so a key frame soon after it answers a request.
func intoGOP(t *testing.T, last func() time.Time) {
	t.Helper()
	e2evideo.Wait(t, "1.3 s into a GOP", 10*time.Second, func() bool {
		d := time.Since(last())
		return d >= 1300*time.Millisecond && d < 1400*time.Millisecond
	})
}

func firstKey(units []e2evideo.Unit) (e2evideo.Unit, bool) {
	i := slices.IndexFunc(units, e2evideo.Unit.Key)
	if i < 0 {
		return e2evideo.Unit{}, false
	}
	return units[i], true
}

// checkKeyRequests: a viewer's PLI reaches the peer's camera and the peer's reaches bob's;
// each is answered with a key frame mid-GOP.
func checkKeyRequests(t *testing.T, viewer *e2evideo.Subscriber, cams *sigCams, pub *e2evideo.Publisher) {
	t.Helper()
	intoGOP(t, cams.src.LastKey)
	asked := time.Now()
	viewer.PLI(t)
	var u e2evideo.Unit
	e2evideo.Wait(t, "the peer's key frame for the viewer's PLI", time.Second, func() (ok bool) {
		u, ok = firstKey(viewer.UnitsSince(asked))
		return ok
	})
	t.Logf("viewer's PLI: %d requests at the peer, its key frame %v after it", len(cams.src.RequestsSince(asked)),
		u.At.Sub(asked).Round(time.Millisecond))
	if w, ok := cams.src.WriteOf(u.Data, u.At); !ok || !w.Answer {
		t.Errorf("the key frame after the viewer's PLI is no answer to a request: %+v", w)
	}

	intoGOP(t, func() time.Time {
		for _, u := range slices.Backward(cams.cap.Units()) {
			if u.Key() {
				return u.At
			}
		}
		return time.Time{}
	})
	plis := pub.PLIs(sigMedium)
	asked = time.Now()
	cams.cap.Ask()
	// The SFU passes at most one PLI a second on.
	e2evideo.Wait(t, "bob's key frame for the peer's request", 1500*time.Millisecond, func() (ok bool) {
		u, ok = firstKey(e2evideo.Plain(cams.cap.UnitsSince(asked)))
		return ok
	})
	t.Logf("the peer's request: PLIs at bob's camera %d → %d, its key frame %v after it", plis, pub.PLIs(sigMedium),
		u.At.Sub(asked).Round(time.Millisecond))
	if pub.PLIs(sigMedium) == plis {
		t.Error("no PLI reached bob's camera for the peer's request")
	}
}

// checkOffOn turns each camera off and on again: the track muted within a second and unmuted
// at a key frame; the peer told off within a second, and on with a key frame.
func (s *sigE2E) checkOffOn(t *testing.T, viewer *e2evideo.Subscriber, cams *sigCams, pub *e2evideo.Publisher) {
	t.Helper()
	off := time.Now()
	cams.off()
	muted := s.x.VideoEvent(t, viewer, "muted", off, time.Second)
	time.Sleep(2 * time.Second)
	if n := len(viewer.UnitsSince(muted.Add(200 * time.Millisecond))); n > 0 {
		t.Errorf("%d units at the viewer while the Signal camera was off", n)
	}
	on := time.Now()
	cams.on()
	unmuted := s.x.VideoEvent(t, viewer, "unmuted", on, 1500*time.Millisecond)
	e2evideo.Wait(t, "the Signal camera again", 1500*time.Millisecond, func() bool { return len(viewer.UnitsSince(on)) > 0 })
	if !viewer.UnitsSince(on)[0].Key() {
		t.Error("the first unit after the Signal camera came on is no key frame")
	}
	t.Logf("Signal camera: muted at the viewer %v after its off, unmuted %v after its on", muted.Sub(off).Round(time.Millisecond),
		unmuted.Sub(on).Round(time.Millisecond))

	off = time.Now()
	pub.SetMuted(true)
	state := func(since time.Time, on bool, timeout time.Duration) e2evideo.State {
		var st []e2evideo.State
		e2evideo.Wait(t, "our camera's state at the peer", timeout, func() bool {
			st = cams.cap.StatesSince(since)
			return len(st) > 0
		})
		if st[0].On != on {
			t.Errorf("the peer was told that our camera is on: %v, want %v", st[0].On, on)
		}
		return st[0]
	}
	told := state(off, false, time.Second)
	time.Sleep(2 * time.Second)
	if n := len(cams.cap.UnitsSince(told.At.Add(200 * time.Millisecond))); n > 0 {
		t.Errorf("%d units at the peer while bob's camera was off", n)
	}
	on = time.Now()
	pub.SetMuted(false)
	back := state(on, true, 3*time.Second)
	e2evideo.Wait(t, "bob's camera again", time.Second, func() bool { return len(cams.cap.UnitsSince(on)) > 0 })
	if !cams.cap.UnitsSince(on)[0].Key() {
		t.Error("the first unit after bob's camera came on is no key frame")
	}
	t.Logf("bob's camera: the peer told off %v after its mute, on %v after its unmute", told.At.Sub(off).Round(time.Millisecond),
		back.At.Sub(on).Round(time.Millisecond))
}

// checkVideoOver checks the call over line: both cameras counted, and nothing transcoded.
func checkVideoOver(t *testing.T, r *sigRun) {
	t.Helper()
	line := r.Line("call over")
	t.Logf("call over: %v", line)
	positive := func(key string) {
		if n, _ := line[key].(float64); n <= 0 {
			t.Errorf("call over: %s %v, want > 0", key, line[key])
		}
	}
	for _, key := range []string{"video_frames", "video_key_frames", "lk_video_frames", "tx_video_taken", "mx_camera_frames", "camera_on"} {
		positive(key)
	}
	for _, key := range []string{"tx_video_errors", "transcode_frames", "transcode_starts", "camera_upgrade_sent"} {
		if line[key] != 0.0 {
			t.Errorf("call over: %s %v, want 0", key, line[key])
		}
	}
	if line["lk_camera_subscribed"] != true {
		t.Errorf("call over: lk_camera_subscribed %v", line["lk_camera_subscribed"])
	}
}

// 1: a video offer rings as a video call. Both cameras run from before the answer; the
// checks of both ways, key frame requests, off and on; bob's lk-test (660 Hz) hears 440 Hz.
func (s *sigE2E) testVideoIn(t *testing.T) {
	r, cams := s.startCams(t, bridge.IncomingVideo(true))
	cams.on()
	s.ring(t, r, sigRing)
	s.x.CheckIntent(t, bridge.VideoCall)
	viewer := s.x.View(t)
	pub := s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	lkt, dir := s.x.LKTest(t, "sg6-in", 90*time.Second)
	waitSent(t, r.call, "accept", 20*time.Second)
	s.checkToMatrix(t, viewer, cams)
	checkToSignal(t, r, cams, pub)
	checkKeyRequests(t, viewer, cams, pub)
	s.checkOffOn(t, viewer, cams, pub)
	time.Sleep(2 * time.Second)
	in, out := viewer.Units(), e2evideo.Plain(cams.cap.Units())
	lkt.Leave(t)
	o := s.wait(t, r, 15*time.Second)
	lkt.Wait(t)

	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	s.notices(t, r, sigEnded(o))
	checkDecodes(t, "Signal → Matrix", in, filepath.Join(dir, "viewer.ivf"))
	checkDecodes(t, "Matrix → Signal", out, filepath.Join(dir, "peer.ivf"))
	bridge.E2ETone(t, "fake Signal call (what the caller hears)", bridge.E2ETrim(r.call.Recorded(), 3*time.Second, time.Second),
		bridge.E2EHumanHz, bridge.E2ECallerHz)
	bridge.E2ETone(t, "lk-test recording (what the human hears)", bridge.E2ETrim(botRecording(t, dir), 2*time.Second, time.Second),
		bridge.E2ECallerHz, bridge.E2EHumanHz)
	checkVideoOver(t, r)
}

// 2: a !call, dialled as a voice call, over real endpoints: bob's camera is on before the
// callee accepts, and nothing of it goes out until then; then as 1.
func (s *sigE2E) testVideoOut(t *testing.T) {
	r, cams := s.dialCams(t, bridge.VideoBridged)
	s.ring(t, r.sigRun, sigRing)
	s.x.CheckIntent(t, bridge.VideoBridged)
	viewer := s.x.View(t)
	pub := s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	lkt, dir := s.x.LKTest(t, "sg6-out", 90*time.Second)
	r.WaitDial(t)
	peer := cams.connect(t, r)
	r.callee.waitAccepted(t, 1)
	if peer.Video() {
		t.Error("a video offer, want a voice call's")
	}
	cams.on()
	s.checkToMatrix(t, viewer, cams)
	checkToSignal(t, r.sigRun, cams, pub)
	if at := cams.cap.Units()[0].At; at.Before(peer.Info().Accepted) {
		t.Errorf("bob's camera reached the callee at %v, before its accept at %v", at, peer.Info().Accepted)
	}
	checkKeyRequests(t, viewer, cams, pub)
	s.checkOffOn(t, viewer, cams, pub)
	time.Sleep(2 * time.Second)
	in, out := viewer.Units(), e2evideo.Plain(cams.cap.Units())
	lkt.Leave(t)
	o := s.wait(t, r.sigRun, 15*time.Second)
	lkt.Wait(t)

	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	r.checkOurs(t, sig.EndLocal, 0, true)
	s.outNotices(t, r, sigOutEnded(o))
	checkDecodes(t, "Signal → Matrix", in, filepath.Join(dir, "viewer.ivf"))
	checkDecodes(t, "Matrix → Signal", out, filepath.Join(dir, "peer.ivf"))
	bridge.E2ETone(t, "device 1 (what the callee hears)", bridge.E2ETrim(r.net.Device(1).Recorded(), 2*time.Second, time.Second),
		bridge.E2EHumanHz, bridge.E2ECallerHz)
	rec := botRecording(t, dir)
	if at := bridge.E2ERingbackThenCallee(t, rec); at > 0 {
		bridge.E2ETone(t, "lk-test recording after the accept (what the human hears)",
			bridge.E2ETrim(rec[media.Samples(at):], time.Second, time.Second), bridge.E2ECallerHz, bridge.E2EHumanHz)
	}
	checkVideoOver(t, r.sigRun)
}

// 3: a voice offer rings as a voice call; 3 s after the answer neither side has seen a
// camera. Then both come on, and the membership's intent stays a voice call's.
func (s *sigE2E) testVideoLater(t *testing.T) {
	r, cams := s.startCams(t, bridge.IncomingVideo(false))
	s.ring(t, r, sigRing)
	key := s.x.RawJoin(t)
	viewer := s.x.View(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	time.Sleep(3 * time.Second)
	s.x.CheckVoiceOnly(t, viewer)
	if st, n := cams.cap.States(), len(cams.cap.Units()); len(st) > 0 || n > 0 {
		t.Errorf("before bob's camera: states %v, %d units at the peer; want none", st, n)
	}
	cams.on()
	pub := s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	s.checkToMatrix(t, viewer, cams)
	checkToSignal(t, r, cams, pub)
	s.x.CheckIntent(t, bridge.VideoBridged)
	s.x.RawLeave(t, key)
	o := s.wait(t, r, 15*time.Second)

	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	s.notices(t, r, sigEnded(o))
	checkVideoOver(t, r)
}

// 4: the peer's frames carry no turn, then a quarter turn, then none: the viewer gets the
// peer's bytes, then ffmpeg's upright VP8 from a key frame on, then the peer's bytes again,
// and the whole of it decodes.
func (s *sigE2E) testVideoTurned(t *testing.T) {
	r, cams := s.startCams(t, bridge.IncomingVideo(true))
	s.ring(t, r, sigRing)
	key := s.x.RawJoin(t)
	viewer := s.x.View(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	cams.on()
	e2evideo.Wait(t, "the Signal camera at the viewer", 5*time.Second, func() bool { return len(viewer.Units()) > 0 })
	time.Sleep(4 * time.Second)

	own := func(u e2evideo.Unit) bool { _, ok := cams.src.WriteOf(u.Data, u.At); return ok }
	// turn sets the orientation and returns the first key frame of w×h since.
	turn := func(turns, w, h int) e2evideo.Unit {
		t.Helper()
		at := time.Now()
		cams.src.SetOrientation(turns)
		var u e2evideo.Unit
		e2evideo.Wait(t, "a key frame of the new size", 2*time.Second, func() bool {
			i := slices.IndexFunc(viewer.UnitsSince(at), func(u e2evideo.Unit) bool {
				uw, uh := u.Size()
				return uw == w && uh == h && own(u) == (turns == 0)
			})
			if i >= 0 {
				u = viewer.UnitsSince(at)[i]
			}
			return i >= 0
		})
		t.Logf("orientation %d: %dx%d at the viewer %v after the change", turns, w, h, u.At.Sub(at).Round(time.Millisecond))
		return u
	}
	turned := turn(1, sigCamH, sigCamW)
	time.Sleep(5 * time.Second)
	upright := turn(0, sigCamW, sigCamH)
	time.Sleep(3 * time.Second)
	units := viewer.Units()
	s.x.RawLeave(t, key)
	o := s.wait(t, r, 15*time.Second)

	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	rotated := 0
	for i, u := range units {
		in := !u.At.Before(turned.At) && u.At.Before(upright.At)
		if in {
			rotated++
		}
		if own(u) == in {
			t.Errorf("unit %d (turned: %v) is the peer's own: %v", i, in, own(u))
			break
		}
	}
	t.Logf("%d units, %d of them turned", len(units), rotated)
	if want := int(13 * upright.At.Sub(turned.At).Seconds()); rotated < want {
		t.Errorf("%d turned units, want ≥ %d (13 fps)", rotated, want)
	}
	checkDecodes(t, "upright, turned, upright", units, filepath.Join(s.videoDir(t, "sg6-turned"), "viewer.ivf"))
	line := r.Line("call over")
	if line["rotate_starts"] != 1.0 || line["rotate_failed"] != nil {
		t.Errorf("call over: rotate_starts %v, rotate_failed %v; want 1, none", line["rotate_starts"], line["rotate_failed"])
	}
	if l := s.x.MatrixLines("rotating video", r.Started()); len(l) != 1 || l[0]["filter"] != "transpose=clock" {
		t.Errorf("\"rotating video\" lines %v, want one with transpose=clock", l)
	}
}

// 5: bob's second camera (other sizes) comes on and changes nothing; the first mutes, and the
// peer gets the second's frames from a key frame on, with its camera state untouched and the
// RTP time running on although the cameras' clocks are unrelated; the second leaves: off.
func (s *sigE2E) testVideoHandOver(t *testing.T) {
	r, cams := s.startCams(t, bridge.IncomingVideo(true))
	s.ring(t, r, sigRing)
	key := s.x.RawJoin(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	cams.on()
	first := s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "the first camera at the peer", 5*time.Second, func() bool { return len(cams.cap.Units()) > 0 })
	second := s.x.Publish(t, bridge.E2ECamera2, e2evideo.PublishOptions{Layers: e2evideo.TwoLayers})
	time.Sleep(3 * time.Second)
	muted := time.Now()
	first.SetMuted(true)
	time.Sleep(4 * time.Second)

	theirs := map[string]bool{}
	for _, l := range e2evideo.TwoLayers {
		for _, f := range e2evideo.VP8Clip(t, l.Width, l.Height, l.FPS, l.Kbps) {
			theirs[string(f)] = true
		}
	}
	units := cams.cap.Units()
	i := slices.IndexFunc(units, func(u e2evideo.CapUnit) bool { return theirs[string(u.Data)] })
	if i <= 0 || !units[i].Key() || units[i].At.Before(muted) || len(units)-i < 60 ||
		slices.ContainsFunc(units[max(i, 0):], func(u e2evideo.CapUnit) bool { return !theirs[string(u.Data)] }) {
		t.Fatalf("the hand-over at unit %d of %d; want the second camera's frames only from a key frame on, ≥ 60", i, len(units))
	}
	gap, rtp := units[i].At.Sub(units[i-1].At), time.Duration(units[i].RTP-units[i-1].RTP)*time.Second/media.VideoClockRate
	t.Logf("the hand-over: %v between the cameras' frames, %v in RTP time; %d switches, states %v", gap.Round(time.Millisecond),
		rtp.Round(time.Millisecond), r.SwitchesSince(muted), cams.cap.States())
	if d := gap - rtp; d < -200*time.Millisecond || d > 200*time.Millisecond || gap > 2*time.Second {
		t.Errorf("%v between the cameras' frames, %v in RTP time; want ≤ 2 s and about equal", gap, rtp)
	}
	for j := 1; j < len(units); j++ {
		if d := int32(units[j].RTP - units[j-1].RTP); d <= 0 {
			t.Errorf("the RTP time goes back by %d at unit %d", -d, j)
			break
		}
	}
	if st := cams.cap.States(); len(st) != 1 || r.SwitchesSince(muted) != 1 {
		t.Errorf("our camera's states %v, %d switches; want on once, 1", st, r.SwitchesSince(muted))
	}
	left := time.Now()
	second.Leave()
	e2evideo.Wait(t, "our camera off at the peer", 5*time.Second, func() bool {
		st := cams.cap.StatesSince(left)
		return len(st) == 1 && !st[0].On
	})
	s.x.RawLeave(t, key)
	o := s.wait(t, r, 15*time.Second)
	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	checkDecodes(t, "both cameras", e2evideo.Plain(units), filepath.Join(s.videoDir(t, "sg6-handover"), "peer.ivf"))
}

// 6: without -video, both cameras on: the call rings as a voice call, the viewer sees the
// microphone only, bob's camera is never subscribed, and the peer is told and asked nothing.
func (s *sigE2E) testVideoNone(t *testing.T) {
	pub := s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	r, cams := s.startCams(t, bridge.VideoNone)
	s.ring(t, r, sigRing)
	key := s.x.RawJoin(t)
	viewer := s.x.View(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	cams.on()
	time.Sleep(5 * time.Second)
	if got := viewer.Tracks(s.x.BotIdentity()); !slices.Equal(got, []string{"audio/MICROPHONE"}) {
		t.Errorf("the viewer sees the bot's tracks %q, want only its microphone", got)
	}
	if n, st, k := len(cams.cap.Units()), cams.cap.States(), r.call.KeyRequests(); n > 0 || len(st) > 0 || k > 0 ||
		len(viewer.Units()) > 0 || pub.Subscriptions() > 0 {
		t.Errorf("%d units, states %v and %d key frame requests at the peer, %d units at the viewer, bob's camera subscribed "+
			"%d times; want none", n, st, k, len(viewer.Units()), pub.Subscriptions())
	}
	s.x.RawLeave(t, key)
	o := s.wait(t, r, 15*time.Second)
	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	if line := r.Line("call over"); line["mx_camera_frames"] != nil || line["lk_camera_published"] != false {
		t.Errorf("call over: %v", line)
	}
}

// 7: the peer's limit goes to 300 kbit/s (low data mode) and back: it gets bob's LOW layer
// within a few seconds, and MEDIUM again once that has fitted for 10 s, each from a key frame
// on, with the RTP time running on, the camera on throughout and every frame decodable.
func (s *sigE2E) testVideoLimit(t *testing.T) {
	r, cams := s.startCams(t, bridge.IncomingVideo(true))
	s.ring(t, r, sigRing)
	r.call.PeerLimit(2_000_000)
	key := s.x.RawJoin(t)
	waitSent(t, r.call, "accept", 10*time.Second)
	s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	e2evideo.Wait(t, "bob's camera at the peer", 5*time.Second, func() bool { return len(cams.cap.Units()) > 0 })
	time.Sleep(3 * time.Second) // on MEDIUM, whatever it started on

	// limit sets the peer's limit and waits for the key frame of w x h that follows.
	limit := func(bps, w, h int, within time.Duration) time.Duration {
		t.Helper()
		at := time.Now()
		r.call.PeerLimit(bps)
		var u e2evideo.CapUnit
		e2evideo.Wait(t, "a key frame of the other layer", within, func() bool {
			units := cams.cap.UnitsSince(at)
			i := slices.IndexFunc(units, func(u e2evideo.CapUnit) bool { uw, uh := u.Size(); return u.Key() && uw == w && uh == h })
			if i >= 0 {
				u = units[i]
			}
			return i >= 0
		})
		took := u.At.Sub(at)
		t.Logf("limit %d kbit/s: %dx%d %v after it", bps/1000, w, h, took.Round(time.Millisecond))
		time.Sleep(4 * time.Second) // past the next key frame
		for _, k := range cams.cap.UnitsSince(u.At) {
			if kw, kh := k.Size(); k.Key() && (kw != w || kh != h) {
				t.Errorf("a key frame of %dx%d after the change to %dx%d", kw, kh, w, h)
			}
		}
		return took
	}
	limit(300_000, 320, 180, 5*time.Second)
	if up := limit(2_000_000, 640, 360, 30*time.Second); up < 10*time.Second {
		t.Errorf("MEDIUM again after %v, want ≥ 10 s", up)
	}

	units := cams.cap.Units()
	for i := 1; i < len(units); i++ {
		gap := units[i].At.Sub(units[i-1].At)
		rtp := time.Duration(int32(units[i].RTP-units[i-1].RTP)) * time.Second / media.VideoClockRate
		if d := gap - rtp; rtp <= 0 || gap > time.Second || d < -300*time.Millisecond || d > 300*time.Millisecond {
			t.Errorf("unit %d comes %v after the one before, %v in RTP time", i, gap, rtp)
		}
	}
	if st := cams.cap.States(); len(st) != 1 || !st[0].On {
		t.Errorf("our camera's states %v, want on once", st)
	}
	if l := s.x.MatrixLines("Matrix camera layer", r.Started()); len(l) != 3 || l[0]["layer"] != "MEDIUM" ||
		l[1]["layer"] != "LOW" || l[2]["layer"] != "MEDIUM" {
		t.Errorf("\"Matrix camera layer\" lines %v, want MEDIUM, LOW, MEDIUM", l)
	}
	s.x.RawLeave(t, key)
	o := s.wait(t, r, 15*time.Second)
	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	checkDecodes(t, "MEDIUM, LOW, MEDIUM", e2evideo.Plain(units), filepath.Join(s.videoDir(t, "sg6-limit"), "peer.ivf"))
}

// 8: a !call video: Matrix rings as for a video call and the callee gets a video offer. Bob's
// camera is on before the callee accepts; nothing of it goes out until then, and its layer is
// logged then. The callee answers with its camera on: both pictures.
func (s *sigE2E) testVideoDialled(t *testing.T) {
	r, cams := s.dialCams(t, bridge.VideoCall)
	s.ring(t, r.sigRun, sigRing)
	s.x.CheckIntent(t, bridge.VideoCall)
	viewer := s.x.View(t)
	pub := s.x.Publish(t, bridge.E2ECamera, e2evideo.PublishOptions{})
	key := s.x.RawJoin(t)
	r.WaitDial(t)
	peer := cams.connect(t, r)
	if !peer.Video() {
		t.Error("a voice offer, want a video call's")
	}
	r.callee.waitAccepted(t, 1)
	cams.on()
	s.checkToMatrix(t, viewer, cams)
	checkToSignal(t, r.sigRun, cams, pub)
	if at := cams.cap.Units()[0].At; at.Before(peer.Info().Accepted) {
		t.Errorf("bob's camera reached the callee at %v, before its accept at %v", at, peer.Info().Accepted)
	}
	if l := s.x.MatrixLines("Matrix camera layer", r.Started()); len(l) != 1 || l[0]["layer"] != "MEDIUM" {
		t.Errorf("\"Matrix camera layer\" lines %v, want one, MEDIUM", l)
	}
	s.x.RawLeave(t, key)
	o := s.wait(t, r.sigRun, 15*time.Second)

	checkOutcome(t, o, bridge.Answered, "everyone left the Matrix call")
	r.checkOurs(t, sig.EndLocal, 0, true)
	s.outNotices(t, r, sigOutEnded(o))
	checkVideoOver(t, r.sigRun)
}
