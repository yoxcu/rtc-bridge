package bridge

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

// D24's rule: the first unmuted camera, sticky; on its mute, unpublish or leave the
// oldest other unmuted one, else none; a camera unmuted meanwhile waits.
func TestPicker(t *testing.T) {
	pub := func(sid string) lk.CameraEvent {
		return lk.CameraEvent{Kind: lk.CameraPublished, SID: sid, Codec: "video/VP8"}
	}
	ev := func(k lk.CameraEventKind, sid string) lk.CameraEvent { return lk.CameraEvent{Kind: k, SID: sid} }
	for _, tc := range []struct {
		name     string
		events   []lk.CameraEvent
		want     []string // the forwarded camera after each event
		switches int      // hand-overs from one camera to another
	}{
		{"first camera", []lk.CameraEvent{pub("A"), pub("B")}, []string{"A", "A"}, 0},
		{"published muted", []lk.CameraEvent{{Kind: lk.CameraPublished, SID: "A", Codec: "video/VP8", Muted: true}, pub("B"),
			ev(lk.CameraUnmuted, "A")}, []string{"", "B", "B"}, 0},
		{"mute switches, unmute waits", []lk.CameraEvent{pub("A"), pub("B"), ev(lk.CameraMuted, "A"),
			ev(lk.CameraUnmuted, "A"), ev(lk.CameraMuted, "B")}, []string{"A", "A", "B", "B", "A"}, 2},
		{"oldest other first", []lk.CameraEvent{pub("A"), pub("B"), pub("C"), ev(lk.CameraUnpublished, "A")},
			[]string{"A", "A", "A", "B"}, 1},
		{"none left", []lk.CameraEvent{pub("A"), ev(lk.CameraMuted, "A"), ev(lk.CameraUnmuted, "A"),
			ev(lk.CameraUnpublished, "A")}, []string{"A", "", "A", ""}, 0},
		{"unknown cameras", []lk.CameraEvent{ev(lk.CameraUnmuted, "X"), ev(lk.CameraUnpublished, "X"), pub("A"),
			ev(lk.CameraMuted, "X")}, []string{"", "", "A", "A"}, 0},
		{"published again", []lk.CameraEvent{pub("A"), pub("B"), ev(lk.CameraUnpublished, "A"), pub("A")},
			[]string{"A", "A", "B", "B"}, 1},
	} {
		var p picker
		var got []string
		changes := 0
		for _, e := range tc.events {
			before := p.fwd
			p.event(e)
			got = append(got, p.fwd)
			if p.fwd != before {
				changes++
			}
		}
		if !slices.Equal(got, tc.want) || p.gen != changes || p.switches != tc.switches {
			t.Errorf("%s: forwarded %q, want %q; gen %d after %d changes; %d switches, want %d", tc.name, got, tc.want,
				p.gen, changes, p.switches, tc.switches)
		}
	}
}

// The layer by the limit: LOW at once when MEDIUM and the rest do not fit, MEDIUM again only
// after 10 s in which it fitted all along; a camera without a choice stays as it is.
func TestLayerRule(t *testing.T) {
	layers := func(kbps ...int) []lk.Layer {
		var l []lk.Layer
		for _, k := range kbps {
			l = append(l, lk.Layer{Bitrate: k * 1000})
		}
		return l
	}
	webcam, small := layers(160, 450, 1700), layers(160, 1700)
	type step struct {
		at    time.Duration
		limit int // kbit/s
		low   bool
	}
	const s = time.Second
	for _, tc := range []struct {
		name   string
		layers []lk.Layer
		steps  []step
	}{
		{"low data mode", webcam, []step{{0, 300, true}}},
		{"a relay", webcam, []step{{0, 1000, false}}},
		{"no limit but ours", webcam, []step{{0, 2000, false}}},
		{"just fits", webcam, []step{{0, 500, false}, {s, 499, true}}},
		{"small webcam, a relay", small, []step{{0, 1000, true}}},
		{"small webcam", small, []step{{0, 2000, false}}},
		{"one layer", layers(1700), []step{{0, 300, false}}},
		{"unknown bitrate", layers(0, 0, 0), []step{{0, 300, false}}},
		{"unknown limit", webcam, []step{{0, 0, false}, {s, 300, true}, {2 * s, 0, true}}},
		{"up after 10 s", webcam, []step{{0, 300, true}, {5 * s, 2000, true}, {14 * s, 2000, true}, {15 * s, 2000, false}}},
		{"a dip restarts the 10 s", webcam, []step{{0, 300, true}, {s, 2000, true}, {9 * s, 300, true}, {10 * s, 2000, true},
			{19 * s, 2000, true}, {20 * s, 2000, false}, {21 * s, 300, true}, {31 * s, 2000, true}}},
	} {
		var r layerRule
		for _, st := range tc.steps {
			if low := r.update(tc.layers, st.limit*1000, time.Unix(100, 0).Add(st.at)); low != st.low {
				t.Errorf("%s: low %v at %v, want %v", tc.name, low, st.at, st.low)
			}
		}
	}
}

// limited is a sink with a send limit, as sigleg's.
type limited struct {
	frames
	bps atomic.Int64
}

func (l *limited) SendLimit() int { return int(l.bps.Load()) }

// The forwarded camera's layer follows its sink's limit: set before the subscribe, once per
// change, with a line each; a new camera starts anew, and a new sink has its line too. A sink without a limit (WhatsApp's)
// changes nothing.
func TestMatrixCameraLayer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _, o, logs := cameraCall(t)
		sink := &limited{}
		sink.bps.Store(300_000)
		c.SendVideoTo(sink)
		pub := func(sid string) lk.CameraEvent {
			ev := vp8Pub(sid)
			ev.Layers = []lk.Layer{{Bitrate: 160_000}, {Bitrate: 450_000}, {Bitrate: 1_700_000}}
			return ev
		}
		var want []string
		step := func(wait time.Duration, calls ...string) {
			t.Helper()
			time.Sleep(wait)
			synctest.Wait()
			if want = append(want, calls...); !slices.Equal(o.get(), want) {
				t.Fatalf("calls %q, want %q", o.get(), want)
			}
		}
		c.onCamera(pub("A"))
		step(5*time.Second, "low A", "subscribe A")
		sink.bps.Store(2_000_000)
		step(10 * time.Second)
		step(time.Second, "medium A")
		step(5 * time.Second)
		sink.bps.Store(300_000)
		step(time.Second, "low A")
		sink.bps.Store(1_000_000)
		c.onCamera(pub("B"))
		c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
		step(0, "pause A", "medium B", "subscribe B")
		c.SendVideoTo(&frames{}) // no limit
		c.onCamera(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "A"})
		c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "B"})
		step(5*time.Second, "pause B", "subscribe A")
		c.SendVideoTo(sink) // after the subscribe, as a !call's at the accept
		step(5*time.Second, "medium A")
		c.SendVideoTo(&frames{})
		sink.bps.Store(300_000)
		c.SendVideoTo(sink)
		step(0, "low A")
		var got []string
		for _, l := range logs.lines("Matrix camera layer") {
			got = append(got, fmt.Sprintf("%v %v %v", l["track_sid"], l["layer"], l["limit_kbps"]))
		}
		if w := []string{"A LOW 300", "A MEDIUM 2000", "A LOW 300", "B MEDIUM 1000", "A MEDIUM 1000", "A LOW 300"}; !slices.Equal(got, w) {
			t.Errorf("lines %q, want %q", got, w)
		}
	})
}

// The forwarded camera unpublished and published again under its SID (an SDK restart
// that ran OnRestarting) is subscribed again, also when cameras sees only the end state.
func TestMatrixCameraRepublished(t *testing.T) {
	c, _, _, o, _ := cameraCall(t)
	sink := &frames{}
	c.SendVideoTo(sink)
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, sink, nil)
	c.mu.Lock() // the two events between two runs of cameras
	c.pick.event(lk.CameraEvent{Kind: lk.CameraUnpublished, SID: "A"})
	c.pick.event(vp8Pub("A"))
	c.mu.Unlock()
	c.wake()
	settled(t, o, []string{"subscribe A", "pause A", "subscribe A"}, sink, nil)
}

// fakeVP8 is the VP8 stage: it records its frames and calls in the call's order.
type fakeVP8 struct {
	o      *order
	mu     sync.Mutex
	frames []media.VideoFrame
	idrs   int
}

func (s *fakeVP8) Write(f media.VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
}

func (s *fakeVP8) RequestIDR() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idrs++
}

func (s *fakeVP8) Take() transcode.Stats { return transcode.Stats{Frames: 7, Starts: 1} }
func (s *fakeVP8) Close()                { s.o.add("transcode close") }

func (s *fakeVP8) written() (n, idrs int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames), s.idrs
}

// cameraCall is a test call with the VP8 stage and the cameras' goroutine running, as
// ConnectMedia leaves them, and logs in logs.
func cameraCall(t *testing.T) (*matrixCall, *fakeLK, *fakeVP8, *order, *logBuf) {
	t.Helper()
	c, l, o := newTestCall(t, nil, nil)
	logs := &logBuf{}
	c.log = zerolog.New(logs)
	s := &fakeVP8{o: o}
	c.setVP8(s)
	c.camerasDone.Add(1)
	go c.cameras()
	t.Cleanup(func() { c.Hangup("done") })
	return c, l, s, o, logs
}

// settled waits until cameras has applied everything so far: the camera calls in o are
// want, and the sink's states are active.
func settled(t *testing.T, o *order, want []string, sink *frames, active []bool) {
	t.Helper()
	waitFor(t, "the cameras", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return slices.Equal(o.get(), want) && slices.Equal(sink.active, active)
	})
}

func vp8Pub(sid string) lk.CameraEvent {
	return lk.CameraEvent{Kind: lk.CameraPublished, SID: sid, Identity: "@bob:hs:DEV", Codec: "video/VP8",
		Layers: []lk.Layer{{Width: 640, Height: 360, Bitrate: 500000}}}
}

// matrixCall forwards the picker's camera to the stage once a sink is set, and is the
// only one that tells the sink our camera state: nothing at wiring, false when the
// forwarded camera goes with no other one, true when one is forwarded again. The call is
// a voice call (VideoBridged): our camera goes to the WhatsApp leg there too, which asks
// the phone to switch to video (m7-plan D31); only VideoNone forwards nothing.
func TestMatrixCameraForwarding(t *testing.T) {
	c, l, s, o, logs := cameraCall(t)
	if c.mode != VideoBridged {
		t.Fatalf("mode %s, want a voice call", c.mode)
	}
	sink := &frames{}
	c.onCamera(vp8Pub("A")) // before the sink: subscribed at once (D23)
	settled(t, o, []string{"subscribe A"}, sink, nil)
	l.frame("A", media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 10, 0)})
	if n, _ := s.written(); n != 0 {
		t.Errorf("%d frames transcoded without a sink", n)
	}
	c.SendVideoTo(sink)
	settled(t, o, []string{"subscribe A"}, sink, nil) // nothing at wiring
	l.frame("A", media.VideoFrame{Codec: media.VP8})
	if n, _ := s.written(); n != 1 {
		t.Errorf("%d frames transcoded, want 1", n)
	}
	if line := logs.line("forwarding a Matrix camera"); line["codec"] != "video/VP8" || line["track_sid"] != "A" ||
		line["identity"] != "@bob:hs:DEV" || !strings.Contains(logs.String(), `"layers":["640x360@500k"]`) {
		t.Errorf("forwarding line %v", line)
	}

	c.onCamera(vp8Pub("B")) // sticky
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "pause A", "subscribe B"}, sink, nil) // B takes over: no off
	l.frame("A", media.VideoFrame{Codec: media.VP8})                            // a late frame of A
	l.frame("B", media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 10, 0)})
	if n, _ := s.written(); n != 2 {
		t.Errorf("%d frames transcoded, want 2 (A's late one dropped)", n)
	}
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnpublished, SID: "B"})
	settled(t, o, []string{"subscribe A", "pause A", "subscribe B", "pause B"}, sink, []bool{false})
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "pause A", "subscribe B", "pause B", "subscribe A"}, sink, []bool{false, true})
	for _, msg := range []string{"Matrix camera muted", "Matrix camera ended", "Matrix camera unmuted"} {
		if logs.line(msg) == nil {
			t.Errorf("no %q line:\n%s", msg, logs.String())
		}
	}
	if n := len(logs.lines("forwarding a Matrix camera")); n != 3 {
		t.Errorf("%d forwarding lines, want 3 (A, B, A)", n)
	}
	if n := c.Stats().CameraSwitches; n != 1 { // A → B; B → off → A is none
		t.Errorf("%d camera switches, want 1", n)
	}
	if n := c.Stats().CameraSwitches; n != 0 {
		t.Errorf("%d camera switches after Stats", n)
	}
}

// A camera published muted while none is forwarded changes nothing (pkg/lk reports it in
// one event): no forwarding, no off for the sink (D29), until it is unmuted.
func TestMatrixCameraPublishedMuted(t *testing.T) {
	c, _, _, o, logs := cameraCall(t)
	sink := &frames{}
	c.SendVideoTo(sink)
	muted := vp8Pub("A")
	muted.Muted = true
	c.onCamera(muted)
	settled(t, o, nil, sink, nil)
	if logs.line("forwarding a Matrix camera") != nil {
		t.Errorf("a muted camera forwarded:\n%s", logs.String())
	}
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "A"})
	settled(t, o, []string{"subscribe A"}, sink, nil)
}

// A camera in another codec is never forwarded (D22): one Warn, and a later VP8 camera is.
// The stats still say that a camera is on.
func TestMatrixCameraNotVP8(t *testing.T) {
	c, _, _, o, logs := cameraCall(t)
	sink := &frames{}
	h264 := vp8Pub("H")
	h264.Codec = "video/H264"
	if c.Stats().CameraOn {
		t.Error("a camera on before any was published")
	}
	c.onCamera(h264)
	settled(t, o, nil, sink, nil)
	if !c.Stats().CameraOn {
		t.Error("the H.264 camera is not on in the stats")
	}
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "H"})
	if c.Stats().CameraOn {
		t.Error("a muted camera is on in the stats")
	}
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, sink, nil)
	if line := logs.line("Matrix camera not forwarded: its codec is not VP8"); line["codec"] != "video/H264" {
		t.Errorf("no Warn for the H.264 camera:\n%s", logs.String())
	}
	if logs.line("Matrix camera muted") != nil {
		t.Errorf("the H.264 camera's mute logged:\n%s", logs.String())
	}
	if n := len(logs.lines("forwarding a Matrix camera")); n != 1 {
		t.Errorf("%d forwarding lines, want A's alone:\n%s", n, logs.String())
	}
}

// A sink set after an off is told it; a sink set before any camera nothing.
func TestMatrixCameraLateSink(t *testing.T) {
	c, _, _, o, _ := cameraCall(t)
	none := &frames{}
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, none, nil)
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "pause A"}, none, nil)
	sink := &frames{}
	c.SendVideoTo(sink) // outbound: at the callee's accept
	settled(t, o, []string{"subscribe A", "pause A"}, sink, []bool{false})
	c.SendVideoTo(nil)
	c.SendVideoTo(sink) // a new sink is told again
	settled(t, o, []string{"subscribe A", "pause A"}, sink, []bool{false, false})
}

// The stage's failure stops the forwarding and turns our camera off, once; WhatsApp's
// requests go to the stage, the stage's to the forwarded camera.
func TestMatrixCameraStage(t *testing.T) {
	c, l, s, o, _ := cameraCall(t)
	sink := &frames{}
	c.SendVideoTo(sink)
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, sink, nil)
	c.RequestKeyframe()
	if _, idrs := s.written(); idrs != 1 {
		t.Errorf("%d IDR requests reached the stage", idrs)
	}
	c.cameraKeyframe()
	settled(t, o, []string{"subscribe A", "keyframe A"}, sink, nil)
	if got := c.Stats().Transcode; got != (transcode.Stats{Frames: 7, Starts: 1}) {
		t.Errorf("Stats.Transcode = %+v", got)
	}

	c.cameraFailed()
	settled(t, o, []string{"subscribe A", "keyframe A", "pause A"}, sink, []bool{false})
	l.frame("A", media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 10, 0)})
	c.cameraKeyframe() // nothing forwarded: no PLI
	c.onCamera(vp8Pub("B"))
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "keyframe A", "pause A"}, sink, []bool{false})
	if n, _ := s.written(); n != 0 {
		t.Errorf("%d frames transcoded after the failure", n)
	}
}

// RequestKeyframe before ConnectMedia built the stage, or under VideoNone: nothing.
func TestMatrixRequestKeyframeWithoutStage(t *testing.T) {
	c, _, _ := newTestCall(t, nil, nil)
	defer c.Hangup("done")
	c.RequestKeyframe()
}

// The VP8 stage and the camera events only for a call that bridges video; the options
// build nothing.
func TestMatrixLKOptions(t *testing.T) {
	for _, mode := range []VideoMode{VideoBridged, VideoCall, VideoNone} {
		c, _, _ := newTestCall(t, nil, nil)
		c.mode = mode
		o := c.lkOptions("wss://sfu", "jwt")
		if c.loadVP8() != nil {
			t.Errorf("%s: lkOptions built a stage", mode)
		}
		c.buildVP8() // the zero codec: H.264
		if video := mode != VideoNone; (o.OnCamera != nil) != video || (c.loadVP8() != nil) != video {
			t.Errorf("%s: OnCamera %v, stage %v", mode, o.OnCamera != nil, c.loadVP8() != nil)
		}
		if _, ok := c.loadVP8().(*transcode.Stage); ok != (mode != VideoNone) {
			t.Errorf("%s: H.264 stage %T", mode, c.loadVP8())
		}
		if o.URL != "wss://sfu" || o.Token != "jwt" || o.OnAudio == nil || o.OnAudioEnd == nil {
			t.Errorf("%s: options %+v", mode, o)
		}
		c.Hangup("done")
	}
}

// frameLog is a VideoSink that keeps its frames.
type frameLog struct {
	frames
	got []media.VideoFrame // under frames.mu
}

func (l *frameLog) WriteVideo(f media.VideoFrame) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got = append(l.got, f)
}

func (l *frameLog) times() []uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var ts []uint32
	for _, f := range l.got {
		ts = append(ts, f.RTPTime)
	}
	return ts
}

// A far side that takes VP8 gets the forwarded camera's frames as they are, without a
// transcoder: in order, none of the old camera after a hand-over, our camera off and on as
// for H.264. Its key frame requests go to the camera.
func TestMatrixCameraVP8(t *testing.T) {
	c, l, o := newTestCall(t, nil, nil)
	c.mode = VideoNone
	c.codec = media.VP8
	if c.buildVP8(); c.loadVP8() != nil {
		t.Errorf("VideoNone built a %T", c.loadVP8())
	}
	c.mode = VideoBridged
	c.buildVP8()
	if _, ok := c.loadVP8().(vp8Pass); !ok {
		t.Fatalf("the stage is a %T", c.loadVP8())
	}
	c.camerasDone.Add(1)
	go c.cameras()
	defer c.Hangup("done")
	frame := func(sid string, ts uint32) media.VideoFrame {
		f := media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(ts%10 == 0, 640, 360, 20, byte(ts)), RTPTime: ts}
		l.frame(sid, f)
		return f
	}
	sink := &frameLog{}
	steps := []string{"subscribe A"}
	c.onCamera(vp8Pub("A"))
	settled(t, o, steps, &sink.frames, nil)
	frame("A", 10) // no sink yet
	c.SendVideoTo(sink)
	settled(t, o, steps, &sink.frames, nil)
	first := frame("A", 20)
	frame("A", 21)
	frame("A", 22)
	c.RequestKeyframe()
	steps = append(steps, "keyframe A")

	c.onCamera(vp8Pub("B"))
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"}) // B takes over: no off
	steps = append(steps, "pause A", "subscribe B")
	settled(t, o, steps, &sink.frames, nil)
	frame("A", 23) // a late one
	frame("B", 30)
	c.RequestKeyframe()
	steps = append(steps, "keyframe B")

	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "B"})
	steps = append(steps, "pause B")
	settled(t, o, steps, &sink.frames, []bool{false})
	frame("B", 31)
	c.RequestKeyframe() // no camera to ask
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "B"})
	steps = append(steps, "subscribe B")
	settled(t, o, steps, &sink.frames, []bool{false, true})
	frame("B", 40)

	if got, want := sink.times(), []uint32{20, 21, 22, 30, 40}; !slices.Equal(got, want) {
		t.Fatalf("frames %v reached the far side, want %v", got, want)
	}
	if g := sink.got[0]; g.Codec != media.VP8 || !g.Key() || &g.AU[0] != &first.AU[0] {
		t.Errorf("the first frame changed: %s, key %v", g.Codec, g.Key())
	}
	if s := c.Stats(); s.Transcode != (transcode.Stats{}) || s.CameraSwitches != 1 {
		t.Errorf("Stats: transcode %+v, %d switches", s.Transcode, s.CameraSwitches)
	}
}

// The far side may want a key frame before ConnectMedia and while it joins LiveKit, with
// a camera known already: nothing is asked, and nothing breaks. Here LiveKit refuses. The
// codec is kept for the camera track, which publish makes after a join (TestMatrixPublishCamera).
func TestMatrixKeyframeDuringConnect(t *testing.T) {
	var c *matrixCall
	var during atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/openid/request_token"):
			io.WriteString(w, `{"access_token":"t","expires_in":3600,"matrix_server_name":"hs","token_type":"Bearer"}`)
		case r.URL.Path == "/jwt/sfu/get":
			fmt.Fprintf(w, `{"url":"ws://%s/sfu","jwt":"t"}`, r.Host)
		case strings.HasPrefix(r.URL.Path, "/sfu/"):
			c.onCamera(vp8Pub("A"))
			c.RequestKeyframe()
			during.Add(1)
			http.Error(w, "no", http.StatusUnauthorized)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	cli, err := mautrix.NewClient(srv.URL, self, "token")
	if err != nil {
		t.Fatal(err)
	}
	cli.DeviceID = "BOT"
	c = newMatrixCall(cli, "!room:hs", &rtc.RoomInfo{}, fakeMembership{&order{}}, VideoBridged, zerolog.Nop())
	defer c.Hangup("done")
	c.hc, c.svc = srv.Client(), srv.URL+"/jwt"
	c.RequestKeyframe()
	if err := c.ConnectMedia(context.Background(), media.VP8); err == nil || during.Load() == 0 {
		t.Errorf("ConnectMedia: %v, after %d requests during the join", err, during.Load())
	}
	if _, ok := c.loadVP8().(vp8Pass); !ok || c.codec != media.VP8 {
		t.Errorf("the stage is a %T, the camera track's codec %s", c.loadVP8(), c.codec)
	}
	c.RequestKeyframe()
}

// The room arrives while the far side asks (run with -race): the camera is asked from
// then on.
func TestMatrixKeyframeRoomArrives(t *testing.T) {
	o := &order{}
	c := newMatrixCall(&mautrix.Client{UserID: self}, "!room:hs", &rtc.RoomInfo{}, fakeMembership{o}, VideoBridged, zerolog.Nop())
	defer c.Hangup("done")
	c.codec = media.VP8
	c.buildVP8()
	c.onCamera(vp8Pub("A"))
	c.RequestKeyframe()
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				c.RequestKeyframe()
				time.Sleep(time.Millisecond)
			}
		}
	}()
	time.Sleep(5 * time.Millisecond)
	if got := o.get(); len(got) != 0 {
		t.Errorf("asked without a room: %q", got)
	}
	c.setRoom(newFakeLK(o))
	waitFor(t, "the camera to be asked", func() bool { return slices.Contains(o.get(), "keyframe A") })
	close(stop)
	<-stopped
}
