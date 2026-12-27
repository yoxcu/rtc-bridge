package sigleg_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg/sigtest"
)

var t0 = time.Unix(1000, 0)

// frame is a VP8 frame at ms after t0, with the RTP time that fits from base on.
func frame(key bool, base uint32, ms int) media.VideoFrame {
	return media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(key, 640, 360, 20, byte(ms)),
		RTPTime: base + uint32(ms*90), At: t0.Add(time.Duration(ms) * time.Millisecond)}
}

// sink records the peer's video as the Matrix leg gets it.
type sink struct {
	mu     sync.Mutex
	frames []media.VideoFrame
	active []bool
}

func (s *sink) WriteVideo(f media.VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
}

func (s *sink) SetVideoActive(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = append(s.active, on)
}

func (s *sink) got() (frames int, active []bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames), slices.Clone(s.active)
}

// videoLeg is a leg over a proceeded call with ICE up, and VideoIn's sink; requests counts
// the key frames it asked of the source.
func videoLeg(t *testing.T) (c *sigtest.Call, l *sigleg.Leg, in media.VideoSink, requests *int) {
	t.Helper()
	c = sigtest.New(sigtest.Options{})
	l, _ = newLeg(t, context.Background(), c)
	waitFor(t, "ICE", func() bool { return isClosed(c.Connected()) })
	t.Cleanup(func() { c.Finish(sig.End{Kind: sig.EndRemote}) })
	requests = new(int)
	return c, l, l.VideoIn(func() { *requests++ }), requests
}

func answered(t *testing.T, l *sigleg.Leg) {
	t.Helper()
	if err := l.Answer(); err != nil {
		t.Fatal(err)
	}
}

func checkTx(t *testing.T, l *sigleg.Leg, want media.VideoTxStats) {
	t.Helper()
	if _, tx := l.VideoStats(); tx != want {
		t.Errorf("tx = %+v\nwant %+v", tx, want)
	}
}

func checkCameras(t *testing.T, c *sigtest.Call, want ...bool) {
	t.Helper()
	if got := c.Cameras(); !slices.Equal(got, want) {
		t.Errorf("camera states sent = %v, want %v", got, want)
	}
}

// Every row of sg6-plan §3's table for our camera, in one call.
func TestCameraSink(t *testing.T) {
	c, l, in, requests := videoLeg(t)

	// Before the accept: dropped, a key frame too, and nothing asked for.
	in.WriteVideo(frame(true, 0, 0))
	in.WriteVideo(frame(false, 0, 33))
	checkTx(t, l, media.VideoTxStats{Frames: 2, DroppedBeforeAnswer: 2})
	if *requests != 0 {
		t.Errorf("%d key frames asked for before the accept", *requests)
	}

	// Waiting: one request, however many frames wait; then the camera, then the frame.
	answered(t, l)
	in.WriteVideo(frame(false, 0, 66))
	in.WriteVideo(frame(false, 0, 100))
	checkCameras(t, c)
	in.WriteVideo(frame(true, 0, 133))
	in.WriteVideo(frame(false, 0, 166))
	checkCameras(t, c, true)
	if *requests != 1 {
		t.Errorf("%d key frames asked for in one wait, want 1", *requests)
	}
	checkTx(t, l, media.VideoTxStats{Frames: 4, DroppedWaitIDR: 2, OwnRequests: 1, Taken: 2, IDRs: 1, CameraOn: 1})

	// Off, twice: told once. On alone changes nothing; the next key frame does.
	in.SetVideoActive(false)
	in.SetVideoActive(false)
	in.SetVideoActive(true)
	checkCameras(t, c, true, false)
	in.WriteVideo(frame(false, 0, 1000))
	checkCameras(t, c, true, false)
	in.WriteVideo(frame(true, 0, 1033))
	checkCameras(t, c, true, false, true)
	if *requests != 2 {
		t.Errorf("%d key frames asked for in two waits, want 2", *requests)
	}
	checkTx(t, l, media.VideoTxStats{Frames: 2, DroppedWaitIDR: 1, OwnRequests: 1, Taken: 1, IDRs: 1, CameraOn: 1, CameraOff: 1})

	got := c.Frames()
	if len(got) != 3 || !got[0].Key() || got[1].Key() || !got[2].Key() {
		t.Fatalf("%d frames sent: %+v", len(got), got)
	}

	// After the end: neither sent nor counted.
	l.Hangup("bye")
	in.WriteVideo(frame(true, 0, 1066))
	in.SetVideoActive(false)
	in.WriteVideo(frame(false, 0, 1100)) // it waits for a key frame, but asks for none
	if *requests != 2 {
		t.Error("a key frame asked for after the end")
	}
	checkTx(t, l, media.VideoTxStats{})
	checkCameras(t, c, true, false, true)
}

// A camera that goes off before it was on tells the peer nothing.
func TestCameraSinkOffFirst(t *testing.T) {
	c, l, in, _ := videoLeg(t)
	in.SetVideoActive(false)
	answered(t, l)
	in.SetVideoActive(false)
	checkCameras(t, c)
	checkTx(t, l, media.VideoTxStats{})
}

// Two Matrix cameras with unrelated clocks make one steady RTP clock, and a pause passes.
func TestCameraSinkClock(t *testing.T) {
	c, l, in, _ := videoLeg(t)
	answered(t, l)
	in.WriteVideo(frame(true, 4_000_000_000, 0))
	in.WriteVideo(frame(false, 4_000_000_000, 40))
	in.WriteVideo(frame(true, 77, 80)) // the other camera
	in.WriteVideo(frame(false, 77, 120))
	in.SetVideoActive(false)
	in.WriteVideo(frame(true, 9_000_000, 2120))
	var steps []uint32
	got := c.Frames()
	for i := range got[1:] {
		steps = append(steps, got[i+1].RTPTime-got[i].RTPTime)
	}
	if want := []uint32{3600, 3600, 3600, 180_000}; !slices.Equal(steps, want) {
		t.Errorf("RTP steps %v, want %v", steps, want)
	}
}

// failing is a call whose video sends fail, with the end it has by then.
type failing struct {
	*sigtest.Call
	camera, frame error
	ends          bool // the call ends inside the send
}

func (f *failing) SetCamera(on bool) error {
	if f.camera != nil {
		return f.camera
	}
	return f.Call.SetCamera(on)
}

func (f *failing) SendVideo(v media.VideoFrame) error {
	if f.ends {
		f.Finish(sig.End{Kind: sig.EndRemote})
	}
	if f.frame != nil {
		return f.frame
	}
	return f.Call.SendVideo(v)
}

// A failed send counts and the picture goes on; a camera that could not be turned on is
// tried again at the next key frame; a send that fails because the call ended counts nowhere.
func TestCameraSinkErrors(t *testing.T) {
	c := &failing{Call: sigtest.New(sigtest.Options{})}
	l, _ := newLeg(t, context.Background(), c)
	answered(t, l)
	in := l.VideoIn(func() {})
	c.camera = errors.New("no")
	in.WriteVideo(frame(true, 0, 0))
	in.WriteVideo(frame(false, 0, 33))
	checkTx(t, l, media.VideoTxStats{Frames: 2, Errors: 1, DroppedWaitIDR: 1, OwnRequests: 1})
	c.camera, c.frame = nil, errors.New("no route")
	in.WriteVideo(frame(true, 0, 66))
	c.frame = nil
	in.WriteVideo(frame(false, 0, 100))
	checkTx(t, l, media.VideoTxStats{Frames: 2, Errors: 1, Taken: 1, CameraOn: 1})
	c.ends = true
	in.WriteVideo(frame(false, 0, 133))
	checkTx(t, l, media.VideoTxStats{})
}

// The peer's frames and camera state reach the sink and the counters, key frame requests
// go both ways, and the send limit is kept.
func TestPeerVideo(t *testing.T) {
	c, l, _, requests := videoLeg(t)
	l.RequestKeyframe()
	answered(t, l)
	var out sink
	c.PeerFrame(frame(true, 0, 0)) // no sink yet
	l.SendVideoTo(&out)
	c.PeerCamera(true)
	f := frame(true, 0, 33)
	f.Orientation = 3
	c.PeerFrame(f)
	c.PeerFrame(frame(false, 0, 100))
	c.PeerCamera(false)
	l.RequestKeyframe()
	c.PeerKeyRequest()
	c.PeerLimit(300_000)
	if n, active := out.got(); n != 2 || !slices.Equal(active, []bool{true, false}) || out.frames[0].Orientation != 3 {
		t.Errorf("%d frames, camera %v: %+v", n, active, out.frames)
	}
	if c.KeyRequests() != 1 || *requests != 1 {
		t.Errorf("%d key frames asked of the peer, %d of the source, want 1 and 1", c.KeyRequests(), *requests)
	}
	if l.SendLimit() != 300_000 {
		t.Errorf("SendLimit = %d", l.SendLimit())
	}
	if s, ok := l.VideoIn(nil).(interface{ SendLimit() int }); !ok || s.SendLimit() != 300_000 {
		t.Error("our camera's sink has no limit, or another one")
	}
	rx, tx := l.VideoStats()
	if rx.Frames != 3 || rx.KeyFrames != 2 || rx.Bytes != 60 || rx.KeyframeRequests != 1 || !rx.First.Equal(t0) ||
		rx.MaxGap != 67*time.Millisecond || rx.LastRaw != -1 || tx != (media.VideoTxStats{KeyframeRequests: 1}) {
		t.Errorf("rx %+v, tx %+v", rx, tx)
	}
	if rx, _ = l.VideoStats(); rx.Frames != 0 || !rx.First.Equal(t0) {
		t.Errorf("the next take: %+v", rx)
	}

	l.SendVideoTo(nil)
	c.PeerFrame(frame(true, 0, 133))
	if n, _ := out.got(); n != 2 {
		t.Error("a frame after SendVideoTo(nil)")
	}
}

// A refused video: nothing of the peer's reaches the sink, the counters or the source.
func TestRefuseVideo(t *testing.T) {
	c, l, _, requests := videoLeg(t)
	var out sink
	l.SendVideoTo(&out)
	l.RefuseVideo()
	answered(t, l)
	c.PeerCamera(true)
	c.PeerFrame(frame(true, 0, 0))
	c.PeerKeyRequest()
	if n, active := out.got(); n != 0 || len(active) != 0 || *requests != 0 {
		t.Errorf("%d frames, camera %v, %d requests", n, active, *requests)
	}
	if rx, tx := l.VideoStats(); rx.Frames != 0 || tx != (media.VideoTxStats{}) {
		t.Errorf("rx %+v, tx %+v", rx, tx)
	}
}

// matrixCam is the Matrix leg's video half: its camera answers a key frame request with
// one, and it records the peer's.
type matrixCam struct {
	bridge.Leg
	sink
	mu   sync.Mutex
	want bool
	to   media.VideoSink
	ask  func()
}

func (m *matrixCam) SendVideoTo(s media.VideoSink) { m.to = s }
func (m *matrixCam) RequestKeyframe()              { m.mu.Lock(); m.want = true; m.mu.Unlock() }
func (m *matrixCam) VideoIn(f func()) media.VideoSink {
	m.ask = f
	return m
}
func (m *matrixCam) Play(media.Source)      {}
func (m *matrixCam) AudioOut() media.Source { return nil }

// takeWant reports whether a key frame is due.
func (m *matrixCam) takeWant() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.want
	m.want = false
	return w
}

// An outgoing video call over a real endpoint: video both ways, camera states and key frame
// requests included, wired by the core's Connect.
func TestOutboundVideo(t *testing.T) {
	const wait = 15 * time.Second
	n, err := sigtest.NewNet(sigtest.NetOptions{Video: true, Devices: map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Accept}},
		Log: zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.InfoLevel)})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	call, err := n.Dial(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	l := sigleg.NewOutbound(call, zerolog.Nop())
	select {
	case <-l.Accepted():
	case <-time.After(wait):
		t.Fatal("never accepted")
	}
	mx := &matrixCam{}
	bridge.Connect(l, mx)

	peer := n.Device(1).Call()
	if !peer.Video() {
		t.Error("the callee's call is no video call")
	}
	var got sink // what the callee sees of our camera
	var wantKey sync.WaitGroup
	wantKey.Add(1)
	asked := sync.OnceFunc(wantKey.Done)
	peer.SetVideo(sig.VideoHandler{Frame: got.WriteVideo, Camera: got.SetVideoActive, KeyRequest: asked})
	select {
	case <-peer.Accepted():
	case <-time.After(wait):
		t.Fatal("the callee's accept never settled")
	}
	if err := peer.SetCamera(true); err != nil {
		t.Fatal(err)
	}

	// 30 fps each way until both have ten frames and the camera states.
	deadline := time.Now().Add(wait)
	i := 0
	step := func() {
		if time.Now().After(deadline) {
			a, as := got.got()
			b, bs := mx.got()
			t.Fatalf("to Signal %d frames, camera %v; to Matrix %d, camera %v", a, as, b, bs)
		}
		at := time.Now()
		f := media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(mx.takeWant(), 640, 360, 3000, 1), RTPTime: uint32(i * 2970), At: at}
		mx.to.WriteVideo(f)
		f.AU = vp8test.Frame(i%10 == 0, 320, 240, 3000, 2)
		if err := peer.SendVideo(f); err != nil {
			t.Fatal(err)
		}
		i++
		time.Sleep(33 * time.Millisecond)
	}
	for a, b := 0, 0; a < 10 || b < 10; step() {
		a, _ = got.got()
		b, _ = mx.got()
	}
	// The first frame of ours was none: the sink asked the Matrix camera for a key frame.
	for _, s := range []*sink{&got, &mx.sink} {
		s.mu.Lock()
		if !s.frames[0].Key() || !slices.Equal(s.active, []bool{true}) {
			t.Errorf("first frame key %v, camera %v", s.frames[0].Key(), s.active)
		}
		s.mu.Unlock()
	}
	mx.ask() // Element wants a key frame
	done := make(chan struct{})
	go func() { wantKey.Wait(); close(done) }()
	for !isClosed(done) {
		step()
	}
	mx.to.SetVideoActive(false)
	if err := peer.SetCamera(false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both cameras off", func() bool {
		_, a := got.got()
		_, b := mx.got()
		return slices.Equal(a, []bool{true, false}) && slices.Equal(b, []bool{true, false})
	})
	rx, tx := l.VideoStats()
	if rx.Frames < 10 || rx.KeyframeRequests != 1 || tx.Taken < 10 || tx.Errors != 0 || tx.OwnRequests != 1 ||
		tx.CameraOn != 1 || tx.CameraOff != 1 {
		t.Errorf("rx %+v, tx %+v", rx, tx)
	}
	if l.SendLimit() <= 0 {
		t.Errorf("SendLimit = %d", l.SendLimit())
	}
	l.Hangup("bye")
}
