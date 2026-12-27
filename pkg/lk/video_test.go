package lk

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// mainClip is pkg/media's WhatsApp-shaped test stream: 120 access units at 15 fps, IDRs
// with SPS+PPS at 0 and 60.
func mainClip(t *testing.T) [][]byte {
	t.Helper()
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) != 120 || !media.KeyFrame(aus[0]) || media.KeyFrame(aus[1]) || !media.KeyFrame(aus[60]) {
		t.Fatalf("clip: %d access units", len(aus))
	}
	return aus
}

// bare returns au without its SPS and PPS (an IDR as a keyframe request might bring it).
func bare(au []byte) []byte {
	var out []byte
	for _, n := range bytes.Split(au, []byte{0, 0, 0, 1})[1:] { // emulation prevention: no start code inside a NAL
		if typ := n[0] & 0x1f; typ != 7 && typ != 8 {
			out = append(append(out, 0, 0, 0, 1), n...)
		}
	}
	return out
}

type fakePub struct {
	sid string

	mu    sync.Mutex
	muted []bool // every SetMuted
}

func (p *fakePub) SID() string { return p.sid }

func (p *fakePub) SetMuted(m bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.muted = append(p.muted, m)
}

func (p *fakePub) states() []bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.muted)
}

// camFixture drives a camera's writer state synchronously: the test calls what run
// would (apply, frame, tick) with the time it chooses.
type camFixture struct {
	t    *testing.T
	c    *camera
	w    *fakeWriter
	pub  *fakePub
	reqs atomic.Int32 // requestKeyframe calls
	log  bytes.Buffer
	now  time.Time
	rtp  uint32
}

const frameGap = time.Second / 15

func newCamFixture(t *testing.T) *camFixture { return newCodecFixture(t, media.H264) }

func newCodecFixture(t *testing.T, codec media.VideoCodec) *camFixture {
	f := &camFixture{t: t, w: &fakeWriter{}, pub: &fakePub{sid: "TR_cam"}, now: time.Unix(1_700_000_000, 0), rtp: 3_000_000}
	f.c = newCamera(&media.FakeClock{}, codec, func() { f.reqs.Add(1) }, zerolog.New(&f.log))
	f.c.w = f.w
	f.c.enterNeedKey(f.now) // as run starts
	return f
}

// ready publishes and binds, as at join: muted, waiting for a key frame.
func (f *camFixture) ready() {
	f.c.setPublication(f.pub)
	f.c.onBind()
	f.c.apply(f.now)
}

// send hands au to the writer one frame interval after the previous one.
func (f *camFixture) send(au []byte) {
	f.now = f.now.Add(frameGap)
	f.rtp += 6000
	f.c.frame(media.VideoFrame{Codec: f.c.codec, AU: au, RTPTime: f.rtp, At: f.now}, f.now)
}

// pause moves time on without frames, ticking as run would.
func (f *camFixture) pause(d time.Duration) {
	for end := f.now.Add(d); f.now.Before(end); {
		f.now = f.now.Add(cameraTick)
		f.c.tick(f.now)
	}
}

func (f *camFixture) requests() int { return int(f.reqs.Swap(0)) }

func (f *camFixture) stats() VideoStats {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	return f.c.st
}

func (f *camFixture) written() [][]byte {
	var out [][]byte
	for _, s := range f.w.samples() {
		out = append(out, s.s.Data)
	}
	return out
}

func TestCameraFirstKeyFrame(t *testing.T) {
	clip := mainClip(t)
	f := newCamFixture(t)
	f.send(clip[0]) // before publish and bind
	f.ready()
	if got := f.pub.states(); !slices.Equal(got, []bool{true}) {
		t.Fatalf("publication mute calls %v before any frame, want [true]", got)
	}
	if n := f.requests(); n != 2 { // start, bind
		t.Fatalf("%d keyframe requests by the bind, want 2", n)
	}
	for _, au := range clip[1:9] { // P frames after the bind: dropped, asking again after 500 ms
		f.send(au)
	}
	if n := f.requests(); n != 1 {
		t.Fatalf("%d requests for 8 P frames in 533 ms, want 1", n)
	}
	if st := f.stats(); st.DroppedKey != 9 || st.Frames != 0 || !st.Muted || !st.Published || !st.Bound {
		t.Fatalf("stats before the key frame: %+v", st)
	}
	for _, au := range clip[60:63] {
		f.send(au)
	}
	if got := f.written(); len(got) != 3 || !bytes.Equal(got[0], clip[60]) {
		t.Fatalf("written %d frames, want the key frame and 2 after it", len(got))
	}
	if got := f.pub.states(); !slices.Equal(got, []bool{true, false}) {
		t.Fatalf("mute calls %v, want [true false]: the key frame unmutes", got)
	}
	if n := f.requests(); n != 1 { // the unmute's
		t.Fatalf("%d requests at the unmute, want 1", n)
	}
	if st := f.stats(); st.Frames != 3 || st.Muted || st.Mutes != 0 || st.SPSInserted != 0 {
		t.Fatalf("stats: %+v", st)
	}
	for _, line := range []string{"camera track published", "camera track bound", `"why":"start"`, "camera unmuted"} {
		if !strings.Contains(f.log.String(), line) {
			t.Errorf("log lacks %s:\n%s", line, f.log.String())
		}
	}
}

// A VP8 camera takes the same way, by VP8's key frames, and its frames are written as they
// are: bytes that look like NAL units inside one are no parameter sets.
func TestCameraVP8(t *testing.T) {
	clip := mainClip(t)
	inter := append(vp8test.Frame(false, 0, 0, 60, 2), clip[0]...)         // with an SPS and a PPS
	key := append(vp8test.Frame(true, 640, 360, 60, 1), bare(clip[60])...) // with an IDR that lacks them
	bad := key[:9]                                                         // no readable header: no key frame
	f := newCodecFixture(t, media.VP8)
	f.ready()
	f.requests()
	f.send(inter)
	f.send(bad)
	if st := f.stats(); st.DroppedKey != 2 || st.Frames != 0 || !st.Muted {
		t.Fatalf("before the key frame: %+v", st)
	}
	f.send(key)
	f.send(inter)
	if got := f.written(); len(got) != 2 || !bytes.Equal(got[0], key) || !bytes.Equal(got[1], inter) {
		t.Fatalf("%d frames written, or not the ones sent", len(got))
	}
	if st := f.stats(); st.Muted || st.SPSInserted != 0 || !slices.Equal(f.pub.states(), []bool{true, false}) {
		t.Fatalf("the key frame: %+v, mute calls %v", st, f.pub.states())
	}
	f.c.SetVideoActive(false)
	f.send(key)
	f.c.SetVideoActive(true)
	f.send(inter)
	if st := f.stats(); !st.Muted || st.DroppedOff != 1 || len(f.written()) != 2 {
		t.Fatalf("off, then on without a key frame: %+v", st)
	}
	f.send(key)
	if st := f.stats(); st.Muted || len(f.written()) != 3 {
		t.Fatalf("on again: %+v", st)
	}
}

// A VP8 track is published as VP8.
func TestPublishVideoVP8(t *testing.T) {
	r := newTestRoom(t)
	defer r.Close()
	p := &fakePublisher{r: r, mic: &fakePub{sid: "TR_mic"}, cam: &fakePub{sid: "TR_cam"}}
	if _, err := r.publishVideo(p, &media.FakeClock{}, "cam", media.VP8, nil); err != nil {
		t.Fatal(err)
	}
	if c := p.publishedCam.(*lksdk.LocalTrack).Codec(); c.MimeType != webrtc.MimeTypeVP8 || c.ClockRate != 90000 || c.SDPFmtpLine != "" {
		t.Errorf("published %+v", c)
	}
}

func TestCameraSPSRepair(t *testing.T) {
	clip := mainClip(t)
	f := newCamFixture(t)
	f.ready()
	f.send(clip[0])
	idr := bare(clip[60])
	f.send(idr)
	// x264 repeats the same SPS and PPS, so the repaired IDR is the clip's again.
	if got := f.written(); len(got) != 2 || !bytes.Equal(got[1], clip[60]) || f.stats().SPSInserted != 1 {
		t.Fatalf("bare IDR not repaired with the clip's SPS+PPS (%d written, %d inserted)", len(got), f.stats().SPSInserted)
	}
}

// Each sample carries the clock's time and the SDK's least duration, nothing else.
func TestCameraRTPTime(t *testing.T) {
	clip := mainClip(t)
	f := newCamFixture(t)
	f.ready()
	for _, au := range clip[:3] {
		f.send(au)
	}
	for i, s := range f.w.samples() {
		if s.s.Duration != time.Millisecond || !s.s.Timestamp.IsZero() || s.s.PacketTimestamp != uint32(1+6000*i) {
			t.Fatalf("sample %d: duration %v timestamp %v packet ts %d", i, s.s.Duration, s.s.Timestamp, s.s.PacketTimestamp)
		}
	}
}

// Every entry into "need key" asks once; while in it, P frames ask at most every
// keyframeRetry.
func TestCameraNeedKey(t *testing.T) {
	clip := mainClip(t)
	f := newCamFixture(t)
	f.ready()
	f.send(clip[0])
	f.requests()

	// Overflow: one request, then P frames are dropped until the key frame.
	f.c.overflow.Store(true)
	f.send(clip[1])
	if n := f.requests(); n != 1 || f.stats().DroppedKey != 1 {
		t.Fatalf("overflow: %d requests, %d dropped", n, f.stats().DroppedKey)
	}
	for _, au := range clip[2:18] { // 1.07 s of P frames
		f.send(au)
	}
	if n := f.requests(); n != 2 {
		t.Fatalf("1.07 s of P frames in need key: %d requests, want 2", n)
	}
	f.send(clip[60])
	f.send(clip[61])
	if n := f.requests(); n != 0 || len(f.written()) != 3 {
		t.Fatalf("after the key frame: %d requests, %d written", n, len(f.written()))
	}

	// A rebind (SDK restart): once.
	f.c.onBind()
	f.c.apply(f.now)
	if n := f.requests(); n != 1 {
		t.Fatalf("rebind: %d requests", n)
	}
	f.send(clip[0])
	f.requests()

	// Idle: muted after cameraIdle, one request; P frames that resume ask once more,
	// and the next key frame unmutes.
	f.pause(cameraIdle - cameraTick)
	if f.stats().Muted {
		t.Fatal("muted before cameraIdle")
	}
	f.pause(cameraTick)
	if st := f.stats(); !st.Muted || st.Mutes != 1 || f.requests() != 1 {
		t.Fatalf("idle: %+v", st)
	}
	f.pause(3 * time.Second)
	written := len(f.written())
	for _, au := range clip[1:6] { // 333 ms
		f.send(au)
	}
	if n := f.requests(); n != 1 {
		t.Fatalf("P frames after an idle mute: %d requests, want 1", n)
	}
	if st := f.stats(); !st.Muted || len(f.written()) != written { // only a written key frame unmutes (D17)
		t.Fatalf("P frames after an idle mute: muted %v, %d written", st.Muted, len(f.written())-written)
	}
	f.send(clip[60])
	if st := f.stats(); st.Muted || !strings.Contains(f.log.String(), `"why":"idle"`) {
		t.Fatalf("key frame after idle: %+v", st)
	}
}

func TestCameraOffLatch(t *testing.T) {
	clip := mainClip(t)
	f := newCamFixture(t)
	f.ready()
	f.send(clip[0])
	f.send(clip[1])
	f.requests()

	// A camera-off stanza mutes at once; frames, key frames too, are dropped.
	f.c.SetVideoActive(false)
	f.send(clip[2])
	f.send(clip[60])
	if st := f.stats(); !st.Muted || st.Mutes != 1 || st.DroppedOff != 2 || len(f.written()) != 2 {
		t.Fatalf("camera off: %+v", st)
	}
	if !strings.Contains(f.log.String(), `"why":"camera_off"`) {
		t.Fatal("no camera_off mute line")
	}

	// On, then the IDR right after it: written, unmuted.
	f.c.SetVideoActive(true)
	f.send(clip[60])
	if st := f.stats(); st.Muted || len(f.written()) != 3 {
		t.Fatalf("on + IDR: %+v", st)
	}
	if n := f.requests(); n != 2 { // the latch cleared (need key), the unmute
		t.Fatalf("on + IDR: %d requests, want 2", n)
	}

	// Off with no "on" ever: a key frame sooner than cameraIdle stays dropped, one
	// cameraIdle after the latch it ends it.
	f.c.SetVideoActive(false)
	f.c.apply(f.now)
	f.pause(cameraIdle - time.Second)
	f.send(clip[0])
	if f.stats().DroppedOff != 3 {
		t.Fatal("early key frame not dropped")
	}
	f.pause(time.Second)
	f.send(clip[0])
	if st := f.stats(); st.Muted || st.DroppedOff != 3 || len(f.written()) != 4 {
		t.Fatalf("late key frame: %+v", st)
	}

	// The value repeats: each call counts, so a second off moves the escape on.
	f.c.SetVideoActive(false)
	f.c.apply(f.now)
	f.pause(cameraIdle - time.Second)
	f.c.SetVideoActive(false)
	f.c.apply(f.now)
	f.pause(time.Second)
	f.send(clip[0])
	if f.stats().DroppedOff != 4 {
		t.Fatal("a repeated off did not restart the latch")
	}

	// On while not latched changes nothing (a 4 after an accepted upgrade).
	g := newCamFixture(t)
	g.ready()
	g.send(clip[0])
	g.requests()
	g.c.SetVideoActive(true)
	g.send(clip[1])
	if g.requests() != 0 || len(g.written()) != 2 {
		t.Fatal("on without a latch dropped a frame or asked for a key frame")
	}
}

func TestCameraRepublish(t *testing.T) {
	clip := mainClip(t)
	for _, streaming := range []bool{false, true} {
		f := newCamFixture(t)
		f.ready()
		if streaming {
			f.send(clip[0])
		}
		f.requests()
		again := &fakePub{sid: "TR_cam2"}
		f.c.setPublication(again)
		f.c.onBind() // together: one entry
		f.c.apply(f.now)
		if got := again.states(); !slices.Equal(got, []bool{!streaming}) {
			t.Errorf("streaming %v: the republished track got mute calls %v", streaming, got)
		}
		if n := f.requests(); n != 1 || !f.c.needKey {
			t.Errorf("streaming %v: %d requests, need key %v", streaming, n, f.c.needKey)
		}
		if !strings.Contains(f.log.String(), "camera track republished") {
			t.Error("no republish line")
		}
	}
}

func TestCameraBindTimeout(t *testing.T) {
	for _, c := range []struct {
		codec media.VideoCodec
		name  string
		bind  bool
	}{{media.H264, "H.264", false}, {media.VP8, "VP8", false}, {media.H264, "H.264", true}} {
		f := newCodecFixture(t, c.codec)
		f.c.setPublication(f.pub)
		f.c.apply(f.now)
		if c.bind {
			f.c.onBind()
			f.c.apply(f.now)
		}
		f.pause(cameraBindTimeout - cameraTick)
		if strings.Contains(f.log.String(), "not bound") {
			t.Fatal("bind error before the timeout")
		}
		f.pause(time.Minute)
		if got := strings.Count(f.log.String(), "camera track not bound after 5s: does the SFU accept "+c.name+" ("); got != map[bool]int{false: 1, true: 0}[c.bind] {
			t.Errorf("%s, bound %v: %d bind errors\n%s", c.name, c.bind, got, f.log.String())
		}
	}
}

func TestCameraRTCP(t *testing.T) {
	f := newCamFixture(t)
	f.requests()
	for _, p := range []rtcp.Packet{&rtcp.PictureLossIndication{}, &rtcp.FullIntraRequest{}, &rtcp.ReceiverReport{},
		&rtcp.TransportLayerNack{}} {
		f.c.onRTCP(p)
	}
	if n, st := f.requests(), f.stats(); n != 2 || st.KeyframeRequests != 2 {
		t.Fatalf("PLI + FIR + RR + NACK: %d requests, %d counted", n, st.KeyframeRequests)
	}
}

func TestCameraWriteErrors(t *testing.T) {
	clip := mainClip(t)
	f := newCamFixture(t)
	f.ready()
	f.w.fail = errors.New("closed pipe")
	f.send(clip[0])
	f.send(clip[1])
	if st := f.stats(); st.Errors != 2 || st.Frames != 0 || !st.Muted ||
		strings.Count(f.log.String(), "sending video frame failed") != 1 {
		t.Fatalf("errors: %+v\n%s", st, f.log.String())
	}
}

func TestCameraOverflowAndTake(t *testing.T) {
	f := newCamFixture(t)
	for range cameraQueue + 2 { // no writer running: the queue fills
		f.c.WriteVideo(media.VideoFrame{})
	}
	st := f.c.take()
	if st.DroppedOverflow != 2 || !f.c.overflow.Load() {
		t.Fatalf("overflow: %+v", st)
	}
	f.c.subscribed()
	f.c.update(func(st *VideoStats) { st.Published, st.Bound, st.Frames = true, true, 5 })
	if st := f.c.take(); st.Frames != 5 || !st.Subscribed {
		t.Fatalf("take: %+v", st)
	}
	if st := f.c.take(); st.Frames != 0 || !st.Published || !st.Bound || !st.Muted || !st.Subscribed {
		t.Fatalf("second take must keep only the states: %+v", st)
	}
}

// fakePublisher stands in for the SDK's LocalParticipant: like it, it calls
// OnLocalTrackPublished synchronously inside PublishTrack, here first for a microphone
// publication and then for the camera's.
type fakePublisher struct {
	r            *Room
	mic, cam     *fakePub
	micTrack     webrtc.TrackLocal
	err          error
	publishedCam webrtc.TrackLocal
}

func (p *fakePublisher) PublishTrack(track webrtc.TrackLocal, opts *lksdk.TrackPublicationOptions,
	_ ...lksdk.LocalTrackPublishOption) (*lksdk.LocalTrackPublication, error) {
	if p.err != nil {
		return nil, p.err
	}
	p.r.localTrackPublished(p.micTrack, p.mic)
	p.r.localTrackPublished(track, p.cam)
	p.publishedCam = track
	return nil, nil
}

func newTestRoom(t *testing.T) *Room {
	r := &Room{o: Options{Log: zerolog.Nop()}, bound: make(chan struct{}), heard: make(chan struct{}), done: make(chan struct{})}
	r.lk = lksdk.NewRoom(r.callbacks())
	return r
}

func TestPublishVideo(t *testing.T) {
	clip := mainClip(t)
	r := newTestRoom(t)
	micTrack, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2})
	if err != nil {
		t.Fatal(err)
	}
	p := &fakePublisher{r: r, mic: &fakePub{sid: "TR_mic"}, cam: &fakePub{sid: "TR_cam"}, micTrack: micTrack}
	clk := &media.FakeClock{}
	var reqs atomic.Int32
	sink, err := r.publishVideo(p, clk, "rtc-bridge camera", media.H264, func() { reqs.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	if lt, ok := p.publishedCam.(*lksdk.LocalTrack); !ok || lt.Codec().SDPFmtpLine != cameraCodecs[media.H264].SDPFmtpLine ||
		!strings.Contains(lt.Codec().SDPFmtpLine, "packetization-mode=1;profile-level-id=42e01f") {
		t.Fatalf("published %T %+v", p.publishedCam, p.publishedCam)
	}
	waitFor(t, func() bool { return slices.Equal(p.cam.states(), []bool{true}) })
	if len(p.mic.states()) != 0 {
		t.Fatal("the camera writer took the microphone's publication")
	}
	if _, err := r.publishVideo(p, clk, "again", media.H264, nil); err == nil {
		t.Fatal("a second PublishVideo succeeded")
	}

	// A subscription is the camera's or the microphone's, by track.
	cb := r.callbacks()
	cb.OnLocalTrackSubscribed(lksdk.NewLocalTrackPublication(lksdk.TrackKindVideo, p.publishedCam.(*lksdk.LocalTrack),
		lksdk.TrackPublicationOptions{}, nil, nil), nil)
	if st := r.Take(); !st.OurCamera.Subscribed || st.RemoteSubscribedToUs || !st.OurCamera.Published || !st.OurCamera.Muted {
		t.Fatalf("camera subscribed: %+v", st.OurCamera)
	}
	for range 2 { // a second listener is nothing new
		cb.OnLocalTrackSubscribed(lksdk.NewLocalTrackPublication(lksdk.TrackKindAudio, micTrack,
			lksdk.TrackPublicationOptions{}, nil, nil), nil)
	}
	if !r.Take().RemoteSubscribedToUs {
		t.Fatal("microphone subscription not counted")
	}

	// Close waits for at most the frame being written (a slow write) and drops the
	// queue; every later write and publication is ignored without a keyframe request.
	const delay = 80 * time.Millisecond
	w := &fakeWriter{delay: delay}
	cam := r.camera
	cam.w = w
	cam.onBind()
	waitFor(t, func() bool { return r.Take().OurCamera.Bound })
	sink.WriteVideo(media.VideoFrame{AU: clip[0], RTPTime: 1, At: time.Now()})
	waitFor(t, func() bool { return len(w.samples()) > 0 })
	start := time.Now()
	for i := 1; i <= 4; i++ { // one being written, three queued behind it
		sink.WriteVideo(media.VideoFrame{AU: clip[i], RTPTime: uint32(1 + 6000*i), At: time.Now()})
	}
	time.Sleep(10 * time.Millisecond) // the writer is on clip[1]
	r.Close()
	if d := time.Since(start); d > 2*delay {
		t.Errorf("Close took %v with a %v write in flight", d, delay)
	}
	if n := len(w.samples()); n != 2 {
		t.Errorf("%d frames written, want 2 (the first, and the one in flight at Close)", n)
	}
	reqs.Store(0)
	queued := len(cam.frames)
	sink.WriteVideo(media.VideoFrame{AU: clip[60], RTPTime: 12001, At: time.Now()})
	sink.SetVideoActive(false)
	late := &fakePub{sid: "TR_late"}
	r.localTrackPublished(p.publishedCam, late)
	cam.onRTCP(&rtcp.ReceiverReport{})
	time.Sleep(20 * time.Millisecond)
	if reqs.Load() != 0 || len(late.states()) != 0 || len(cam.frames) != queued {
		t.Fatalf("after Close: %d requests, late publication muted %v, %d queued", reqs.Load(), late.states(), len(cam.frames)-queued)
	}
}

func TestPublishVideoFails(t *testing.T) {
	r := newTestRoom(t)
	clk := &media.FakeClock{}
	_, err := r.publishVideo(&fakePublisher{r: r, err: errors.New("track publication timed out")}, clk, "cam", media.H264, nil)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("err = %v", err)
	}
	if r.camera != nil || clk.Tickers() != 0 || r.Take().OurCamera.Published {
		t.Fatal("a failed publish left the camera registered or its writer running")
	}
	start := time.Now()
	r.Close()
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Errorf("Close took %v", d)
	}
	if _, err := r.publishVideo(&fakePublisher{r: r}, clk, "cam", media.H264, nil); err == nil {
		t.Fatal("publish after Close succeeded")
	}
}
