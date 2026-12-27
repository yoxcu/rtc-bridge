package media

import (
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// videoRecorder is a VideoSink that keeps what it was given.
type videoRecorder struct {
	frames []VideoFrame
	active []bool
}

func (r *videoRecorder) WriteVideo(f VideoFrame) { r.frames = append(r.frames, f) }
func (r *videoRecorder) SetVideoActive(on bool)  { r.active = append(r.active, on) }

func TestVideoSwitch(t *testing.T) {
	var s VideoSwitch
	s.WriteVideo(VideoFrame{RTPTime: 1}) // none set: dropped
	s.SetVideoActive(false)
	a, b := &videoRecorder{}, &videoRecorder{}
	s.Set(a)
	s.WriteVideo(VideoFrame{RTPTime: 2, Orientation: 1})
	s.SetVideoActive(true)
	s.Set(b)
	s.WriteVideo(VideoFrame{RTPTime: 3})
	s.Set(nil)
	s.WriteVideo(VideoFrame{RTPTime: 4})
	s.SetVideoActive(false)
	if len(a.frames) != 1 || a.frames[0].RTPTime != 2 || a.frames[0].Orientation != 1 ||
		len(a.active) != 1 || !a.active[0] {
		t.Errorf("first sink got %+v, %v", a.frames, a.active)
	}
	if len(b.frames) != 1 || b.frames[0].RTPTime != 3 || len(b.active) != 0 {
		t.Errorf("second sink got %+v, %v", b.frames, b.active)
	}
}

// A replaced sink is not called once Set returns; run with -race.
func TestVideoSwitchConcurrentSet(t *testing.T) {
	var s VideoSwitch
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 1000 {
			s.WriteVideo(VideoFrame{})
			s.SetVideoActive(true)
		}
	})
	for range 100 {
		s.Set(&videoRecorder{})
	}
	wg.Wait()
	old := &videoRecorder{}
	s.Set(old)
	s.Set(&videoRecorder{})
	s.WriteVideo(VideoFrame{})
	if len(old.frames) != 0 {
		t.Error("replaced sink was written")
	}
}

// Seal tells the sink its camera is off, then drops everything, also a later Set's sink;
// a second Seal changes nothing.
func TestVideoSwitchSeal(t *testing.T) {
	var s VideoSwitch
	a, later := &videoRecorder{}, &videoRecorder{}
	s.Set(a)
	s.WriteVideo(VideoFrame{RTPTime: 1})
	s.Seal()
	s.WriteVideo(VideoFrame{RTPTime: 2})
	s.SetVideoActive(true)
	s.Set(later)
	s.WriteVideo(VideoFrame{RTPTime: 3})
	s.SetVideoActive(true)
	s.Seal()
	if len(a.frames) != 1 || a.frames[0].RTPTime != 1 || len(a.active) != 1 || a.active[0] {
		t.Errorf("the sink got %+v, %v; want frame 1, then off", a.frames, a.active)
	}
	if len(later.frames) != 0 || len(later.active) != 0 {
		t.Errorf("a sink set after Seal got %+v, %v", later.frames, later.active)
	}
	var empty VideoSwitch // nothing set: nothing to tell
	empty.Seal()
	empty.WriteVideo(VideoFrame{})
}

// Kept keeps the times, the last values, VideoCall and Upgrades, and zeroes the counters.
func TestVideoRxStatsKept(t *testing.T) {
	at := time.Unix(1000, 0)
	s := VideoRxStats{Frames: 3, Bytes: 9, KeyFrames: 1, MaxGap: time.Second, First: at, FirstKey: at.Add(1),
		Last: at.Add(2), VideoOn: at.Add(3), VideoCall: true, Upgrades: 2, Orientation: 1, RTPOrientation: 1,
		StanzaOrientation: 3, States: 4, LastRaw: 6, CameraOff: true, KeyframeRequests: 5}
	want := VideoRxStats{First: at, FirstKey: at.Add(1), Last: at.Add(2), VideoOn: at.Add(3), VideoCall: true,
		Upgrades: 2, Orientation: 1, RTPOrientation: 1, StanzaOrientation: 3, LastRaw: 6}
	if got := s.Kept(); got != want {
		t.Errorf("Kept() = %+v, want %+v", got, want)
	}
}

// Add sums the counters and keeps the outer times; the last frame's values are the later
// frame's, a stanza's those of the camera that got one.
func TestVideoRxStatsAdd(t *testing.T) {
	at := func(s int) time.Time { return time.Unix(int64(1000+s), 0) }
	call := VideoRxStats{VideoOn: at(0), VideoCall: true, States: 2, StanzaOrientation: 1, LastRaw: 6, CameraOff: true,
		Orientation: -1, RTPOrientation: -1, Upgrades: 1}
	early := VideoRxStats{Frames: 3, Bytes: 9, KeyFrames: 1, MaxGap: 4 * time.Second, First: at(1), FirstKey: at(3), Last: at(9),
		Orientation: 3, RTPOrientation: 1, StanzaOrientation: -1, LastRaw: -1, KeyframeRequests: 2}
	late := VideoRxStats{Frames: 5, Bytes: 10, KeyFrames: 2, MaxGap: time.Second, First: at(2), FirstKey: at(2), Last: at(5),
		Orientation: 0, RTPOrientation: 0, StanzaOrientation: -1, LastRaw: -1, KeyframeRequests: 1}
	want := VideoRxStats{Frames: 8, Bytes: 19, KeyFrames: 3, MaxGap: 4 * time.Second, First: at(1), FirstKey: at(2), Last: at(9),
		VideoOn: at(0), VideoCall: true, Upgrades: 1, Orientation: 3, RTPOrientation: 1, StanzaOrientation: 1, States: 2, LastRaw: 6,
		CameraOff: true, KeyframeRequests: 3}
	for _, order := range [][]VideoRxStats{{call, early, late}, {late, early, call}} {
		got := order[0]
		got.Add(order[1])
		got.Add(order[2])
		if got != want {
			t.Errorf("%+v, want %+v", got, want)
		}
	}
}

// Key and Size follow the codec: the zero one is H.264.
func TestVideoFrameKeySize(t *testing.T) {
	data, err := os.ReadFile("testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	h264 := SplitAccessUnits(data)
	for _, c := range []struct {
		name string
		f    VideoFrame
		key  bool
		w, h int // 0 = no size
	}{
		{"H.264 IDR", VideoFrame{AU: h264[0]}, true, 320, 212},
		{"H.264 P frame", VideoFrame{AU: h264[1]}, false, 0, 0},
		{"H.264 IDR without an SPS", VideoFrame{AU: []byte{0, 0, 0, 1, 0x65, 0x88}}, true, 0, 0},
		{"VP8 key frame", VideoFrame{Codec: VP8, AU: vp8test.Frame(true, 360, 640, 50, 7)}, true, 360, 640},
		{"VP8 inter frame", VideoFrame{Codec: VP8, AU: vp8test.Frame(false, 0, 0, 50, 7)}, false, 0, 0},
		{"VP8 key frame cut off in its header", VideoFrame{Codec: VP8, AU: vp8test.Frame(true, 360, 640, 50, 7)[:9]}, false, 0, 0},
		{"VP8 read as H.264", VideoFrame{AU: vp8test.Frame(true, 360, 640, 50, 7)}, false, 0, 0},
		{"H.264 read as VP8", VideoFrame{Codec: VP8, AU: h264[0]}, false, 0, 0},
		{"nothing", VideoFrame{Codec: VP8}, false, 0, 0},
	} {
		w, h, ok := c.f.Size()
		if c.f.Key() != c.key || w != c.w || h != c.h || ok != (c.w > 0) {
			t.Errorf("%s: key %v, size %dx%d %v; want %v, %dx%d", c.name, c.f.Key(), w, h, ok, c.key, c.w, c.h)
		}
	}
}

func TestVideoClock(t *testing.T) {
	const gap = time.Second / 15
	var c VideoClock
	at := time.Unix(1000, 0)
	var ts []uint32
	next := func(rtp uint32, after time.Duration) {
		at = at.Add(after)
		ts = append(ts, c.Next(VideoFrame{RTPTime: rtp, At: at}))
	}
	next(1000, 0)
	next(7000, gap)                  // +6000: the sender's delta, exactly
	next(13000, gap)                 // +6000
	next(13000+900_000, gap)         // the sender jumps 10 s (new SSRC): arrival, 6000
	next(13000, gap)                 // backwards: arrival
	next(13000, 20*time.Millisecond) // same RTP time: arrival, 1800
	next(14000, 0)                   // sender +1000 while arrival says 0: within 500 ms, sender's
	next(14000, 0)                   // nothing at all: the 1 ms floor
	c.ts = ^uint32(0) - 5999         // the counter wraps through 0
	next(20000, gap)
	if want := []uint32{1, 6001, 12001, 18001, 24001, 25801, 26801, 26891, 1}; !slices.Equal(ts, want) {
		t.Fatalf("times %v, want %v", ts, want)
	}
}

// Count takes the times from the frames' arrivals and keeps the first ones across takes.
func TestVideoRxStatsCount(t *testing.T) {
	t0 := time.Unix(1000, 0)
	s := VideoRxStats{Orientation: -1}
	inter, key := vp8test.Frame(false, 0, 0, 20, 7), vp8test.Frame(true, 640, 360, 100, 7)
	s.Count(VideoFrame{Codec: VP8, AU: inter, At: t0})
	s.Count(VideoFrame{Codec: VP8, AU: key, At: t0.Add(300 * time.Millisecond), Orientation: 1})
	s.Count(VideoFrame{Codec: VP8, AU: inter, At: t0.Add(350 * time.Millisecond), Orientation: 3})
	want := VideoRxStats{Frames: 3, Bytes: 140, KeyFrames: 1, MaxGap: 300 * time.Millisecond, First: t0,
		FirstKey: t0.Add(300 * time.Millisecond), Last: t0.Add(350 * time.Millisecond), Orientation: 3}
	if s != want {
		t.Errorf("%+v, want %+v", s, want)
	}
	s = s.Kept()
	s.Count(VideoFrame{Codec: VP8, AU: key, At: t0.Add(time.Second), Orientation: 3})
	want = VideoRxStats{Frames: 1, Bytes: 100, KeyFrames: 1, MaxGap: 650 * time.Millisecond, First: want.First,
		FirstKey: want.FirstKey, Last: t0.Add(time.Second), Orientation: 3}
	if s != want {
		t.Errorf("after a take: %+v, want %+v", s, want)
	}
}
