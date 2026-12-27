package bridge

import (
	"cmp"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/internal/fakeffmpeg"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/rotate"
)

// tileCam is a tile's camera track: which frames it got, by their RTP time, the camera
// states, and how often it was stopped.
type tileCam struct {
	mu     sync.Mutex
	frames []uint32
	states []bool
	stops  int
}

func (c *tileCam) WriteVideo(f media.VideoFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frames = append(c.frames, f.RTPTime)
}

func (c *tileCam) SetVideoActive(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.states = append(c.states, on)
}

func (c *tileCam) StopVideo() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stops++
	c.frames = nil // whoever counts these saw the showing that ended
}

func (c *tileCam) take() []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.frames
	c.frames = nil
	return f
}

// film is a frame of p's camera, numbered n.
func (p *crowdPerson) film(n uint32) {
	p.cam.WriteVideo(media.VideoFrame{RTPTime: n, At: time.Now()})
}

// A person's camera is on their tile alone, with its states, and the tile's key frame
// requests reach that person alone (m8b-plan 4.2). When they leave it ends.
func TestTileCamera(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		a, b := c.person("A"), c.person("B")
		c.enter(a, b)
		a.film(1)
		b.film(2)
		a.film(3)
		a.cam.SetVideoActive(false)
		A, B := c.call("A"), c.call("B")
		if x, y := A.cam.take(), B.cam.take(); !slices.Equal(x, []uint32{1, 3}) || !slices.Equal(y, []uint32{2}) {
			t.Errorf("A's tile shows %v, B's %v", x, y)
		}
		if len(A.cam.states) != 1 || A.cam.states[0] || len(B.cam.states) != 0 {
			t.Errorf("A's tile was told %v, B's %v; want A's alone, off", A.cam.states, B.cam.states)
		}
		B.ask()
		if a.asked.Load() != 0 || b.asked.Load() != 1 {
			t.Errorf("A was asked %d times, B %d", a.asked.Load(), b.asked.Load())
		}
		if s := bot.Stats().Tiles; s.Cameras != 2 || s.Waited != 0 {
			t.Errorf("stats %+v", s)
		}
		c.leave(a)
		time.Sleep(tileGrace + time.Second)
		synctest.Wait()
		a.film(4)
		if got := A.cam.take(); len(got) != 0 {
			t.Errorf("a tile that closed got %v", got)
		}
		c.enter(a) // with a new tile
		a.film(5)
		if got := c.call("A").cam.take(); !slices.Equal(got, []uint32{5}) {
			t.Errorf("the new tile shows %v", got)
		}
	})
}

// Six cameras are shown, in the order they came; the next one waits and moves up when one
// of them has been off for 5 s or its person left. Whoever was off that long and comes back
// stands at the end.
func TestTileCameraPlaces(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		var all []*crowdPerson
		for _, name := range []string{"A", "B", "C", "D", "E", "F", "G", "H"} {
			all = append(all, c.person(name))
		}
		c.enter(all...)
		time.Sleep(time.Second)
		synctest.Wait()
		// film lets these people's cameras send for d and returns whose is shown at its end.
		film := func(d time.Duration, names string) string {
			for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
				for _, p := range all {
					c.call(p.name).cam.take()
				}
				for _, name := range names {
					all[name-'A'].film(1)
				}
			}
			shown := ""
			for _, p := range all {
				if len(c.call(p.name).cam.take()) > 0 {
					shown += p.name
				}
			}
			return shown
		}
		check := func(what, got, want string) {
			t.Helper()
			if got != want {
				t.Errorf("%s: %s shown, want %s", what, got, want)
			}
		}
		check("H first, then all but G", film(time.Second, "HABCDEF"), "ABCDEH")
		check("all eight", film(10*time.Second, "GABCDEFH"), "ABCDEH")
		if s := bot.Stats().Tiles; s.Cameras != 6 || s.Waited != 2 {
			t.Errorf("stats %+v, want 6 cameras and 2 that waited", s)
		}
		check("C off for less than 5 s", film(4500*time.Millisecond, "ABDEFGH"), "ABDEH")
		check("C on again", film(time.Second, "ABCDEFGH"), "ABCDEH")
		stops := func() (n int) {
			for _, p := range all {
				n += c.call(p.name).cam.stops
			}
			return n
		}
		if n := stops(); n != 0 {
			t.Errorf("%d showings stopped before any camera was off for 5 s", n)
		}
		check("C off", film(6*time.Second, "ABDEFGH"), "ABDEFH")
		if n := stops(); n != 1 || c.call("C").cam.stops != 1 {
			t.Errorf("%d showings stopped, C's %d times, want C's once", n, c.call("C").cam.stops)
		}
		check("C back", film(time.Second, "ABCDEFGH"), "ABDEFH")
		c.leave(all[0])
		check("A leaves with the camera on", film(tileGrace+2*time.Second, "ABCDEFGH"), "BDEFGH")
		if s := bot.Stats().Tiles; s.Cameras != 6 || s.Waited != 1 {
			t.Errorf("stats %+v, want 6 cameras and C that waited again", s)
		}
		time.Sleep(media.CameraIdle)
		bot.Stats()
		if s := bot.Stats().Tiles; s.Cameras != 0 {
			t.Errorf("all cameras off: stats %+v", s)
		}
		if n := stops(); n != 8 { // C, A, and the six at the end
			t.Errorf("%d showings stopped, want 8: as many as were shown", n)
		}
		if n := len(logs.lines("a person's camera waits for a place")); n != 3 {
			t.Errorf("%d lines of a camera that waits, want 3", n)
		}
		if n := len(logs.lines("a person's camera is on their tile")); n != 8 { // six, F, G
			t.Errorf("%d lines of a camera that is shown, want 8", n)
		}
	})
}

// What a showing was like is logged when it ends, per person: the frame rate while the camera
// sent, and how long a key frame request waited for its answer (docs/m8.md block 10).
func TestTileCameraLine(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		a, b := c.person("A"), c.person("B")
		c.enter(a, b)
		key := []byte{0, 0, 0, 1, 0x65, 0}
		// Ten seconds at 10 fps: a request after 2 s, answered 300 ms later, and one repeated
		// after 5 s that is answered 700 ms after the first.
		c.call("A").ask() // not shown yet: not counted
		for n := range 101 {
			f := media.VideoFrame{RTPTime: uint32(n), At: time.Now()}
			if n == 0 || n == 23 || n == 57 {
				f.AU = key
			}
			a.cam.WriteVideo(f)
			if n == 20 || n == 50 || n == 53 {
				c.call("A").ask()
			}
			time.Sleep(100 * time.Millisecond)
		}
		// B's request is never answered.
		b.film(1)
		c.call("B").ask()
		time.Sleep(4 * time.Second)
		b.film(2)
		c.leave(b)
		time.Sleep(tileGrace + time.Second)
		synctest.Wait()
		bot.Stats()
		got := logs.lines("a person's camera is off their tile")
		if len(got) != 2 {
			t.Fatalf("%d lines, want A's and B's: %v", len(got), got)
		}
		slices.SortFunc(got, func(x, y map[string]any) int { return cmp.Compare(x["person"].(float64), y["person"].(float64)) })
		for i, want := range []map[string]any{
			{"shown_s": 10.0, "frames": 101.0, "fps": 10.0, "key_frames": 3.0, "key_requests": 3.0, "key_wait_max_ms": 700.0},
			{"shown_s": 4.0, "frames": 2.0, "key_frames": 0.0, "key_requests": 1.0, "key_wait_max_ms": 4000.0},
		} {
			for k, v := range want {
				if got[i][k] != v {
					t.Errorf("line %d: %s = %v, want %v", i, k, got[i][k], v)
				}
			}
		}
	})
}

// A camera that comes back in mid-stream, after it waited for a place or from the person's
// other device, starts at a key frame, though its tile had an ffmpeg turning it before; and
// no ffmpeg runs for a camera that is off, so there is one per place at most.
func TestTileCameraBackInMidStream(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg")
	}
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	clip := media.SplitAccessUnits(data) // key frames: 0 and 60
	var line cameras
	at := time.Unix(1000, 0)
	who := &crowdPerson{}
	place := line.place(who, zerolog.Nop())
	shown := &tileCam{}
	stage := rotate.New(shown, place.RequestKeyframe, zerolog.Nop())
	defer stage.Close()
	var tile media.VideoSwitch // as matrixCall's VideoIn
	tile.Set(stage)
	place.SendVideoTo(&tile)
	n := uint32(0)
	film := func(au []byte) {
		n++
		at = at.Add(66 * time.Millisecond)
		who.cam.WriteVideo(media.VideoFrame{AU: au, RTPTime: n, At: at, Orientation: 1})
		time.Sleep(10 * time.Millisecond)
	}
	out := func(what string, want int) []uint32 {
		t.Helper()
		var got []uint32
		for end := time.Now().Add(5 * time.Second); len(got) < want && time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			got = append(got, shown.take()...)
		}
		if len(got) != want {
			t.Fatalf("%s: %d frames shown, want %d", what, len(got), want)
		}
		return got
	}
	noFFmpeg := func() {
		t.Helper()
		var kids []string
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if kids, _ = fakeffmpeg.Children(); len(kids) == 0 {
				return
			}
		}
		t.Errorf("%d ffmpeg processes for a camera that is off", len(kids))
	}
	for _, au := range clip[:20] {
		film(au)
	}
	out("the first showing", 20)

	// Off for 6 s: six others take the places, and the first frames back, a key frame among
	// them, only wait.
	at = at.Add(6 * time.Second)
	var others []*crowdPerson
	for range maxCameras {
		o := &crowdPerson{}
		line.place(o, zerolog.Nop()).SendVideoTo(&tileCam{})
		others = append(others, o)
		o.cam.WriteVideo(media.VideoFrame{At: at})
	}
	noFFmpeg()
	for _, au := range clip[:20] {
		film(au)
	}
	at = at.Add(4 * time.Second) // the others are off, this one paused for less than 5 s
	asked := who.asked.Load()
	for _, au := range clip[20:60] {
		film(au)
	}
	time.Sleep(300 * time.Millisecond)
	if got := shown.take(); len(got) != 0 {
		t.Errorf("%d frames shown without their reference picture", len(got))
	}
	if who.asked.Load() == asked {
		t.Error("nobody asked for a key frame")
	}
	first := n + 1
	for _, au := range clip[60:80] {
		film(au)
	}
	if got := out("the second showing", 20); got[0] != first {
		t.Errorf("starts with frame %d, want the key frame %d", got[0], first)
	}

	// Another device goes on after media.CameraIdle.
	at = at.Add(media.CameraIdle)
	for _, au := range clip[40:60] {
		film(au)
	}
	first = n + 1
	film(clip[60])
	if got := out("the other device", 1); got[0] != first {
		t.Errorf("starts with frame %d, want the key frame %d", got[0], first)
	}

	line.take(at.Add(media.CameraIdle)) // nobody films: the stats end the showing
	noFFmpeg()
}

// A tile asks for key frames from inside its WriteVideo, under its own lock, while another
// goroutine ends showings.
func TestTileCameraAsksWhileOthersStop(t *testing.T) {
	var line cameras
	who := &crowdPerson{}
	place := line.place(who, zerolog.Nop())
	var tile media.VideoSwitch
	tile.Set(sinkFunc(func(f media.VideoFrame) {
		go line.take(f.At.Add(media.CameraIdle))
		time.Sleep(50 * time.Millisecond) // take is at the tile's lock now
		place.RequestKeyframe()
	}))
	place.SendVideoTo(&tile)
	done := make(chan struct{})
	go func() {
		defer close(done)
		who.film(1)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a key frame request and the end of a showing wait for each other")
	}
}

type sinkFunc func(media.VideoFrame)

func (f sinkFunc) WriteVideo(v media.VideoFrame) { f(v) }
func (sinkFunc) SetVideoActive(bool)             {}

// Tiles joined with VideoNone show no camera and count none.
func TestTileCameraVideoNone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCrowd()
		bot, _, _ := newTestCall(t, nil, nil)
		bot.person, bot.personVideo = c.join, VideoNone
		bot.ShowPeople(c)
		defer bot.Hangup("over")
		a := c.person("A")
		c.enter(a)
		a.film(1)
		if l := c.call("A"); l.video != VideoNone || len(l.cam.take()) != 0 || bot.Stats().Tiles.Cameras != 0 {
			t.Error("a tile without video shows a camera")
		}
	})
}
