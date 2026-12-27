package transcode

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The tests with the real ffmpeg (m7-plan §6.1), on S0a's clips: skipped without ffmpeg,
// its libx264, its vp8 decoder or its ivf demuxer (the standalone image's build stage
// has none of them).

// realFFmpeg skips the test unless ffmpeg can run the stage's line.
func realFFmpeg(t *testing.T) {
	t.Helper()
	for _, bin := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skip("no " + bin)
		}
	}
	for what, args := range map[string][]string{" libx264 ": {"-encoders"}, " vp8 ": {"-decoders"},
		" ivf ": {"-demuxers"}} {
		out, err := exec.Command("ffmpeg", append([]string{"-hide_banner"}, args...)...).Output()
		if err != nil || !bytes.Contains(out, []byte(what)) {
			t.Skipf("ffmpeg without%s", what)
		}
	}
}

// readClip reads a VP8 IVF file as the stage's frames.
func readClip(t *testing.T, path string) []media.VideoFrame {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	clip, err := media.ParseIVF(b)
	if err != nil {
		t.Fatal(err)
	}
	var frames []media.VideoFrame
	for _, f := range clip.Frames {
		frames = append(frames, media.VideoFrame{Codec: media.VP8, AU: f.Data})
	}
	return frames
}

// width is a key frame's width, 0 for another frame.
func width(f media.VideoFrame) int {
	w, _, _ := f.Size()
	return w
}

func ecClip(t *testing.T) []media.VideoFrame {
	t.Helper()
	frames := readClip(t, "../media/testdata/ec-vp8-640x360.ivf")
	if len(frames) != 300 || width(frames[0]) != 320 || width(frames[150]) != 640 {
		t.Fatalf("the clip: %d frames", len(frames))
	}
	return frames
}

// result is what a stage with the real ffmpeg made of a clip.
type result struct {
	frames []media.VideoFrame // in order; RTPTime/4500 is the input frame's index
	lat    map[int]time.Duration
	st     Stats
	asks   int
}

func (r result) index(i int) int { return int(r.frames[i].RTPTime / 4500) }

// idrs are the input indices of the output IDRs.
func (r result) idrs() []int {
	var k []int
	for i, f := range r.frames {
		if media.KeyFrame(f.AU) {
			k = append(k, r.index(i))
		}
	}
	return k
}

// transcodeClip runs frames through a stage with the real ffmpeg and knobs k, every 15 ms
// (faster than Element's 50 ms, slower than one frame through ffmpeg) with 50 ms of the
// stage's clock, RequestIDR just before each frame in requests, and waits for want
// outputs.
func transcodeClip(t *testing.T, k knobs, frames []media.VideoFrame, requests []int, want int) result {
	t.Helper()
	var mu sync.Mutex
	r := result{lat: map[int]time.Duration{}}
	sent := map[int]time.Time{}
	var logs logBuf
	s := New(func(f media.VideoFrame) {
		mu.Lock()
		defer mu.Unlock()
		r.frames = append(r.frames, f)
		r.lat[int(f.RTPTime/4500)] = time.Since(sent[int(f.RTPTime/4500)])
	}, func() {
		mu.Lock()
		defer mu.Unlock()
		r.asks++
	}, func() {}, zerolog.New(&logs))
	defer s.Close()
	clk := &clock{t: time.Unix(1000, 0)}
	s.k, s.now = k, clk.now
	for i, f := range frames {
		if slices.Contains(requests, i) {
			s.RequestIDR()
		}
		clk.add(50 * time.Millisecond)
		f.RTPTime, f.At = uint32(4500*i), time.Now()
		mu.Lock()
		sent[i] = time.Now()
		mu.Unlock()
		s.Write(f)
		time.Sleep(15 * time.Millisecond)
	}
	waitFor(t, "every frame out of ffmpeg", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(r.frames) >= want
	})
	time.Sleep(50 * time.Millisecond)
	r.st = s.Take()
	if r.st.Failed || r.st.Dropped != 0 {
		t.Fatalf("stats %+v; logs:\n%s", r.st, logs.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(r.frames) != want {
		t.Fatalf("%d frames out, want %d", len(r.frames), want)
	}
	for i := 1; i < len(r.frames); i++ {
		if r.index(i) <= r.index(i-1) {
			t.Fatalf("output %d is input %d, after %d", i, r.index(i), r.index(i-1))
		}
	}
	return r
}

// checkStream checks every output: NAL types 1, 5, 7, 8 only (no SEI), SPS+PPS before
// every IDR, the IDRs' SPS at box; and the whole stream: Constrained Baseline level 3.1
// by ffprobe, and it decodes without an error. It returns the stream's bytes.
func checkStream(t *testing.T, r result, box [2]int) int {
	t.Helper()
	var raw []byte
	for i, f := range r.frames {
		raw = append(raw, f.AU...)
		if types := media.NALTypes(f.AU); slices.ContainsFunc(types, func(n byte) bool { return !slices.Contains([]byte{1, 5, 7, 8}, n) }) {
			t.Errorf("output %d: NAL types %v", r.index(i), types)
		}
		if !media.KeyFrame(f.AU) {
			continue
		}
		w, h, ok := media.VideoSize(f.AU)
		if !media.HasParameterSets(f.AU) || !ok || [2]int{w, h} != box {
			t.Errorf("output IDR %d: NAL types %v, size %dx%d, want SPS+PPS at %v", r.index(i), media.NALTypes(f.AU), w, h,
				box)
		}
	}
	path := filepath.Join(t.TempDir(), "out.h264")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", "v", "-show_entries",
		"stream=profile,level", "-of", "json", path).Output()
	if err != nil {
		t.Fatal(err)
	}
	var probe struct {
		Streams []struct {
			Profile string
			Level   int
		}
	}
	if err := json.Unmarshal(out, &probe); err != nil || len(probe.Streams) != 1 {
		t.Fatalf("ffprobe: %s (%v)", out, err)
	}
	if p := probe.Streams[0]; p.Profile != "Constrained Baseline" || p.Level != 31 {
		t.Errorf("ffprobe: %+v, want Constrained Baseline 3.1", p)
	}
	cmd := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-xerror", "-f", "h264", "-i", path,
		"-fps_mode", "passthrough", "-f", "framemd5", "-")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	n := 0
	for _, l := range strings.Split(stdout.String(), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			n++
		}
	}
	if err != nil || stderr.Len() > 0 || n != len(r.frames) {
		t.Errorf("decoded %d of %d frames: %v %s", n, len(r.frames), err, stderr.String())
	}
	return len(raw)
}

// D25 and D26 on S0a's clip (150 frames 320x180, then 150 of 640x360 from a VP8 key
// frame, 20 fps): 300 in, 300 out in one process, all 640x360; the IDRs are exactly
// the requested frames (37, 101, 222), each out ≤ 10 ms after its write, plus the first
// frame and x264's -g 120 from 101 (221), as scripts/check-parity.sh expects; the VP8 key
// frame at 150 is none; 230-400 kbit/s at the clip's 20 fps with maxRate 400k, in
// proportion to maxRate (fps=30 keeps the cap a cap).
func TestRealParity(t *testing.T) {
	realFFmpeg(t)
	requests := []int{37, 101, 222}
	r := transcodeClip(t, parity, ecClip(t), requests, 300)
	if idrs := r.idrs(); !slices.Equal(idrs, []int{0, 37, 101, 221, 222}) {
		t.Errorf("IDRs at %v, want 0 37 101 221 222", idrs)
	}
	for _, i := range requests {
		t.Logf("requested IDR %d: out %v after its write", i, r.lat[i].Round(100*time.Microsecond))
		if r.lat[i] > 10*time.Millisecond {
			t.Errorf("requested IDR %d out %v after its write, want ≤ 10 ms", i, r.lat[i])
		}
	}
	if st := r.st; st.Starts != 1 || st.Frames != 300 || st.IDRs != 3 || st.IDRLate != 0 || st.IDRDeferred != 0 {
		t.Errorf("stats %+v", st)
	}
	if r.asks != 0 {
		t.Errorf("%d needKey", r.asks)
	}
	kbps := float64(checkStream(t, r, [2]int{640, 360})) * 8 / (300.0 / 20) / 1000
	t.Logf("%.0f kbit/s at 20 fps", kbps)
	limit, err := strconv.ParseFloat(strings.TrimSuffix(maxRate, "k"), 64)
	if err != nil {
		t.Fatalf("maxRate %q", maxRate)
	}
	if kbps < 0.575*limit || kbps > limit {
		t.Errorf("%.0f kbit/s at 20 fps, want %.0f-%.0f", kbps, 0.575*limit, limit)
	}
}

// D25's fallback line: 300 in, 300 out; IDRs every 20 frames, the GOP restarting at the
// VP8 key frame 150 (source mode); a request is a needKey, no flag.
func TestRealSourceKeys(t *testing.T) {
	realFFmpeg(t)
	r := transcodeClip(t, knobs{sourceKeys: true}, ecClip(t), []int{37}, 300)
	want := []int{0, 20, 40, 60, 80, 100, 120, 140, 150, 170, 190, 210, 230, 250, 270, 290}
	if idrs := r.idrs(); !slices.Equal(idrs, want) {
		t.Errorf("IDRs at %v, want %v", idrs, want)
	}
	if r.asks != 1 || r.st.Starts != 1 || r.st.Frames != 300 {
		t.Errorf("%d needKey, stats %+v", r.asks, r.st)
	}
	checkStream(t, r, [2]int{640, 360})
}

// D27's fallback: decimated to 15 fps, exactly the frames the stage kept come out (3 of
// 4 at 20 fps: those after the first of each 1/15 s step), each other frame's drop bit
// is ffmpeg's select; a request lands on the next kept frame, exactly.
func TestRealDecimate(t *testing.T) {
	realFFmpeg(t)
	var kept []int
	for i := range 300 {
		if i%4 != 1 { // the stage's grid at 20 fps (TestDecimateMarks); 150, a key frame, is kept anyway
			kept = append(kept, i)
		}
	}
	r := transcodeClip(t, knobs{decimate: 15}, ecClip(t), []int{36, 101}, len(kept)) // 101 is dropped: 102
	var got []int
	for i := range r.frames {
		got = append(got, r.index(i))
	}
	if !slices.Equal(got, kept) {
		t.Errorf("out %v, want %v", got, kept)
	}
	if idrs := r.idrs(); !slices.Contains(idrs, 36) || !slices.Contains(idrs, 102) || r.st.IDRLate != 0 || r.st.IDRs != 2 {
		t.Errorf("IDRs at %v, stats %+v", idrs, r.st)
	}
	checkStream(t, r, [2]int{640, 360})
}

// vp8Clip encodes n frames of a w×h test pattern at 20 fps as VP8 (one key frame) with
// libvpx, or skips the test without it.
func vp8Clip(t *testing.T, w, h, n int) []media.VideoFrame {
	t.Helper()
	if out, _ := exec.Command("ffmpeg", "-hide_banner", "-encoders").Output(); !bytes.Contains(out, []byte(" libvpx ")) {
		t.Skip("ffmpeg without libvpx")
	}
	path := filepath.Join(t.TempDir(), "clip.ivf")
	size := strconv.Itoa(w) + "x" + strconv.Itoa(h)
	if out, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size="+size+":rate=20",
		"-frames:v", strconv.Itoa(n), "-c:v", "libvpx", "-deadline", "realtime", "-b:v", "300k", "-g", "1000",
		"-auto-alt-ref", "0", "-lag-in-frames", "0", "-f", "ivf", path).CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg: %v: %s", err, out)
	}
	frames := readClip(t, path)
	if len(frames) != n || width(frames[0]) != w {
		t.Fatalf("the %s clip: %d frames", size, len(frames))
	}
	return frames
}

// D28 at a change to 4:3 (60 frames of the clip's 320x180, then 40 of 320x240 from a key
// frame): a new process at that key frame, whose first IDR has the new box's SPS, every
// frame out; with the letterbox fallback one process, the 4:3 part inside 640x360, and
// the content change at its start no IDR (x264's scene cut is off: every IDR is asked
// for, D25).
func TestRealAspect(t *testing.T) {
	realFFmpeg(t)
	frames := append(ecClip(t)[:60:60], vp8Clip(t, 320, 240, 40)...)
	r := transcodeClip(t, parity, frames, nil, 100)
	if r.st.Starts != 2 || !slices.Equal(r.idrs(), []int{0, 60}) {
		t.Errorf("IDRs at %v, stats %+v", r.idrs(), r.st)
	}
	for _, i := range []int{0, 60} {
		w, h, _ := media.VideoSize(r.frames[i].AU)
		if want := map[int][2]int{0: {640, 360}, 60: {640, 480}}[i]; [2]int{w, h} != want {
			t.Errorf("IDR %d: %dx%d, want %v", i, w, h, want)
		}
	}
	lb := transcodeClip(t, knobs{letterbox: true}, frames, nil, 100)
	if lb.st.Starts != 1 || !slices.Equal(lb.idrs(), []int{0}) {
		t.Errorf("letterbox: IDRs at %v, stats %+v", lb.idrs(), lb.st)
	}
	checkStream(t, lb, [2]int{640, 360})
}
