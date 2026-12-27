package transcode

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/internal/fakeffmpeg"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// The offline tests run pkg/internal/fakeffmpeg as ffmpeg: it reads the IVF frames and
// answers each one at its pts with a slice holding "<pts>" and the frame's bytes, an IDR
// for the first frame and for each odd pts (the parity bit), or with -force_key_frames
// source for each VP8 key frame.
func TestMain(m *testing.M) { fakeffmpeg.Main(m) }

// clock is the stage's now.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// logBuf collects JSON log lines.
type logBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// lines are the log lines with message msg.
func (b *logBuf) lines(msg string) []map[string]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(b.buf.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["message"] == msg {
			out = append(out, m)
		}
	}
	return out
}

func (b *logBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const failedMsg = "sending your camera to WhatsApp failed: no picture for the rest of the call"

// parity is the parity scheme with no fallback on: the knobs of every test but a
// fallback's own, whichever fallback the constants turn on after a the test server block.
var parity = knobs{}

// harness is a Stage with the fake ffmpeg in mode (mode "": the pipe's own command, the
// ffmpeg on PATH), the knobs k, a fake clock, and recorders for out, needKey and failed.
type harness struct {
	*Stage
	ff     *fakeffmpeg.Fake
	clk    *clock
	logs   *logBuf
	mu     sync.Mutex
	frames []media.VideoFrame
	asks   int
	fails  int
	seq    int
}

func newHarness(t *testing.T, mode string, k knobs) *harness {
	t.Helper()
	h := &harness{ff: &fakeffmpeg.Fake{Mode: mode}, clk: &clock{t: time.Unix(1000, 0)}, logs: &logBuf{}}
	h.Stage = New(func(f media.VideoFrame) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.frames = append(h.frames, f)
	}, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.asks++
	}, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.fails++
	}, zerolog.New(h.logs))
	h.k, h.now = k, h.clk.now
	if mode != "" {
		h.pipe.Command = h.ff.Command
	}
	t.Cleanup(h.Close)
	return h
}

func (h *harness) got() []media.VideoFrame {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.frames)
}

func (h *harness) counts() (asks, fails int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.asks, h.fails
}

// vp8 is a VP8 frame carrying seq in ASCII: a key frame of w×h, or a P frame (w = 0).
func vp8(w, h, seq int) media.VideoFrame {
	return media.VideoFrame{Codec: media.VP8, AU: append(vp8test.Frame(w > 0, w, h, 10, 0), fmt.Sprintf("#%06d", seq)...)}
}

// send writes the next frame, 50 ms (20 fps) of the clock and 4500 RTP ticks after the
// previous one: a key frame of w×h, or a P frame (w = 0); it returns its sequence number.
// It then waits a millisecond, so the queue never fills while ffmpeg starts.
func (h *harness) send(w, ht int) int {
	h.seq++
	h.clk.add(50 * time.Millisecond)
	f := vp8(w, ht, h.seq)
	f.RTPTime, f.At = uint32(4500*h.seq), time.Unix(0, int64(h.seq))
	h.Write(f)
	time.Sleep(time.Millisecond)
	return h.seq
}

func (h *harness) key() int { return h.send(640, 360) }
func (h *harness) p() int   { return h.send(0, 0) }

func seqOf(au []byte) int {
	i := bytes.IndexByte(au, '#')
	if i < 0 || i+7 > len(au) {
		return -1
	}
	n, err := strconv.Atoi(string(au[i+1 : i+7]))
	if err != nil {
		return -1
	}
	return n
}

// ptsOf is the pts the fake read for the frame.
func ptsOf(au []byte) int {
	i, j := bytes.IndexByte(au, '<'), bytes.IndexByte(au, '>')
	if i < 0 || j < i {
		return -1
	}
	n, err := strconv.Atoi(string(au[i+1 : j]))
	if err != nil {
		return -1
	}
	return n
}

// out is what came out: sequence numbers, pts and the IDRs' sequence numbers.
func (h *harness) out() (seqs, pts, idrs []int) {
	for _, f := range h.got() {
		seqs, pts = append(seqs, seqOf(f.AU)), append(pts, ptsOf(f.AU))
		if media.KeyFrame(f.AU) {
			idrs = append(idrs, seqOf(f.AU))
		}
	}
	return seqs, pts, idrs
}

// waitFor polls cond for up to 5 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
	}
}

func (h *harness) waitOut(t *testing.T, n int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%d frames out", n), func() bool { return len(h.got()) >= n })
}

// boxes are the -vf of each process start.
func (h *harness) boxes() []string {
	var vf []string
	for _, args := range h.ff.Starts() {
		vf = append(vf, args[slices.Index(args, "-vf")+1])
	}
	return vf
}

// The common case: one process from the first key frame, every frame out in order with
// its own times, parity pts (2 per frame), the first an IDR and no other, nothing asked.
func TestTranscode(t *testing.T) {
	h := newHarness(t, "echo", parity)
	h.key()
	for range 9 {
		h.p()
	}
	h.waitOut(t, 10)
	seqs, pts, idrs := h.out()
	if !slices.Equal(seqs, []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}) || !slices.Equal(idrs, []int{1}) {
		t.Errorf("frames %v, IDRs %v", seqs, idrs)
	}
	if !slices.Equal(pts, []int{0, 2, 4, 6, 8, 10, 12, 14, 16, 18}) {
		t.Errorf("pts %v", pts)
	}
	for _, f := range h.got() {
		if seq := seqOf(f.AU); f.RTPTime != uint32(4500*seq) || !f.At.Equal(time.Unix(0, int64(seq))) || f.Orientation != 0 {
			t.Errorf("frame %d: RTP time %d, arrival %v, orientation %d", seq, f.RTPTime, f.At, f.Orientation)
		}
	}
	if b := h.boxes(); !slices.Equal(b, []string{"scale=640:360"}) {
		t.Errorf("starts %q", b)
	}
	if st := h.Take(); st != (Stats{Frames: 10, Starts: 1}) {
		t.Errorf("stats %+v", st)
	}
	if asks, _ := h.counts(); asks != 0 {
		t.Errorf("%d needKey", asks)
	}
}

// WhatsApp's requests: several before a frame are one IDR, never the process's first
// frame (that is one anyway, and answers a request made before it); inside minIDRGap
// after the last IDR a request waits for its end (counted once), and is not lost.
func TestRequests(t *testing.T) {
	h := newHarness(t, "echo", parity)
	h.RequestIDR() // before the first frame: the first frame answers it
	h.key()        // t = 50 ms: the process's first frame, an IDR
	h.p()
	for range 3 {
		h.RequestIDR()
	}
	for range 8 { // 100 ms … 450 ms: the request waits until 350 ms (frame 7)
		h.p()
	}
	h.clk.add(time.Second)
	h.RequestIDR()
	late := h.p() // 1.5 s after the last IDR: at once
	h.waitOut(t, late)
	_, pts, idrs := h.out()
	if !slices.Equal(idrs, []int{1, 7, late}) {
		t.Errorf("IDRs %v, want 1, 7 and %d", idrs, late)
	}
	if pts[0] != 0 || pts[6] != 13 || pts[1] != 2 {
		t.Errorf("pts %v: the first frame flagged, or 7 not", pts)
	}
	if st := h.Take(); st.IDRs != 2 || st.IDRDeferred != 1 || st.IDRLate != 0 || st.Frames != late {
		t.Errorf("stats %+v", st)
	}
}

// An encoder that ignores the flag: each requested IDR that did not come out on its frame
// counts as IDRLate (D25's runtime check).
func TestIDRLate(t *testing.T) {
	h := newHarness(t, "nokeys", parity)
	h.key()
	h.clk.add(time.Second)
	h.RequestIDR()
	h.p()
	h.waitOut(t, 2)
	if st := h.Take(); st.IDRLate != 1 || st.IDRs != 0 {
		t.Errorf("stats %+v", st)
	}
}

// Sizes: a same-aspect key frame keeps the process (the scale absorbs it, also within
// the tolerance); another aspect starts a new one at that key frame, with its own box;
// the old process's frames still coming out are dropped.
func TestAspect(t *testing.T) {
	h := newHarness(t, "echo", parity)
	h.key()
	h.p()
	h.send(320, 180)
	h.send(638, 360) // 0.3 % off
	h.p()
	h.waitOut(t, 5)
	if b := h.boxes(); len(b) != 1 {
		t.Fatalf("starts %q before the aspect change", b)
	}
	four := h.send(640, 480)
	h.p()
	h.waitOut(t, 7) // else the next switch may drop 7, still inside its process
	portrait := h.send(360, 640)
	h.p()
	h.waitOut(t, 9)
	if b := h.boxes(); !slices.Equal(b, []string{"scale=640:360", "scale=640:480", "scale=360:640"}) {
		t.Errorf("starts %q", b)
	}
	seqs, pts, idrs := h.out()
	if !slices.Equal(seqs, []int{1, 2, 3, 4, 5, 6, 7, 8, 9}) || !slices.Equal(idrs, []int{1, four, portrait}) ||
		pts[5] != 0 || pts[7] != 0 {
		t.Errorf("frames %v, pts %v, IDRs %v", seqs, pts, idrs)
	}
	if st := h.Take(); st.Starts != 3 || st.Frames != 9 || st.Dropped != 0 {
		t.Errorf("stats %+v", st)
	}
	if asks, _ := h.counts(); asks != 0 {
		t.Errorf("%d needKey: a new process starts at its key frame", asks)
	}
}

// D28's letterbox fallback: the first box stays, any aspect is fitted into it.
func TestLetterbox(t *testing.T) {
	h := newHarness(t, "echo", knobs{letterbox: true})
	h.key()
	h.send(640, 480)
	h.send(360, 640)
	h.waitOut(t, 3)
	if b := h.boxes(); !slices.Equal(b, []string{"scale=640:360:force_original_aspect_ratio=decrease,pad=640:360:-1:-1"}) {
		t.Errorf("starts %q", b)
	}
}

// A key frame whose header gives no size (pkg/lk drops those under 16x16) has no box to
// fit and is ignored: no start, no restart, no request; the stream goes on around it.
func TestNoSize(t *testing.T) {
	h := newHarness(t, "echo", parity)
	f := vp8(640, 360, 99)
	clear(f.AU[6:10])
	h.Write(f)
	k := h.key()
	h.Write(vp8(640, 0, 98))
	p := h.p()
	h.waitOut(t, 2)
	time.Sleep(20 * time.Millisecond)
	if seqs, _, _ := h.out(); !slices.Equal(seqs, []int{k, p}) {
		t.Errorf("frames %v, want %d and %d", seqs, k, p)
	}
	if st := h.Take(); st.Starts != 1 || st.Dropped != 2 {
		t.Errorf("stats %+v", st)
	}
	if asks, _ := h.counts(); asks != 0 {
		t.Errorf("%d needKey", asks)
	}
}

// Before the first key frame the frames are dropped, with one needKey at the first: pkg/lk
// keeps the request and repeats its PLI until a key frame comes.
func TestWaitForKey(t *testing.T) {
	h := newHarness(t, "echo", parity)
	for range 30 { // 1.5 s at 20 fps
		h.p()
	}
	if asks, _ := h.counts(); asks != 1 {
		t.Errorf("%d needKey over 1.5 s, want 1", asks)
	}
	k := h.key()
	h.waitOut(t, 1)
	if seqs, _, idrs := h.out(); !slices.Equal(seqs, []int{k}) || !slices.Equal(idrs, []int{k}) {
		t.Errorf("frames %v, IDRs %v", seqs, idrs)
	}
	if st := h.Take(); st.Dropped != 30 || st.Starts != 1 {
		t.Errorf("stats %+v", st)
	}
}

// An ffmpeg that takes no input: the pipe fills, the worker blocks in its write, the
// queue fills and Write drops without blocking, with one needKey (the decoder must
// restart from a key frame) and none for the P frames after it; the write
// deadline then counts as the failure: the Error once, failed once, and nothing after.
func TestQueueFullThenFailure(t *testing.T) {
	h := newHarness(t, "deaf", parity)
	big := func(key bool) media.VideoFrame { // 32 KB frames fill the 64 KB pipe at once
		h.seq++
		f := vp8(0, 0, h.seq)
		if key {
			f = vp8(640, 360, h.seq)
		}
		f.AU = append(f.AU, bytes.Repeat([]byte{'z'}, 32<<10)...)
		return f
	}
	start := time.Now()
	var slowest time.Duration
	for i := range 20 {
		t0 := time.Now()
		h.Write(big(i == 0))
		slowest = max(slowest, time.Since(t0))
		time.Sleep(time.Millisecond)
	}
	if slowest > 20*time.Millisecond {
		t.Errorf("the slowest Write took %v", slowest)
	}
	if st := h.Take(); st.Dropped == 0 {
		t.Fatalf("a full queue: stats %+v", st)
	}
	if asks, _ := h.counts(); asks != 1 {
		t.Errorf("%d needKey at the overflow, want 1", asks)
	}
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("failed after %v", d)
	}
	h.checkFailed(t, 1)
}

// checkFailed checks a stage after its failure: Failed, the Error once, failed once,
// and no frame or start after it (starts processes before).
func (h *harness) checkFailed(t *testing.T, starts int) {
	t.Helper()
	if !h.Take().Failed {
		t.Error("Failed not set")
	}
	n := len(h.got())
	h.key()
	h.send(640, 480)
	h.p()
	time.Sleep(20 * time.Millisecond)
	if len(h.got()) != n || len(h.ff.Starts()) != starts {
		t.Errorf("after the failure: %d frames (want %d), %d starts (want %d)", len(h.got()), n,
			len(h.ff.Starts()), starts)
	}
	if st := h.Take(); st.Dropped < 3 || !st.Failed { // and the failed process's frames
		t.Errorf("stats after the failure %+v", st)
	}
	if l := h.logs.lines(failedMsg); len(l) != 1 || l[0]["level"] != "error" {
		t.Errorf("failure lines:\n%s", h.logs)
	}
	if _, fails := h.counts(); fails != 1 {
		t.Errorf("failed called %d times", fails)
	}
}

// ffmpeg exiting by itself: the Error with its last stderr line; no restart, not even at
// an aspect change.
func TestExitFails(t *testing.T) {
	h := newHarness(t, "exit=3", parity)
	h.key()
	h.p()
	h.p()
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if l := h.logs.lines(failedMsg)[0]; l["error"] != "exit status 1: [fake] giving up" {
		t.Errorf("failure line %v", l)
	}
	h.checkFailed(t, 1)
}

// No ffmpeg on PATH: the lookup at the first key frame fails, the same failure as any
// other, before any start.
func TestMissingFFmpeg(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	h := newHarness(t, "", parity)
	h.key()
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if l := h.logs.lines(failedMsg)[0]; !strings.Contains(fmt.Sprint(l["error"]), "executable file not found") {
		t.Errorf("failure line %v, want the lookup's error", l)
	}
	if st := h.Take(); st.Starts != 0 || !st.Failed {
		t.Errorf("stats %+v", st)
	}
	h.checkFailed(t, 0)
}

// D25's fallback: frame-count pts (one chunk per frame), IDRs at the VP8 key frames
// (-force_key_frames source), and a request becomes needKey (a PLI to the SFU) at once.
func TestSourceKeys(t *testing.T) {
	h := newHarness(t, "echo", knobs{sourceKeys: true})
	h.key()
	h.p()
	h.RequestIDR()
	if asks, _ := h.counts(); asks != 1 {
		t.Errorf("%d needKey for the request, want 1", asks)
	}
	h.p()
	k := h.key() // the SFU's answer, same aspect: the same process
	h.p()
	h.waitOut(t, 5)
	if seqs, pts, idrs := h.out(); !slices.Equal(pts, []int{0, 1, 2, 3, 4}) || !slices.Equal(idrs, []int{1, k}) {
		t.Errorf("frames %v, pts %v, IDRs %v", seqs, pts, idrs)
	}
	args := h.ff.Starts()[0]
	if keys := args[slices.Index(args, "-force_key_frames")+1]; keys != "source" {
		t.Errorf("-force_key_frames %s", keys)
	}
	if st := h.Take(); st.IDRs != 0 || st.IDRLate != 0 || st.Starts != 1 {
		t.Errorf("stats %+v", st)
	}
}

// D27's fallback marks frames for the select on a 1/15 s grid: at 20 fps 3 of 4 are kept
// (the drop bit, 2, set on the others); the first and every key frame are kept, a
// request goes to the next kept frame, a pause restarts the grid. The fake answers
// every frame; ffmpeg's select is the real test's.
func TestDecimateMarks(t *testing.T) {
	h := newHarness(t, "echo", knobs{decimate: 15})
	h.key()
	for range 4 {
		h.p()
	}
	h.RequestIDR()
	h.p() // 6: dropped, so not flagged
	h.p() // 7: kept and flagged
	h.p()
	h.p()
	h.key() // 10: on the grid's drop, but a key frame
	h.clk.add(time.Second)
	h.p() // 11: after a pause, kept
	h.p()
	h.waitOut(t, 12)
	var dropped []int
	_, pts, idrs := h.out()
	for i, v := range pts {
		if v/4 != i {
			t.Errorf("frame %d: pts %d", i+1, v)
		}
		if v&2 != 0 {
			dropped = append(dropped, i+1)
		}
	}
	if !slices.Equal(dropped, []int{2, 6, 12}) || !slices.Equal(idrs, []int{1, 7}) {
		t.Errorf("drop bit on %v, IDRs %v (pts %v)", dropped, idrs, pts)
	}
	args := h.ff.Starts()[0]
	if vf := args[slices.Index(args, "-vf")+1]; vf != "select='not(mod(floor(round(t*120)/2),2))',scale=640:360" {
		t.Errorf("-vf %s", vf)
	}
}

// Close returns at once with ffmpeg stalled, leaves no goroutine and, after an aspect
// change, no child process (no zombie); frames after it are dropped.
func TestClose(t *testing.T) {
	before := runtime.NumGoroutine()
	h := newHarness(t, "stall", parity)
	h.key()
	h.p()
	waitFor(t, "the start", func() bool { return len(h.ff.Starts()) == 1 })
	h.send(640, 480)
	waitFor(t, "the restart", func() bool { return len(h.ff.Starts()) == 2 })
	t0 := time.Now()
	h.Close()
	if d := time.Since(t0); d > 100*time.Millisecond {
		t.Errorf("Close took %v", d)
	}
	h.Close() // again: nothing
	fakeffmpeg.NoChildren(t)
	h.key()
	if len(h.ff.Starts()) != 2 {
		t.Error("a frame after Close started ffmpeg")
	}
	if l := h.logs.lines(failedMsg); len(l) != 0 {
		t.Errorf("Close counted as a failure: %v", l)
	}
	waitFor(t, "the goroutines' end", func() bool { return runtime.NumGoroutine() <= before })
}

// The line in scripts/check-parity.sh, which runs D26's line in the bridge images
// (m7-plan S0a, docs/m7.md block 0), is the builder's for its 640x360 box with the
// parity scheme's knobs (the scheme block 0 tests), word for word: one line, two
// places, pinned here.
func TestCheckParityLine(t *testing.T) {
	script, err := os.ReadFile("../../scripts/check-parity.sh")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("no scripts/ (the fork's copy has only pkg/)")
	}
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^line='([^']*)'$`).FindSubmatch(script)
	if m == nil {
		t.Fatal("no line='…' in check-parity.sh")
	}
	if got, want := strings.Fields(string(m[1])), ffmpegArgs(640, 360, parity); !slices.Equal(got, want) {
		t.Errorf("check-parity.sh:\n%q\nthe builder:\n%q", got, want)
	}
}

// What the stage writes for S0a's clip with WhatsApp's requests at frames 37, 101 and 222
// is vp8-parity.ivf, its file header, frame for frame and pts for pts: the clip
// scripts/check-parity.sh runs in the bridge images, so block 0 checks the stage's own
// input.
func TestParityClip(t *testing.T) {
	b, err := os.ReadFile("../media/testdata/vp8-parity.ivf")
	if err != nil {
		t.Fatal(err)
	}
	var want [][]byte // each frame as the fake answers it: "<pts>" and the frame's bytes
	for o := 32; o+12 <= len(b); {
		n := int(binary.LittleEndian.Uint32(b[o:]))
		want = append(want, fmt.Appendf(nil, "<%d>%s", binary.LittleEndian.Uint64(b[o+4:]), b[o+12:o+12+n]))
		o += 12 + n
	}
	h := newHarness(t, "echo", parity)
	for i, f := range ecClip(t) {
		if i == 37 || i == 101 || i == 222 {
			h.RequestIDR()
		}
		h.clk.add(50 * time.Millisecond)
		h.Write(f)
		time.Sleep(time.Millisecond) // the queue never fills
		if i == 0 {
			h.waitOut(t, 1) // the process runs
		}
	}
	h.waitOut(t, len(want))
	got := h.got()
	if len(got) != len(want) {
		t.Fatalf("%d frames out, the parity clip has %d", len(got), len(want))
	}
	h.Stage.mu.Lock()
	hdr := h.spec.Header
	h.Stage.mu.Unlock()
	if !bytes.Equal(hdr, b[:32]) {
		t.Errorf("the stage's IVF header %x, the parity clip's %x", hdr, b[:32])
	}
	for i, f := range got {
		if !bytes.Equal(f.AU[5:], want[i]) {
			t.Fatalf("frame %d: the stage wrote %.12q…, the parity clip has %.12q…", i, f.AU[5:], want[i])
		}
	}
}

// The knobs' pts table and lines: each frame owns slots chunks, the flag and drop bits
// sit below the count, 2R and every time base stay ≤ 1000 (AVI's limit, D25), and each
// fallback changes only its own words of the line.
func TestKnobs(t *testing.T) {
	for _, c := range []struct {
		k          knobs
		slots      uint64
		flag, drop uint64
		keys, gop  string
		params, vf string
	}{
		{parity, 2, 1, 0, "expr:eq(mod(round(t*60),2),1)", "120", "repeat-headers=1:fps=30:scenecut=0", "scale=640:360"},
		{knobs{decimate: 15}, 4, 1, 2, "expr:eq(mod(round(t*120),2),1)", "60", "repeat-headers=1:fps=15:scenecut=0",
			"select='not(mod(floor(round(t*120)/2),2))',scale=640:360"},
		{knobs{sourceKeys: true}, 1, 0, 0, "source", "20", "repeat-headers=1:fps=30:scenecut=0", "scale=640:360"},
		{knobs{sourceKeys: true, decimate: 15}, 2, 0, 1, "source", "20", "repeat-headers=1:fps=15:scenecut=0",
			"select='not(mod(floor(round(t*60)/1),2))',scale=640:360"},
		{knobs{letterbox: true}, 2, 1, 0, "expr:eq(mod(round(t*60),2),1)", "120", "repeat-headers=1:fps=30:scenecut=0",
			"scale=640:360:force_original_aspect_ratio=decrease,pad=640:360:-1:-1"},
	} {
		k := c.k
		if k.slots() != c.slots || k.flagBit() != c.flag || k.dropBit() != c.drop || k.timeBase() > 1000 {
			t.Errorf("%+v: slots %d, flag %d, drop %d, time base 1/%d", k, k.slots(), k.flagBit(), k.dropBit(),
				k.timeBase())
		}
		for n := range uint64(4) {
			for _, drop := range []bool{false, true} {
				for _, flag := range []bool{false, true} {
					pts := k.pts(n, drop, flag)
					if pts/c.slots != n || k.dropped(pts) != (drop && c.drop != 0) || k.flagged(pts) != (flag && c.flag != 0) {
						t.Errorf("%+v: pts(%d, %v, %v) = %d", k, n, drop, flag, pts)
					}
				}
			}
		}
		args := ffmpegArgs(640, 360, k)
		word := func(flag string) string { return args[slices.Index(args, flag)+1] }
		if word("-force_key_frames") != c.keys || word("-g") != c.gop || word("-x264-params") != c.params ||
			word("-vf") != c.vf || word("-maxrate") != maxRate || word("-f") != "ivf" {
			t.Errorf("%+v: %q", k, args)
		}
		if spec := k.spec([2]int{640, 360}, 320, 180); spec.Slots != int(c.slots) || string(spec.Header[:4]) != "DKIF" ||
			binary.LittleEndian.Uint32(spec.Header[12:]) != 180<<16|320 ||
			binary.LittleEndian.Uint32(spec.Header[16:]) != uint32(k.timeBase()) || !slices.Equal(spec.Args, args) {
			t.Errorf("%+v: spec slots %d, header %x", k, spec.Slots, spec.Header)
		}
	}
	if 2*rate > 1000 {
		t.Errorf("2R = %d", 2*rate)
	}
}

// The box: 640 on the long side, the aspect kept, even; aspects within 2 % are one box.
func TestFit(t *testing.T) {
	for _, c := range []struct{ w, h, bw, bh int }{
		{320, 180, 640, 360}, {640, 360, 640, 360}, {1280, 720, 640, 360}, {640, 480, 640, 480},
		{360, 640, 360, 640}, {480, 640, 480, 640}, {638, 360, 640, 362}, {16, 16, 640, 640},
	} {
		if b := fit(c.w, c.h); b != [2]int{c.bw, c.bh} {
			t.Errorf("fit(%d, %d) = %v, want %dx%d", c.w, c.h, b, c.bw, c.bh)
		}
	}
	box := fit(640, 360)
	for _, c := range []struct {
		w, h int
		same bool
	}{{320, 180, true}, {1280, 720, true}, {638, 360, true}, {652, 360, true}, {660, 360, false}, {640, 480, false},
		{360, 640, false}} {
		if sameAspect(box, c.w, c.h) != c.same {
			t.Errorf("sameAspect(640x360, %dx%d) = %v", c.w, c.h, !c.same)
		}
	}
}
