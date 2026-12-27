package rotate

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/ffpipe"
	"github.com/yoxcu/rtc-bridge/pkg/internal/fakeffmpeg"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// The offline tests run pkg/internal/fakeffmpeg as ffmpeg (m6-plan §14.8): it answers
// each access unit up to an AUD, or each VP8 frame, with an AVI chunk, unchanged.
func TestMain(m *testing.M) { fakeffmpeg.Main(m) }

// fake is the stage's ffmpeg, the fake in its mode; starts are each start's filter.
type fake struct{ fakeffmpeg.Fake }

func (f *fake) starts() []string {
	var filters []string
	for _, args := range f.Starts() {
		filters = append(filters, args[slices.Index(args, "-vf")+1])
	}
	return filters
}

// sink is the camera: it records what the stage writes.
type sink struct {
	mu     sync.Mutex
	frames []media.VideoFrame
	active []bool
}

func (k *sink) WriteVideo(f media.VideoFrame) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.frames = append(k.frames, f)
}

func (k *sink) SetVideoActive(on bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.active = append(k.active, on)
}

func (k *sink) got() []media.VideoFrame {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Clone(k.frames)
}

// seqs are the sequence numbers of the frames written (see frame), -1 for a frame that
// is not one of ours.
func (k *sink) seqs() []int {
	var s []int
	for _, f := range k.got() {
		s = append(s, seqOf(f.AU))
	}
	return s
}

// Parameter sets for the test frames: the Main clip's 320x212 SPS (pkg/media's testdata)
// and a 480x320 one x264 wrote (see pkg/media TestVideoSize), with one PPS.
var (
	sps320 = mustHex("674d400cda05077e7c0440000003004000000783c50aa8")
	sps480 = mustHex("674d4015eca0f05360220000030002000003003c1e2c5b2c")
	pps    = mustHex("68ce3c80")
)

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func annexB(nals ...[]byte) []byte {
	var b []byte
	for _, n := range nals {
		b = append(append(b, 0, 0, 0, 1), n...)
	}
	return b
}

// slice is a slice NAL unit (IDR or not) carrying seq in ASCII, which never holds a
// start code; odd seqs get one more byte, so the units' sizes are odd and even.
func slice(idr bool, seq int) []byte {
	hdr := byte(0x41)
	if idr {
		hdr = 0x65
	}
	n := append([]byte{hdr}, fmt.Sprintf("#%06d", seq)...)
	if seq%2 == 1 {
		n = append(n, 'x')
	}
	return n
}

// keyFrame is an IDR with SPS (of sps) and PPS.
func keyFrame(sps []byte, seq int) []byte { return annexB(sps, pps, slice(true, seq)) }
func pFrame(seq int) []byte               { return annexB(slice(false, seq)) }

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

// frame is the codec's frame seq: a key frame of w×h (in H.264 320x212 or 480x320, sps320
// or sps480), or a P frame (w = 0).
func frame(codec media.VideoCodec, w, h, seq int) []byte {
	switch {
	case codec == media.VP8:
		return append(vp8test.Frame(w > 0, w, h, 10, 0), slice(false, seq)[1:]...)
	case w == 0:
		return pFrame(seq)
	case w == 480:
		return keyFrame(sps480, seq)
	}
	return keyFrame(sps320, seq)
}

// eachCodec runs f for each codec of a camera.
func eachCodec(t *testing.T, f func(t *testing.T, codec media.VideoCodec)) {
	for _, codec := range []media.VideoCodec{media.H264, media.VP8} {
		t.Run(codec.String(), func(t *testing.T) { f(t, codec) })
	}
}

// clock is the stage's now for keyframeRetry.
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

// harness is a Stage with the fake ffmpeg in mode (mode "": New's own command, the
// ffmpeg on PATH), a recording sink, a fake clock and a counter of keyframe requests.
type harness struct {
	*Stage
	codec    media.VideoCodec // the frames'
	ff       *fake
	out      *sink
	clk      *clock
	logs     *logBuf
	mu       sync.Mutex
	requests int
	seq      int
}

func newHarness(t *testing.T, mode string, codec media.VideoCodec) *harness {
	t.Helper()
	h := &harness{codec: codec, ff: &fake{fakeffmpeg.Fake{Mode: mode}}, out: &sink{}, clk: &clock{t: time.Unix(1000, 0)},
		logs: &logBuf{}}
	h.Stage = New(h.out, func() { h.mu.Lock(); h.requests++; h.mu.Unlock() }, zerolog.New(h.logs))
	h.now = h.clk.now
	if mode != "" {
		h.pipe.Command = h.ff.Command
	}
	t.Cleanup(h.Close)
	return h
}

func (h *harness) asked() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.requests
}

// send writes the next frame, a key frame or a P frame, with orientation o, 1/15 s of
// RTP time and of the fake clock after the previous one; it returns its sequence number.
func (h *harness) send(key bool, o int) int {
	if key {
		return h.sendKey(320, 212, o)
	}
	return h.sendKey(0, 0, o)
}

// sendKey is send for a key frame of w×ht (see frame).
func (h *harness) sendKey(w, ht, o int) int {
	return h.sendAU(func(seq int) []byte { return frame(h.codec, w, ht, seq) }, o)
}

func (h *harness) sendAU(au func(seq int) []byte, o int) int {
	h.seq++
	h.clk.add(time.Second / 15)
	h.WriteVideo(media.VideoFrame{Codec: h.codec, AU: au(h.seq), RTPTime: uint32(6000 * h.seq), At: time.Unix(0, int64(h.seq)), Orientation: o})
	return h.seq
}

// bareKey is the shortest key frame: an IDR without SPS and PPS; VP8's are always whole.
func (h *harness) bareKey(seq int) []byte {
	if h.codec == media.VP8 {
		return frame(media.VP8, 320, 212, seq)
	}
	return annexB(slice(true, seq))
}

// isKey reports whether f is the key frame seq; in H.264 with exactly the NAL types nals,
// and with WhatsApp's SPS if one is among them.
func (h *harness) isKey(f media.VideoFrame, seq int, nals ...byte) bool {
	if f.Codec != h.codec || !f.Key() || seqOf(f.AU) != seq {
		return false
	}
	return h.codec == media.VP8 || slices.Equal(media.NALTypes(f.AU), nals) &&
		(!slices.Contains(nals, 7) || bytes.Contains(f.AU, sps320))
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

// waitOut waits until the sink holds n frames.
func (h *harness) waitOut(t *testing.T, n int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%d frames at the sink", n), func() bool { return len(h.out.got()) >= n })
}

// 0 and -1 pass through as the same call M6a makes: the frame itself, before
// WriteVideo returns; no process, no request.
func TestPassThrough(t *testing.T) { eachCodec(t, testPassThrough) }

func testPassThrough(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "echo", codec)
	for i, o := range []int{0, -1, 0, -1, 4} { // 4: no turn pkg/media defines
		au := frame(codec, 0, 0, i)
		if i == 0 {
			au = frame(codec, 320, 212, i)
		}
		f := media.VideoFrame{Codec: codec, AU: au, RTPTime: uint32(i), At: time.Unix(int64(i), 0), Orientation: o}
		h.WriteVideo(f)
		got := h.out.got()
		if len(got) != i+1 || &got[i].AU[0] != &au[0] || got[i].RTPTime != f.RTPTime || got[i].Orientation != o {
			t.Fatalf("frame %d: the sink has %d frames, the last %+v", i, len(got), got[len(got)-1])
		}
	}
	if s := h.ff.starts(); len(s) != 0 || h.asked() != 0 || h.Take() != (Stats{}) {
		t.Errorf("starts %q, %d requests, stats %+v", s, h.asked(), h.Take())
	}
}

// Orientation 1 from the first key frame: every frame comes out rotated (here: the
// fake's echo), in order, with its input's times and codec and orientation 0; odd sizes
// are read right; one process with transpose=clock, logged.
func TestRotate(t *testing.T) { eachCodec(t, testRotate) }

func testRotate(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "echo", codec)
	var in []media.VideoFrame
	for i := range 30 {
		au := frame(codec, 0, 0, i)
		if i%15 == 0 {
			au = frame(codec, 320, 212, i)
		}
		f := media.VideoFrame{Codec: codec, AU: au, RTPTime: uint32(6000 * i), At: time.Unix(0, int64(i)), Orientation: 1}
		in = append(in, f)
		h.WriteVideo(f)
		time.Sleep(time.Millisecond)
	}
	h.waitOut(t, 30)
	for i, f := range h.out.got() {
		if !bytes.Equal(f.AU, in[i].AU) || f.RTPTime != in[i].RTPTime || !f.At.Equal(in[i].At) ||
			f.Codec != codec || f.Key() != in[i].Key() || f.Orientation != 0 {
			t.Fatalf("output %d: %s seq %d rtp %d at %v key %v orientation %d; want the input's %d", i, f.Codec,
				seqOf(f.AU), f.RTPTime, f.At, f.Key(), f.Orientation, i)
		}
	}
	if s := h.ff.starts(); !slices.Equal(s, []string{"transpose=clock"}) {
		t.Errorf("starts %q", s)
	}
	if st := h.Take(); st != (Stats{Frames: 30, Starts: 1}) {
		t.Errorf("stats %+v", st)
	}
	if l := h.logs.lines("rotating video"); len(l) != 1 || l[0]["orientation"] != 1.0 || l[0]["filter"] != "transpose=clock" ||
		l[0]["input_size"] != "320x212" {
		t.Errorf("rotating video lines %v", l)
	}
	if h.asked() != 0 {
		t.Errorf("%d keyframe requests", h.asked())
	}
}

// A frame the decoder drops comes out as an empty chunk: one Dropped, nothing written
// for it, and the later frames keep their own times.
func TestDecoderDrop(t *testing.T) { eachCodec(t, testDecoderDrop) }

func testDecoderDrop(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "drop=3", codec)
	for i := range 6 {
		h.send(i == 0, 1)
	}
	h.waitOut(t, 5)
	time.Sleep(20 * time.Millisecond)
	var seqs []int
	for _, f := range h.out.got() {
		seqs = append(seqs, seqOf(f.AU))
		if f.RTPTime != uint32(6000*seqOf(f.AU)) {
			t.Errorf("frame %d has the RTP time %d", seqOf(f.AU), f.RTPTime)
		}
	}
	// The fake echoes the input, so frame 3's bytes come out with 4's times if they shift.
	if !slices.Equal(seqs, []int{1, 2, 4, 5, 6}) {
		t.Errorf("frames %v, want 1 2 4 5 6", seqs)
	}
	if st := h.Take(); st.Dropped != 1 || st.Frames != 5 {
		t.Errorf("stats %+v", st)
	}
}

// A change of orientation switches only at a key frame and asks for exactly one; rotate
// → pass at a key frame passes that IDR, given WhatsApp's sets when it lacks them, and a
// bare IDR later in steady pass-through stays the camera's to repair.
func TestSwitchAtKeyFrame(t *testing.T) { eachCodec(t, testSwitchAtKeyFrame) }

func testSwitchAtKeyFrame(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "echo", codec)
	h.send(true, 0)
	h.send(false, 0)
	p1 := h.send(false, 1) // wants a turn: still passed, one request
	p2 := h.send(false, 1)
	if got := h.out.seqs(); !slices.Equal(got, []int{1, 2, p1, p2}) || h.asked() != 1 || len(h.ff.starts()) != 0 {
		t.Fatalf("before the key frame: frames %v, %d requests, starts %q", got, h.asked(), h.ff.starts())
	}
	k := h.send(true, 1) // the switch
	p3 := h.send(false, 1)
	h.waitOut(t, 6)
	if got := h.out.seqs(); !slices.Equal(got, []int{1, 2, p1, p2, k, p3}) || len(h.ff.starts()) != 1 {
		t.Fatalf("after the switch: frames %v, starts %q", got, h.ff.starts())
	}

	// Back to upright: P frames keep the turn, one request, the bare IDR passes repaired.
	p4 := h.send(false, 0)
	h.send(false, 0)
	h.waitOut(t, 8)
	if h.asked() != 2 {
		t.Errorf("%d requests, want 2 (one per change)", h.asked())
	}
	back := h.sendAU(h.bareKey, 0)
	got := h.out.got()
	last := got[len(got)-1]
	if !h.isKey(last, back, 7, 8, 5) {
		t.Errorf("the switch back: seq %d with NAL types %v, want %d with WhatsApp's SPS, PPS, IDR",
			seqOf(last.AU), media.NALTypes(last.AU), back)
	}
	if seqOf(got[len(got)-3].AU) != p4 {
		t.Errorf("frames %v", h.out.seqs())
	}
	if l := h.logs.lines("video passed through again"); len(l) != 1 || l[0]["orientation"] != 0.0 {
		t.Errorf("passed through lines %v", l)
	}
	again := h.sendAU(h.bareKey, 0)
	if got := h.out.got(); !h.isKey(got[len(got)-1], again, 5) {
		t.Errorf("a later bare IDR: NAL types %v, want the IDR alone", media.NALTypes(got[len(got)-1].AU))
	}
	// An orientation that flips back before a key frame needs no switch; the next
	// change asks again.
	h.send(false, 3)
	h.send(false, 0)
	h.send(false, 3)
	if h.asked() != 4 {
		t.Errorf("%d requests, want 4", h.asked())
	}
	if st := h.Take(); st.Starts != 1 || st.Dropped != 0 {
		t.Errorf("stats %+v", st)
	}
}

// A replaced process's tail is dropped: frames switch between two rotations at every
// key frame, back to back, while the old process still answers; no frame may follow a
// newer one (the generation check and the write happen under the route's mutex). The
// output's check alone, deterministically: an answer of the old process after a switch
// is not written.
func TestReplacedTailDropped(t *testing.T) { eachCodec(t, testReplacedTailDropped) }

func testReplacedTailDropped(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "echo", codec)
	for round := range 30 {
		o := 1 + 2*(round%2) // 1, 3, 1, …
		h.send(true, o)
		for range 5 {
			time.Sleep(2 * time.Millisecond)
			h.send(false, o)
		}
	}
	time.Sleep(100 * time.Millisecond)
	seqs := h.out.seqs()
	if !slices.IsSorted(seqs) || len(seqs) == 0 {
		t.Errorf("frames out of order (a stale one after a switch): %v", seqs)
	}
	st := h.Take()
	if st.Frames+st.Dropped != 180 || st.Starts < 2 {
		t.Errorf("stats %+v: frames + dropped want 180", st)
	}
	t.Logf("30 switches: %d frames, %d dropped, %d starts", st.Frames, st.Dropped, st.Starts)

	h.Stage.mu.Lock()
	old := h.gen // the current generation, one frame inside its process
	h.Stage.mu.Unlock()
	h.send(true, 1) // a switch: old is over
	n := len(h.out.got())
	h.output(old, ffpipe.Frame{RTPTime: 1}, pFrame(999))
	if len(h.out.got()) != n || h.Take().Dropped != 1 {
		t.Error("the old process's answer after the switch was written, or not counted")
	}
}

// A key frame that declares another size restarts the process at that key frame;
// one of the same size does not.
func TestResizeRestarts(t *testing.T) { eachCodec(t, testResizeRestarts) }

func testResizeRestarts(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "echo", codec)
	h.send(true, 1)
	h.send(false, 1)
	h.send(true, 1) // same size
	h.waitOut(t, 3)
	if n := len(h.ff.starts()); n != 1 {
		t.Fatalf("%d starts before the resize", n)
	}
	k := h.sendKey(480, 320, 1)
	h.send(false, 1)
	h.waitOut(t, 5)
	if s := h.ff.starts(); len(s) != 2 {
		t.Errorf("starts %q, want 2", s)
	}
	h.Stage.mu.Lock()
	if want := media.IVFHeader(480, 320, vp8Rate); codec == media.VP8 && (!bytes.Equal(h.spec.Header, want) || h.frames != 2) {
		t.Errorf("the second process: header %x, %d frames; want %x and 2", h.spec.Header, h.frames, want)
	}
	h.Stage.mu.Unlock()
	if got := h.out.seqs(); got[3] != k {
		t.Errorf("frames %v", got)
	}
	if st := h.Take(); st.Starts != 2 || st.Frames != 5 {
		t.Errorf("stats %+v", st)
	}
	if h.asked() != 0 {
		t.Errorf("%d requests", h.asked())
	}
}

// A rotation that starts at a bare IDR (the phone's answer to our request may come
// without SPS/PPS) gets the input's sets and knows its size from them, so a later key
// frame of another size still restarts it.
func TestResizeAfterBareSwitch(t *testing.T) {
	h := newHarness(t, "echo", media.H264)
	h.send(true, 0) // passed through: the stage holds WhatsApp's 320x212 sets
	h.send(false, 1)
	k := h.sendAU(h.bareKey, 1) // the switch
	h.send(false, 1)
	h.waitOut(t, 4)
	if au := h.out.got()[2].AU; seqOf(au) != k || !slices.Equal(media.NALTypes(au), []byte{7, 8, 5}) {
		t.Fatalf("the switch's key frame reached ffmpeg with NAL types %v, want SPS, PPS, IDR", media.NALTypes(au))
	}
	r := h.sendAU(func(seq int) []byte { return keyFrame(sps480, seq) }, 1)
	h.waitOut(t, 5)
	if s := h.ff.starts(); len(s) != 2 {
		t.Errorf("starts %q, want a restart at the 480x320 key frame", s)
	}
	if got := h.out.seqs(); got[4] != r {
		t.Errorf("frames %v", got)
	}
}

// A wedged ffmpeg that takes no input: the pipe fills, the worker blocks in its write,
// the queue fills and WriteVideo drops without blocking; "need key" drops the P frames
// and asks again at most every 500 ms; the write deadline then counts as the failure,
// and the frames pass through from the next key frame.
func TestQueueFullThenWriteDeadline(t *testing.T) { eachCodec(t, testQueueFullThenWriteDeadline) }

func testQueueFullThenWriteDeadline(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "deaf", codec)
	big := func(key bool) func(seq int) []byte { // 32 KB frames fill the 64 KB pipe at once
		return func(seq int) []byte {
			w := 0
			if key {
				w = 320
			}
			return append(frame(codec, w, 212, seq), bytes.Repeat([]byte{'z'}, 32<<10)...)
		}
	}
	start := time.Now()
	var slowest time.Duration
	for i := range 40 {
		t0 := time.Now()
		h.sendAU(big(i == 0), 1)
		slowest = max(slowest, time.Since(t0))
		time.Sleep(time.Millisecond)
	}
	if slowest > 20*time.Millisecond { // a frame's copy and a pipe write; blocking would be seconds
		t.Errorf("the slowest WriteVideo took %v", slowest)
	}
	st := h.Take()
	if st.Dropped == 0 || h.asked() == 0 {
		t.Fatalf("a full queue: stats %+v, %d requests", st, h.asked())
	}
	// In "need key": P frames are dropped, a request at most every 500 ms (fake clock,
	// 1/15 s per frame: 15 frames = 1 s → 2 requests).
	asked := h.asked()
	h.clk.add(time.Second) // the next P frame asks at once, the one 8 frames (533 ms) later again
	for range 15 {
		h.send(false, 1)
	}
	if n := h.asked() - asked; n != 2 {
		t.Errorf("%d requests over 1 s of dropped P frames, want 2", n)
	}
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	t.Logf("failed %v after the first frame", time.Since(start).Round(time.Millisecond))
	if d := time.Since(start); d > ffpipe.Stall+time.Second {
		t.Errorf("failed after %v", d)
	}
	h.checkFailedPassThrough(t)
}

const failedMsg = "rotating video failed: passing it through (sideways) for the rest of the call"

// checkFailedPassThrough checks a stage after its failure: Failed, the Error once, P
// frames dropped until a key frame, which passes (a bare one given WhatsApp's sets: the
// camera last saw the encoder's), and no further rotation.
func (h *harness) checkFailedPassThrough(t *testing.T) {
	t.Helper()
	if !h.Take().Failed {
		t.Error("Failed not set")
	}
	n := len(h.out.got())
	h.send(false, 1)
	if len(h.out.got()) != n {
		t.Error("a P frame passed before the key frame")
	}
	k := h.sendAU(h.bareKey, 1) // the answer to the failure's request, without SPS/PPS
	p := h.send(false, 1)
	got := h.out.got()
	if len(got) < 2 || seqOf(got[len(got)-2].AU) != k || seqOf(got[len(got)-1].AU) != p {
		t.Fatalf("after the failure: frames %v, want %d and %d passed through", h.out.seqs(), k, p)
	}
	if key := got[len(got)-2]; !h.isKey(key, k, 7, 8, 5) {
		t.Errorf("the first key frame after the failure has NAL types %v, want WhatsApp's SPS, PPS, IDR",
			media.NALTypes(key.AU))
	}
	starts := len(h.ff.starts())
	h.send(true, 3)
	if len(h.ff.starts()) != starts {
		t.Error("a rotation after the failure")
	}
	if l := h.logs.lines(failedMsg); len(l) != 1 {
		t.Errorf("%d failure lines:\n%s", len(l), h.logs)
	}
	if !h.Take().Failed {
		t.Error("Failed not kept across a Take")
	}
}

// ffmpeg exiting by itself: the Error once, Failed, pass-through from the next key
// frame, no restart.
func TestExitFails(t *testing.T) { eachCodec(t, testExitFails) }

func testExitFails(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "exit=3", codec)
	for i := range 3 {
		h.send(i == 0, 1)
	}
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if l := h.logs.lines(failedMsg)[0]; l["error"] != "exit status 1: [fake] giving up" || l["level"] != "error" {
		t.Errorf("failure line %v", l)
	}
	h.checkFailedPassThrough(t)
	if s := h.ff.starts(); len(s) != 1 {
		t.Errorf("starts %q", s)
	}
}

// No ffmpeg on PATH: the pipe's own command (exec.LookPath at the first rotation) fails,
// the same failure as any other, before any start.
func TestMissingFFmpeg(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	h := newHarness(t, "", media.H264)
	h.send(true, 1)
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if l := h.logs.lines(failedMsg)[0]; !strings.Contains(fmt.Sprint(l["error"]), "executable file not found") {
		t.Errorf("failure line %v, want the lookup's error", l)
	}
	if st := h.Take(); st.Starts != 0 || !st.Failed {
		t.Errorf("stats %+v", st)
	}
	h.checkFailedPassThrough(t)
}

// Close returns at once with ffmpeg stalled, leaves no goroutine and, after several
// switches, no child process (no zombie); frames after it are dropped.
func TestClose(t *testing.T) { eachCodec(t, testClose) }

func testClose(t *testing.T, codec media.VideoCodec) {
	before := runtime.NumGoroutine()
	h := newHarness(t, "stall", codec)
	for round := range 5 {
		h.send(true, 1+round%3)
		h.send(false, 1+round%3)
		waitFor(t, "the start", func() bool { return len(h.ff.starts()) == round+1 })
	}
	t0 := time.Now()
	h.Close()
	if d := time.Since(t0); d > 100*time.Millisecond {
		t.Errorf("Close took %v", d)
	}
	h.Close() // again: nothing
	fakeffmpeg.NoChildren(t)
	n := len(h.out.got())
	h.send(true, 0)
	h.send(true, 1)
	if len(h.out.got()) != n || len(h.ff.starts()) != 5 {
		t.Error("a frame after Close was written or started ffmpeg")
	}
	waitFor(t, "the goroutines' end", func() bool { return runtime.NumGoroutine() <= before })
}

// Close also frees a worker blocked in a write to an ffmpeg that reads nothing: the
// kill ends the write at once, long before its deadline (Hangup stays fast).
func TestCloseBlockedWrite(t *testing.T) { eachCodec(t, testCloseBlockedWrite) }

func testCloseBlockedWrite(t *testing.T, codec media.VideoCodec) {
	before := runtime.NumGoroutine()
	h := newHarness(t, "deaf", codec)
	for i := range 4 { // 32 KB frames: the 64 KB pipe is full, the worker blocks in its write
		h.sendAU(func(seq int) []byte {
			w := 0
			if i == 0 {
				w = 320
			}
			return append(frame(codec, w, 212, seq), bytes.Repeat([]byte{'z'}, 32<<10)...)
		}, 1)
	}
	time.Sleep(200 * time.Millisecond) // the worker is in its write (deadline: ffpipe.Stall)
	t0 := time.Now()
	h.Close()
	if d := time.Since(t0); d > 100*time.Millisecond {
		t.Errorf("Close took %v", d)
	}
	if l := h.logs.lines(failedMsg); len(l) != 0 {
		t.Errorf("Close's kill counted as a failure: %v", l)
	}
	fakeffmpeg.NoChildren(t)
	waitFor(t, "the goroutines' end", func() bool { return runtime.NumGoroutine() <= before })
}

// StopVideo ends the process at once. What comes then is dropped and asked about until a key
// frame, which starts a new process at its own size, or passes through if it is upright now.
func TestStopVideo(t *testing.T) { eachCodec(t, testStopVideo) }

func testStopVideo(t *testing.T, codec media.VideoCodec) {
	h := newHarness(t, "echo", codec)
	h.StopVideo() // before anything ran: only the key frame rule
	h.send(false, 0)
	if h.asked() != 1 || len(h.out.got()) != 0 {
		t.Fatalf("a new stage: asked %d times, wrote %v", h.asked(), h.out.seqs())
	}
	want := []int{h.send(true, 1), h.send(false, 1)}
	h.waitOut(t, 2)
	h.StopVideo()
	waitFor(t, "the process's end", func() bool { kids, _ := fakeffmpeg.Children(); return len(kids) == 0 })
	asked := h.asked()
	if asked != 1 {
		t.Errorf("asked %d times while nothing came", asked-1)
	}
	for range 10 { // 2/3 s
		h.send(false, 1)
	}
	if h.asked() != asked+2 {
		t.Errorf("asked %d times in 0.7 s of P frames, want at once and after 0.5 s", h.asked()-asked)
	}
	want = append(want, h.sendKey(480, 320, 1), h.send(false, 1))
	h.waitOut(t, 4)
	h.StopVideo()
	h.send(false, 0)
	want = append(want, h.send(true, 0), h.send(false, 0))
	if got := h.out.seqs(); !slices.Equal(got, want) {
		t.Errorf("wrote %v, want %v", got, want)
	}
	if s := h.ff.starts(); len(s) != 2 {
		t.Errorf("starts %q, want one per showing that needed a turn", s)
	}
	if l := h.logs.lines("rotating video"); len(l) != 2 || l[1]["input_size"] != "480x320" {
		t.Errorf("rotating video lines %v", l)
	}
	if h.Take().Failed {
		t.Error("a stop counted as a failure")
	}
	h.Close()
	h.StopVideo() // nothing left to stop
}

// SetVideoActive goes straight to next; Take resets the counters.
func TestActiveAndTake(t *testing.T) {
	h := newHarness(t, "echo", media.H264)
	h.SetVideoActive(false)
	h.SetVideoActive(true)
	if h.out.active == nil || !slices.Equal(h.out.active, []bool{false, true}) {
		t.Errorf("active %v", h.out.active)
	}
	h.send(true, 2)
	h.waitOut(t, 1)
	if s := h.ff.starts(); !slices.Equal(s, []string{"hflip,vflip"}) {
		t.Errorf("starts %q", s)
	}
	if st := h.Take(); st != (Stats{Frames: 1, Starts: 1}) {
		t.Errorf("first Take %+v", st)
	}
	if st := h.Take(); st != (Stats{}) {
		t.Errorf("second Take %+v", st)
	}
}

// The H.264 line is the one the live calls ran (docs/m6.md); VP8's differs in its input
// format and its encoder only.
func TestArgs(t *testing.T) {
	const in, out = "-hide_banner -loglevel error -threads 1 -probesize 32 -analyzeduration 0 -f %s -i pipe:0 " +
		"-vf transpose=clock -fps_mode passthrough -force_key_frames source ", " -flush_packets 1 -f avi pipe:1"
	for codec, want := range map[media.VideoCodec]string{
		media.H264: fmt.Sprintf(in, "h264") + "-c:v libx264 -threads 1 -profile:v baseline -preset superfast -tune zerolatency " +
			"-g 48 -bf 0 -crf 23 -maxrate 1000k -bufsize 1000k -x264-params repeat-headers=1" + out,
		media.VP8: fmt.Sprintf(in, "ivf") + "-c:v libvpx -threads 1 -deadline realtime -cpu-used 12 -lag-in-frames 0 " +
			"-g 9999 -crf 20 -b:v 2000k -maxrate 2000k -bufsize 2000k" + out,
	} {
		if got := strings.Join(spec(codec, filters[1], [2]int{320, 212}).Args, " "); got != want {
			t.Errorf("%s:\n%s\nwant\n%s", codec, got, want)
		}
	}
}
