package ffpipe

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/internal/fakeffmpeg"
)

// The offline tests run pkg/internal/fakeffmpeg as ffmpeg.
func TestMain(m *testing.M) { fakeffmpeg.Main(m) }

// output is one out call.
type output struct {
	gen uint64
	in  Frame
	au  []byte
}

// harness is a Pipe with the fake ffmpeg in mode (mode "": New's own command) and a
// stage that records the callbacks.
type harness struct {
	*Pipe
	ff     *fakeffmpeg.Fake
	mu     sync.Mutex
	starts []uint64
	outs   []output
	fails  map[uint64]error
	seq    int
}

func newHarness(t *testing.T, mode string) *harness {
	t.Helper()
	h := &harness{ff: &fakeffmpeg.Fake{Mode: mode}, fails: map[uint64]error{}}
	h.Pipe = New(func(gen uint64) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.starts = append(h.starts, gen)
	}, func(gen uint64, in Frame, au []byte) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.outs = append(h.outs, output{gen, in, au})
	}, func(gen uint64, err error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.fails[gen] != nil {
			panic(fmt.Sprintf("generation %d failed twice", gen))
		}
		h.fails[gen] = err
	}, zerolog.Nop())
	if mode != "" {
		h.Command = h.ff.Command
	}
	t.Cleanup(h.Close)
	return h
}

// aud ends each H.264 frame (rotate's framing), as the fake reads it.
var aud = []byte{0, 0, 0, 1, 9, 0xf0}

// h264 is rotate's framing: Slots 1.
var h264 = Spec{Args: []string{"-f", "h264"}, Slots: 1,
	Append: func(dst []byte, f Frame) []byte { return append(append(dst, f.Data...), aud...) }}

// frame is a slice NAL unit carrying seq in ASCII, which never holds a start code.
func frame(seq int) []byte { return append([]byte{0, 0, 0, 1, 0x41}, fmt.Sprintf("#%06d", seq)...) }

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

// send writes the next frame of generation gen with spec s and reports whether the pipe
// took it; its RTP time is 6000 × its sequence number, its PTS pts(seq).
func (h *harness) send(gen uint64, s Spec, pts func(seq int) uint64) bool {
	h.seq++
	return h.Write(gen, s, Frame{Data: frame(h.seq), RTPTime: uint32(6000 * h.seq), At: time.Unix(0, int64(h.seq)),
		PTS: pts(h.seq)})
}

func noPTS(int) uint64 { return 0 }

func (h *harness) got() []output {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.outs)
}

// seqs are the sequence numbers of the outputs, -1 for one without output.
func (h *harness) seqs() []int {
	var s []int
	for _, o := range h.got() {
		if o.au == nil {
			s = append(s, -1)
		} else {
			s = append(s, seqOf(o.au))
		}
	}
	return s
}

func (h *harness) failure(gen uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.fails[gen]
}

// record is the generations started and failed so far.
func (h *harness) record() (started []uint64, failed int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.starts), len(h.fails)
}

// checkTimes checks that every output carries its own input's times.
func (h *harness) checkTimes(t *testing.T) {
	t.Helper()
	for _, o := range h.got() {
		if o.in.Data != nil {
			t.Errorf("an output still holds its input's data")
		}
		if o.au != nil && (o.in.RTPTime != uint32(6000*seqOf(o.au)) || !o.in.At.Equal(time.Unix(0, int64(seqOf(o.au))))) {
			t.Errorf("frame %d has the RTP time %d, arrival %v", seqOf(o.au), o.in.RTPTime, o.in.At)
		}
	}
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
	waitFor(t, fmt.Sprintf("%d outputs", n), func() bool { return len(h.got()) >= n })
}

// Two generations: each starts its process (with its Spec's arguments) before its first
// output, every frame comes back once, in order, with its own times and generation.
func TestGenerations(t *testing.T) {
	h := newHarness(t, "echo")
	for range 5 {
		h.send(1, h264, noPTS)
	}
	h.waitOut(t, 5)
	other := h264
	other.Args = []string{"-f", "h264", "-vf", "two"}
	for range 5 {
		h.send(2, other, noPTS)
	}
	h.waitOut(t, 10)
	if got := h.seqs(); !slices.Equal(got, []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}) {
		t.Errorf("outputs %v", got)
	}
	for i, o := range h.got() {
		if want := uint64(1 + i/5); o.gen != want {
			t.Errorf("output %d of generation %d, want %d", i, o.gen, want)
		}
	}
	h.checkTimes(t)
	started, failed := h.record()
	if s := h.ff.Starts(); len(s) != 2 || !slices.Equal(s[1], other.Args) || !slices.Equal(started, []uint64{1, 2}) {
		t.Errorf("starts %q, started %v", s, started)
	}
	if failed != 0 {
		t.Errorf("%d failures", failed)
	}
}

// Generations replaced back to back while their processes still answer: every frame
// the pipe took comes back exactly once, those of each generation in order, and no
// generation fails (a replaced process's end is ours).
func TestReplacedGenerations(t *testing.T) {
	h := newHarness(t, "echo")
	taken := 0
	for gen := range uint64(30) {
		for range 6 {
			if h.send(gen+1, h264, noPTS) {
				taken++
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	h.Kill()
	waitFor(t, "every frame back", func() bool { return len(h.got()) == taken })
	time.Sleep(50 * time.Millisecond)
	last := map[uint64]int{}
	answered := 0
	for _, o := range h.got() {
		if o.au == nil {
			continue
		}
		answered++
		if seq := seqOf(o.au); seq <= last[o.gen] {
			t.Errorf("generation %d: frame %d after %d", o.gen, seq, last[o.gen])
		} else {
			last[o.gen] = seq
		}
	}
	h.checkTimes(t)
	started, failed := h.record()
	if n := len(h.got()); n != taken || failed != 0 {
		t.Errorf("%d frames taken, %d back; %d failures", taken, n, failed)
	}
	t.Logf("30 generations: %d taken, %d answered, %d starts", taken, answered, len(started))
}

// Kill ends the generation: its later frames come back without output, it does not
// fail, and the next generation starts a new process.
func TestKill(t *testing.T) {
	h := newHarness(t, "echo")
	h.send(1, h264, noPTS)
	h.waitOut(t, 1)
	h.Kill()
	h.send(1, h264, noPTS)
	h.waitOut(t, 2)
	h.send(2, h264, noPTS)
	h.waitOut(t, 3)
	if got := h.seqs(); !slices.Equal(got, []int{1, -1, 3}) {
		t.Errorf("outputs %v", got)
	}
	time.Sleep(20 * time.Millisecond)
	if _, failed := h.record(); len(h.ff.Starts()) != 2 || failed != 0 {
		t.Errorf("%d starts, %d failures", len(h.ff.Starts()), failed)
	}
}

// ivf frames a VP8 stage's way (pkg/transcode): an IVF file header, then each frame with
// its PTS; with the parity bit, Slots 2.
var ivf = Spec{Args: []string{"-f", "ivf", "-force_key_frames", "expr:parity"}, Header: ivfHeader(), Slots: 2,
	Append: func(dst []byte, f Frame) []byte {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(f.Data)))
		return append(binary.LittleEndian.AppendUint64(dst, f.PTS), f.Data...)
	}}

func ivfHeader() []byte {
	b := make([]byte, 32)
	copy(b, "DKIF")
	copy(b[8:], "VP80")
	return b
}

// parity is 2·(seq − 1) + 1 for the flagged frames, as pkg/transcode's pts.
func parity(flagged ...int) func(seq int) uint64 {
	return func(seq int) uint64 {
		pts := 2 * uint64(seq-1)
		if slices.Contains(flagged, seq) {
			pts++
		}
		return pts
	}
}

// Two chunks per frame: the sized one is the frame's output, before or after its
// padding; a frame ffmpeg drops (both chunks empty) comes back without output, and the
// later frames keep their own times. The fake makes the odd pts IDRs, as x264 under
// -force_key_frames expr.
func TestSlots(t *testing.T) {
	h := newHarness(t, "drop=6")
	pts := parity(3, 4, 8)
	for range 9 { // a queue's worth and one: paced, so none is refused
		if !h.send(1, ivf, pts) {
			t.Fatal("a frame refused")
		}
		time.Sleep(2 * time.Millisecond)
	}
	h.waitOut(t, 9)
	if got := h.seqs(); !slices.Equal(got, []int{1, 2, 3, 4, 5, -1, 7, 8, 9}) {
		t.Fatalf("outputs %v, want frame 6 without one", got)
	}
	h.checkTimes(t)
	var idrs []int
	for _, o := range h.got() {
		if len(o.au) > 4 && o.au[4] == 0x65 {
			idrs = append(idrs, seqOf(o.au))
		}
	}
	if !slices.Equal(idrs, []int{1, 3, 4, 8}) {
		t.Errorf("IDRs %v", idrs)
	}
}

// A live ffmpeg that reads and never answers, while frames keep coming at 15 fps, fails
// by the watchdog within Stall + a frame + 2 ticks (2.57 s; the test allows 3), once;
// the generation is over, so its frames come back without output.
func TestStallWatchdog(t *testing.T) {
	h := newHarness(t, "stall")
	start := time.Now()
	for h.failure(1) == nil {
		if time.Since(start) > 2*Stall {
			t.Fatal("no failure")
		}
		h.send(1, h264, noPTS)
		time.Sleep(time.Second / 15)
	}
	d := time.Since(start)
	t.Logf("watchdog after %v", d.Round(time.Millisecond))
	if limit := Stall + 3*stallTick; d < Stall || d > limit {
		t.Errorf("the watchdog fired after %v, want %v-%v", d, Stall, limit)
	}
	if err := h.failure(1); !strings.Contains(err.Error(), "answered no frame") {
		t.Errorf("failure %v", err)
	}
	sent := h.seq
	h.send(1, h264, noPTS)
	waitFor(t, "every frame back", func() bool { return len(h.got()) == sent+1 })
	if got := h.seqs(); slices.ContainsFunc(got, func(s int) bool { return s != -1 }) {
		t.Errorf("outputs %v", got)
	}
	if started, _ := h.record(); len(started) != 1 {
		t.Errorf("started %v", started)
	}
}

// The decoder drops the last frame before a pause in the video (the camera off, a
// stall): its empty chunk comes only with the next frame, so it stays inside ffmpeg for
// the whole pause. That is no wedge: no failure, and after the pause every frame comes
// out with its own times.
func TestDropBeforePause(t *testing.T) {
	h := newHarness(t, "drop=3")
	for range 3 {
		h.send(1, h264, noPTS)
	}
	h.waitOut(t, 2)
	time.Sleep(Stall + 3*stallTick)
	if err := h.failure(1); err != nil {
		t.Fatalf("a pause after a dropped frame counted as a wedge: %v", err)
	}
	for range 3 {
		h.send(1, h264, noPTS)
	}
	h.waitOut(t, 6)
	if got := h.seqs(); !slices.Equal(got, []int{1, 2, -1, 4, 5, 6}) {
		t.Errorf("outputs %v, want 1 2 -1 4 5 6", got)
	}
	h.checkTimes(t)
}

// ffmpeg exiting by itself fails its generation once, with its last stderr line; a
// later frame of it comes back without output.
func TestExitFails(t *testing.T) {
	h := newHarness(t, "exit=3")
	for range 3 {
		h.send(1, h264, noPTS)
	}
	waitFor(t, "the failure", func() bool { return h.failure(1) != nil })
	if err := h.failure(1); err.Error() != "exit status 1: [fake] giving up" {
		t.Errorf("failure %q", err)
	}
	h.send(1, h264, noPTS)
	waitFor(t, "every frame back", func() bool { return len(h.got()) == 4 })
	if got := h.seqs(); !slices.Equal(got, []int{1, 2, 3, -1}) {
		t.Errorf("outputs %v", got)
	}
}

// Frames that keep coming while ffmpeg exits (written to the dead process, or queued
// while its reader reaps it): every frame the pipe took still comes back once, and the
// failure is ffmpeg's own last line, not the worker's broken pipe. Ten runs, since each
// window is short; the fake answers the first 3.
func TestExitWhileWriting(t *testing.T) {
	for range 10 {
		h := newHarness(t, "exit=3")
		taken := 0
		for h.failure(1) == nil {
			if h.send(1, h264, noPTS) {
				taken++
			}
			time.Sleep(200 * time.Microsecond)
		}
		if err := h.failure(1); err.Error() != "exit status 1: [fake] giving up" {
			t.Errorf("failure %q", err)
		}
		waitFor(t, "every frame back", func() bool { return len(h.got()) == taken })
		if got := h.seqs(); !slices.Equal(got[:3], []int{1, 2, 3}) || slices.ContainsFunc(got[3:], func(s int) bool { return s != -1 }) {
			t.Errorf("outputs %v", got)
		}
	}
}

// No ffmpeg on PATH: the lookup at the start fails the generation, before any start.
func TestMissingFFmpeg(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	if _, err := command(nil); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("command without ffmpeg: %v", err)
	}
	h := newHarness(t, "")
	h.send(1, h264, noPTS)
	waitFor(t, "the failure", func() bool { return h.failure(1) != nil })
	if err := h.failure(1); !strings.Contains(err.Error(), "executable file not found") {
		t.Errorf("failure %v, want the lookup's error", err)
	}
	if started, _ := h.record(); !slices.Equal(h.seqs(), []int{-1}) || len(started) != 0 {
		t.Errorf("outputs %v, started %v", h.seqs(), started)
	}
}

// readAVI: lists stepped into, other chunks skipped, odd sizes padded, an empty video
// chunk, a clean end; a cut stream and an absurd size are errors.
func TestReadAVI(t *testing.T) {
	chunk := func(id string, data string) string {
		b := binary.LittleEndian.AppendUint32([]byte(id), uint32(len(data)))
		b = append(b, data...)
		if len(data)%2 == 1 {
			b = append(b, 0)
		}
		return string(b)
	}
	stream := "RIFF\xff\xff\xff\xffAVI LIST\x00\x00\x00\x00hdrl" + chunk("avih", "1234") + chunk("JUNK", "odd") +
		"LIST\x00\x00\x00\x00movi" + chunk("00dc", "abc") + chunk("00dc", "") + chunk("ix00", "i") + chunk("00dc", "de") +
		chunk("idx1", "0123456789abcdef")
	var got []string
	if err := readAVI(strings.NewReader(stream), func(au []byte) { got = append(got, string(au)) }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"abc", "", "de"}) {
		t.Errorf("units %q", got)
	}
	for _, bad := range []string{stream[:len(stream)-3], "00dc\xff\xff\xff\x7f", "RIFF\x00\x00"} {
		if err := readAVI(strings.NewReader(bad), func([]byte) {}); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
	if err := readAVI(io.LimitReader(strings.NewReader(stream), 0), nil); err != nil {
		t.Errorf("an empty stream: %v", err)
	}
}
