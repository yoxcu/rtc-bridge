package media

import (
	"bytes"
	"context"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// ramp returns n samples counting up from start in steps of 1e-4, so order and
// continuity of a stream can be checked exactly.
func ramp(start, n int) []float32 {
	s := make([]float32, n)
	for i := range s {
		s[i] = float32(start+i) * 1e-4
	}
	return s
}

func checkRamp(t *testing.T, got []float32, start int) {
	t.Helper()
	for i, s := range got {
		if want := float32(start+i) * 1e-4; s != want {
			t.Fatalf("sample %d = %v, want %v", i, s, want)
		}
	}
}

func TestRingPrefillAndOrderAcrossWrap(t *testing.T) {
	r := NewRing(100, 250)
	dst := make([]float32, 64)
	r.WritePCM(ramp(0, 90))
	if r.ReadPCM(dst) {
		t.Fatal("read before prefill")
	}
	r.WritePCM(ramp(90, 30))
	// Mixed chunk sizes over several wraps of the 250-sample buffer.
	in, out := 120, 0
	for range 40 {
		if !r.ReadPCM(dst) {
			t.Fatalf("underrun at out=%d in=%d", out, in)
		}
		checkRamp(t, dst, out)
		out += len(dst)
		r.WritePCM(ramp(in, 64))
		in += 64
	}
	st := r.Take()
	if st.In != in || st.Out != out || st.Underruns != 0 || st.Overflows != 0 || st.Fill != in-out {
		t.Fatalf("stats %+v (in=%d out=%d)", st, in, out)
	}
	if st.Writes != 42 {
		t.Fatalf("writes = %d", st.Writes)
	}
	if z := r.Take(); z.In != 0 || z.Fill != in-out {
		t.Fatalf("Take did not reset: %+v", z)
	}
}

func TestRingUnderrunReprimes(t *testing.T) {
	r := NewRing(50, 200)
	dst := make([]float32, 40)
	r.WritePCM(ramp(0, 60))
	if !r.ReadPCM(dst) {
		t.Fatal("first read")
	}
	if r.ReadPCM(dst) { // 20 left < 40
		t.Fatal("expected underrun")
	}
	r.WritePCM(ramp(60, 20)) // 40 buffered: enough for a read, but below prefill
	if r.ReadPCM(dst) {
		t.Fatal("read before re-prime")
	}
	r.WritePCM(ramp(80, 10))
	if !r.ReadPCM(dst) {
		t.Fatal("read after re-prime")
	}
	checkRamp(t, dst, 40) // nothing was lost by the underrun
	if st := r.Take(); st.Underruns != 1 {
		t.Fatalf("underruns = %d", st.Underruns)
	}
}

func TestRingOverflowDropsOldestToPrefill(t *testing.T) {
	r := NewRing(100, 300)
	r.WritePCM(ramp(0, 280))
	r.WritePCM(ramp(280, 50)) // 330 > 300: keep newest 100
	st := r.Take()
	if st.Overflows != 1 || st.Dropped != 230 || st.Fill != 100 {
		t.Fatalf("stats %+v", st)
	}
	dst := make([]float32, 100)
	if !r.ReadPCM(dst) {
		t.Fatal("read")
	}
	checkRamp(t, dst, 230)

	// A single write larger than the buffer keeps its newest prefill samples.
	r.WritePCM(ramp(1000, 1000))
	if !r.ReadPCM(dst) {
		t.Fatal("read after huge write")
	}
	checkRamp(t, dst, 1900)
}

func TestRingPeak(t *testing.T) {
	r := NewRing(0, 10)
	r.WritePCM([]float32{0.1, -0.7, 0.2})
	if st := r.Take(); st.Peak != 0.7 {
		t.Fatalf("peak = %v", st.Peak)
	}
	if st := r.Take(); st.Peak != 0 {
		t.Fatalf("peak not reset: %v", st.Peak)
	}
}

// collect is a Sink that records everything written to it.
type collect struct {
	mu sync.Mutex
	s  []float32
	n  int // WritePCM calls
}

func (c *collect) WritePCM(src []float32) {
	c.mu.Lock()
	c.s = append(c.s, src...)
	c.n++
	c.mu.Unlock()
}

func (c *collect) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func startPump(t *testing.T, clk *FakeClock, src Source, dst Sink) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { Pump(ctx, clk, FrameSamples, src, dst); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	waitFor(t, func() bool { return clk.Tickers() > 0 })
}

func TestPumpPacesAndFillsSilence(t *testing.T) {
	clk := &FakeClock{}
	src := NewClip(ramp(1, 2*FrameSamples), false)
	dst := &collect{}
	startPump(t, clk, src, dst)
	clk.Advance(5*20*time.Millisecond + 10*time.Millisecond)
	waitFor(t, func() bool { return dst.calls() == 5 })
	if len(dst.s) != 5*FrameSamples {
		t.Fatalf("got %d samples", len(dst.s))
	}
	checkRamp(t, dst.s[:2*FrameSamples], 1)
	for i, s := range dst.s[2*FrameSamples:] {
		if s != 0 {
			t.Fatalf("silence sample %d = %v", i, s)
		}
	}
}

func TestClipLoopAndPad(t *testing.T) {
	dst := make([]float32, 4)
	c := NewClip([]float32{1, 2, 3}, true)
	c.ReadPCM(dst)
	c.ReadPCM(dst)
	if want := []float32{2, 3, 1, 2}; !slicesEqual(dst, want) {
		t.Fatalf("loop: %v", dst)
	}
	c = NewClip([]float32{1, 2, 3, 4, 5}, false)
	c.ReadPCM(dst)
	if !c.ReadPCM(dst) || !slicesEqual(dst, []float32{5, 0, 0, 0}) {
		t.Fatalf("pad: %v", dst)
	}
	if c.ReadPCM(dst) {
		t.Fatal("read past end")
	}
}

func slicesEqual(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// goertzel returns the amplitude of the hz component of s.
func goertzel(s []float32, hz float64) float64 {
	w := 2 * math.Pi * hz / SampleRate
	c := 2 * math.Cos(w)
	var p1, p2 float64
	for _, x := range s {
		p1, p2 = float64(x)+c*p1-p2, p1
	}
	return 2 * math.Sqrt(p1*p1+p2*p2-c*p1*p2) / float64(len(s))
}

func TestTestBeeps(t *testing.T) {
	b := TestBeeps()
	if len(b) != Samples(2*time.Second) {
		t.Fatalf("len %d", len(b))
	}
	at := func(ms int) []float32 { // 100 ms window starting at ms
		return b[Samples(time.Duration(ms)*time.Millisecond):][:Samples(100*time.Millisecond)]
	}
	for _, c := range []struct {
		ms int
		hz float64
	}{{100, 440}, {550, 660}, {1000, 880}} {
		w := at(c.ms)
		if a := goertzel(w, c.hz); a < 0.25 {
			t.Errorf("%v Hz at %d ms: amplitude %.3f", c.hz, c.ms, a)
		}
		for _, other := range []float64{440, 660, 880} {
			if other != c.hz && goertzel(w, other) > 0.02 {
				t.Errorf("%v Hz leaks at %d ms", other, c.ms)
			}
		}
	}
	for _, s := range at(1500) {
		if s != 0 {
			t.Fatal("pause not silent")
		}
	}
}

func TestRingback(t *testing.T) {
	r := Ringback()
	if len(r) != Samples(5*time.Second) {
		t.Fatalf("len %d, want one 5 s period", len(r))
	}
	at := func(ms int) []float32 { // 100 ms window starting at ms
		return r[Samples(time.Duration(ms)*time.Millisecond):][:Samples(100*time.Millisecond)]
	}
	for _, ms := range []int{100, 450, 850} {
		w := at(ms)
		if a := goertzel(w, 425); a < 0.15 {
			t.Errorf("425 Hz at %d ms: amplitude %.3f", ms, a)
		}
		if a := goertzel(w, 850); a > 0.01 {
			t.Errorf("850 Hz leaks at %d ms: %.3f", ms, a)
		}
	}
	for _, ms := range []int{1000, 2500, 4900} {
		for _, s := range at(ms) {
			if s != 0 {
				t.Fatalf("not silent at %d ms", ms)
			}
		}
	}
}

type memFile struct {
	bytes.Buffer
	off int
}

func (m *memFile) Write(p []byte) (int, error) {
	b := m.Bytes()
	if m.off < len(b) {
		n := copy(b[m.off:], p)
		m.off += n
		if n == len(p) {
			return n, nil
		}
		p = p[n:]
	}
	n, err := m.Buffer.Write(p)
	m.off += n
	return n, err
}

func (m *memFile) Seek(off int64, whence int) (int64, error) {
	if whence != io.SeekStart {
		panic("unsupported")
	}
	m.off = int(off)
	return off, nil
}

func TestWAVRoundTrip(t *testing.T) {
	var f memFile
	w, err := NewWAVWriter(&f)
	if err != nil {
		t.Fatal(err)
	}
	in := TestBeeps()[:1000]
	w.WritePCM(in[:333])
	w.WritePCM(in[333:])
	w.WritePCM([]float32{2, -2}) // clipped
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if f.Len() != wavHeaderLen+2*1002 {
		t.Fatalf("file size %d", f.Len())
	}
	got, err := ReadWAV(bytes.NewReader(f.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1002 {
		t.Fatalf("read %d samples", len(got))
	}
	for i := range in {
		if math.Abs(float64(got[i]-in[i])) > 1.0/32768 {
			t.Fatalf("sample %d: %v vs %v", i, got[i], in[i])
		}
	}
	if got[1000] != 32767.0/32768 || got[1001] != -1 {
		t.Fatalf("clip: %v %v", got[1000], got[1001])
	}
}

func TestWAVFileAndUnterminated(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.wav")
	w, err := CreateWAV(p)
	if err != nil {
		t.Fatal(err)
	}
	w.WritePCM(ramp(0, 500))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadWAVFile(p)
	if err != nil || len(got) != 500 {
		t.Fatalf("%d samples, %v", len(got), err)
	}
	// A recorder killed before Close leaves size 0 in the header: read to EOF.
	raw, _ := os.ReadFile(p)
	copy(raw[40:44], []byte{0, 0, 0, 0})
	got, err = ReadWAV(bytes.NewReader(raw))
	if err != nil || len(got) != 500 {
		t.Fatalf("unterminated: %d samples, %v", len(got), err)
	}
}

func TestReadWAVStereoAndRejects(t *testing.T) {
	stereo := func(rate uint32, bits uint16) []byte {
		h := wavHeader(0)
		h[22] = 2
		h[24], h[25], h[26], h[27] = byte(rate), byte(rate>>8), byte(rate>>16), byte(rate>>24)
		h[34] = byte(bits)
		// one LIST chunk to skip, then 2 frames L/R
		list := []byte{'L', 'I', 'S', 'T', 3, 0, 0, 0, 'a', 'b', 'c', 0}
		body := append(h[:36:36], list...)
		data := []byte{'d', 'a', 't', 'a', 8, 0, 0, 0,
			0x00, 0x40, 0x00, 0x00, // 0.5, 0
			0x00, 0xC0, 0x00, 0xC0} // -0.5, -0.5
		return append(body, data...)
	}
	got, err := ReadWAV(bytes.NewReader(stereo(SampleRate, 16)))
	if err != nil || !slicesEqual(got, []float32{0.25, -0.5}) {
		t.Fatalf("stereo: %v %v", got, err)
	}
	if _, err := ReadWAV(bytes.NewReader(stereo(48000, 16))); err == nil {
		t.Fatal("accepted 48 kHz")
	}
	if _, err := ReadWAV(bytes.NewReader(stereo(SampleRate, 24))); err == nil {
		t.Fatal("accepted 24-bit")
	}
}

// TestPipelineJitteryPushToPacedPull is the M1 rx path in virtual time: a network leg
// pushes 60 ms frames with ±40 ms jitter into a Ring and a 20 ms Pump drains it. With
// 100 ms prefill the output must be the input stream, delayed but without gaps.
func TestPipelineJitteryPushToPacedPull(t *testing.T) {
	clk := &FakeClock{}
	ring := NewRing(Samples(100*time.Millisecond), Samples(500*time.Millisecond))
	dst := &collect{}
	startPump(t, clk, ring, dst)

	const packets = 50
	frame := Samples(60 * time.Millisecond)
	jitter := []time.Duration{0, 40, -10, 20, -30, 15, 0, -20} // ms; never reorders
	arrive := func(i int) time.Duration {
		return time.Duration(i)*60*time.Millisecond + jitter[i%len(jitter)]*time.Millisecond + 40*time.Millisecond
	}
	var now time.Duration
	for i := range packets {
		at := arrive(i)
		if i > 0 && at < arrive(i-1) {
			t.Fatal("bad jitter table: reorder")
		}
		clk.Advance(at - now)
		now = at
		ring.WritePCM(ramp(i*frame, frame))
	}
	clk.Advance(arrive(packets) - now)
	ticks := int((arrive(packets)) / (20 * time.Millisecond))
	waitFor(t, func() bool { return dst.calls() == ticks })

	// Find the first non-silent sample, then the stream must be continuous.
	first := -1
	for i, s := range dst.s {
		if s != 0 {
			first = i
			break
		}
	}
	if first < 0 {
		t.Fatal("no audio")
	}
	got := dst.s[first-1:] // ramp sample 0 is 0.0; it's the one right before first
	n := min(len(got), packets*frame)
	checkRamp(t, got[:n], 0)
	if st := ring.Take(); st.Underruns != 0 || st.Overflows != 0 {
		t.Fatalf("ring stats %+v", st)
	}
}
