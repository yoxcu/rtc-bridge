package media

import (
	"math"
	"testing"
	"time"
)

func sine(n, off int, hz, amp float64) []float32 {
	s := make([]float32, n)
	for i := range s {
		s[i] = float32(amp * math.Sin(2*math.Pi*hz*float64(off+i)/SampleRate))
	}
	return s
}

// encodeTone encodes frames 20 ms frames of a continuous 0.3 sine at hz.
func encodeTone(t *testing.T, frames int, hz float64) [][]byte {
	t.Helper()
	enc, err := NewOpusEncoder(24000)
	if err != nil {
		t.Fatal(err)
	}
	pkts := make([][]byte, frames)
	for i := range pkts {
		out := make([]byte, MaxOpusBytes)
		n, err := enc.Encode(sine(FrameSamples, i*FrameSamples, hz, 0.3), out)
		if err != nil {
			t.Fatal(err)
		}
		pkts[i] = out[:n]
	}
	return pkts
}

func newDecoder(t *testing.T) *OpusDecoder {
	t.Helper()
	d, err := NewOpusDecoder()
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func rms(s []float32) float64 {
	var e float64
	for _, v := range s {
		e += float64(v) * float64(v)
	}
	return math.Sqrt(e / float64(len(s)))
}

func corr(a, b []float32) float64 {
	var ab, aa, bb float64
	for i := range a {
		ab += float64(a[i]) * float64(b[i])
		aa += float64(a[i]) * float64(a[i])
		bb += float64(b[i]) * float64(b[i])
	}
	return ab / math.Sqrt(aa*bb)
}

func TestOpusEncodeDecodeTone(t *testing.T) {
	pkts := encodeTone(t, 50, 440)
	if cfg := pkts[10][0] >> 3; cfg != 9 {
		t.Errorf("TOC config %d, want 9 (SILK WB 20 ms)", cfg)
	}
	dec := newDecoder(t)
	var out []float32
	for i, p := range pkts {
		if d := OpusPacketTicks48(p); d != 960 {
			t.Fatalf("packet %d: %d ticks", i, d)
		}
		pcm, err := dec.Decode(p)
		if err != nil {
			t.Fatal(err)
		}
		if len(pcm) != FrameSamples {
			t.Fatalf("packet %d decoded to %d samples", i, len(pcm))
		}
		out = append(out, pcm...)
	}
	// Skip the codec's start-up; Goertzel amplitude vs rms says how pure the tone is.
	tail := out[10*FrameSamples:]
	if a := goertzel(tail, 440); math.Abs(a-0.3) > 0.03 {
		t.Errorf("440 Hz amplitude %.3f, want 0.3", a)
	}
	if frac := math.Pow(goertzel(tail, 440)/math.Sqrt2, 2) / math.Pow(rms(tail), 2); frac < 0.98 {
		t.Errorf("only %.3f of the energy at 440 Hz", frac)
	}
}

func TestOpusEncodeRejectsWrongFrame(t *testing.T) {
	enc, err := NewOpusEncoder(24000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Encode(make([]float32, 300), make([]byte, MaxOpusBytes)); err == nil {
		t.Fatal("300-sample frame encoded")
	}
}

func TestOpusDecodeRejects(t *testing.T) {
	dec := newDecoder(t)
	for _, p := range [][]byte{nil, {0xff}} {
		if _, err := dec.Decode(p); err == nil {
			t.Errorf("% x decoded", p)
		}
	}
}

func TestOpusConceal(t *testing.T) {
	pkts := encodeTone(t, 50, 440)
	ref := newDecoder(t)
	var want [][]float32
	for _, p := range pkts {
		pcm, err := ref.Decode(p)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, append([]float32(nil), pcm...))
	}
	if OpusHasLBRR(pkts[0]) || OpusHasLBRR(nil) {
		t.Fatal("LBRR in the first packet or in nil")
	}
	lost := -1
	for i := 20; i < len(pkts); i++ {
		if OpusHasLBRR(pkts[i+1]) {
			lost = i
			break
		}
	}
	if lost < 0 {
		t.Fatal("no packet with LBRR")
	}

	// decodeUpTo returns a decoder that has seen every packet before lost.
	decodeUpTo := func() *OpusDecoder {
		d := newDecoder(t)
		for _, p := range pkts[:lost] {
			if _, err := d.Decode(p); err != nil {
				t.Fatal(err)
			}
		}
		return d
	}

	d := decodeUpTo()
	pcm, fec, err := d.Conceal(FrameSamples, pkts[lost+1], true)
	if err != nil || !fec || len(pcm) != FrameSamples {
		t.Fatalf("FEC: n=%d fec=%v err=%v", len(pcm), fec, err)
	}
	if c := corr(pcm, want[lost]); c < 0.95 {
		t.Errorf("FEC correlation with the lost frame %.3f", c)
	}

	for _, c := range []struct {
		name string
		n    int
		next []byte
		fec  bool
	}{
		{"fec off", FrameSamples, pkts[lost+1], false},
		{"no LBRR", FrameSamples, pkts[0], true},
		{"no next", FrameSamples, nil, true},
		{"shorter than next", FrameSamples / 2, pkts[lost+1], true},
		{"2.5 ms", 40, nil, false},
		{"120 ms", maxPacketSamples, nil, false},
	} {
		d := decodeUpTo()
		pcm, fec, err := d.Conceal(c.n, c.next, c.fec)
		if err != nil || fec || len(pcm) != c.n {
			t.Errorf("%s: n=%d fec=%v err=%v", c.name, len(pcm), fec, err)
			continue
		}
		if dur, _ := d.dec.LastPacketDuration(); dur != c.n {
			t.Errorf("%s: libopus concealed %d samples, want %d", c.name, dur, c.n)
		}
		if c.n == FrameSamples && rms(pcm) < 0.05 {
			t.Errorf("%s: PLC rms %.3f, want a continuation of the tone", c.name, rms(pcm))
		}
	}

	for _, n := range []int{0, 300, maxPacketSamples + 40} {
		if _, _, err := newDecoder(t).Conceal(n, nil, false); err == nil {
			t.Errorf("Conceal(%d) accepted", n)
		}
	}
}

func TestOpusEncoderFrame(t *testing.T) {
	for _, c := range []struct {
		ms    int
		ticks int
	}{{20, 960}, {40, 1920}, {60, 2880}} {
		enc, err := NewOpusEncoderFrame(32000, time.Duration(c.ms)*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		n := Samples(time.Duration(c.ms) * time.Millisecond)
		if enc.FrameSamples() != n {
			t.Fatalf("%d ms: FrameSamples %d, want %d", c.ms, enc.FrameSamples(), n)
		}
		out := make([]byte, MaxOpusBytes)
		for i := range 5 {
			k, err := enc.Encode(sine(n, i*n, 440, 0.3), out)
			if err != nil {
				t.Fatal(err)
			}
			if d := OpusPacketTicks48(out[:k]); d != c.ticks {
				t.Fatalf("%d ms: packet of %d ticks, want %d", c.ms, d, c.ticks)
			}
		}
		if _, err := enc.Encode(make([]float32, FrameSamples+1), out); err == nil {
			t.Fatalf("%d ms: a wrong frame length was encoded", c.ms)
		}
	}
	for _, d := range []time.Duration{0, 15 * time.Millisecond, 80 * time.Millisecond} {
		if _, err := NewOpusEncoderFrame(32000, d); err == nil {
			t.Errorf("frame %v accepted", d)
		}
	}
	if enc, err := NewOpusEncoder(24000); err != nil || enc.FrameSamples() != FrameSamples {
		t.Fatalf("NewOpusEncoder: %v, %v", enc, err)
	}
}
