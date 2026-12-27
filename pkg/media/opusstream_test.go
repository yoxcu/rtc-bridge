package media

import (
	"reflect"
	"testing"
)

// streamFixture is a 440 Hz tone as RTP packets with contiguous seq and ts.
type streamFixture struct {
	t    *testing.T
	pkts [][]byte
	sink *collect
	s    *OpusStream
	seen int // sink samples accounted for by earlier checks
}

func newStreamFixture(t *testing.T) *streamFixture {
	t.Helper()
	f := &streamFixture{t: t, pkts: encodeTone(t, 60, 440), sink: &collect{}}
	var err error
	if f.s, err = NewOpusStream(f.sink); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *streamFixture) write(seq uint16, ts uint32, payload []byte, lost int) {
	f.s.Write(Ordered{RTPPacket: RTPPacket{Seq: seq, TS: ts, Payload: payload}, Lost: lost})
}

// play writes packets [from, to) at their natural seq and ts plus offsets.
func (f *streamFixture) play(from, to int, seqOff uint16, tsOff uint32, lost int) {
	for i := from; i < to; i++ {
		f.write(uint16(i)+seqOff, uint32(i)*960+tsOff, f.pkts[i], lost)
		lost = 0
	}
}

func (f *streamFixture) check(want StreamStats) StreamStats {
	f.t.Helper()
	got := f.s.Take()
	peak := got.Peak
	got.Peak, want.Peak = 0, 0
	if got != want {
		f.t.Errorf("stats\n got %+v\nwant %+v", got, want)
	}
	if n := len(f.sink.s) - f.seen; n != got.Samples {
		f.t.Errorf("sink got %d samples, stats say %d", n, got.Samples)
	}
	f.seen = len(f.sink.s)
	if got.Samples > 0 && (peak < 0.2 || peak > 0.5) {
		f.t.Errorf("peak %.3f", peak)
	}
	got.Peak = peak
	return got
}

func TestOpusStreamContinuous(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 60, 0, 0, 0)
	f.check(StreamStats{Packets: 60, Samples: 60 * FrameSamples})
	if z := f.s.Take(); z != (StreamStats{}) {
		t.Errorf("after Take %+v", z)
	}
}

func TestOpusStreamDTXGapIsZeros(t *testing.T) {
	f := newStreamFixture(t)
	const gap = 2*960 + 3*7 // shorter than maxGapFill and not a 20 ms multiple: filled exactly
	f.play(0, 30, 0, 0, 0)
	f.play(30, 60, 0, gap, 0) // seq contiguous, ts jumps
	f.check(StreamStats{Packets: 60, DTXGaps: 1, DTXSamples: gap / 3, Samples: 60*FrameSamples + gap/3})
	z := f.sink.s[30*FrameSamples : 30*FrameSamples+gap/3]
	for i, v := range z {
		if v != 0 {
			t.Fatalf("DTX fill sample %d = %v", i, v)
		}
	}
	if r := rms(f.sink.s[30*FrameSamples+gap/3:][:FrameSamples]); r < 0.05 {
		t.Errorf("audio after the gap rms %.3f", r)
	}
}

// A pause longer than maxGapFill writes only maxGapFill of zeros: the rest has passed
// as underrun silence downstream already.
func TestOpusStreamLongDTXGapIsCapped(t *testing.T) {
	f := newStreamFixture(t)
	const gap = 19 * 960
	f.play(0, 30, 0, 0, 0)
	f.play(30, 60, 0, gap, 0)
	f.check(StreamStats{Packets: 60, DTXGaps: 1, DTXSamples: gap / 3, Samples: 60*FrameSamples + maxGapFill})
	if r := rms(f.sink.s[30*FrameSamples+maxGapFill:][:FrameSamples]); r < 0.05 {
		t.Errorf("audio after the gap rms %.3f", r)
	}
}

// Element Call's DTX through the real-time ring the bridge plays from: whatever the
// pause length, the latency of the next talk spurt is what it was before the pause
// (writing the whole pause as zeros when speech resumes added 80-280 ms).
func TestOpusStreamDTXKeepsRingLatency(t *testing.T) {
	pkts := encodeTone(t, 60, 440)
	for _, pause := range []int{1, 3, 5, 8, 10, 15, 19, 40} { // frames without packets
		ring := NewRing(1600, 4800) // wa.DefaultRing: 100 ms prefill, 300 ms max
		s, err := NewOpusStream(ring)
		if err != nil {
			t.Fatal(err)
		}
		pull := make([]float32, FrameSamples)
		var before int
		for wall, i := 0, 0; i < 60; wall++ {
			// One packet per 20 ms tick, none during the pause after packet 29.
			if i < 30 || wall >= 30+pause {
				ts := uint32(i) * 960
				if i >= 30 {
					ts += uint32(pause) * 960
				}
				s.Write(Ordered{RTPPacket: RTPPacket{Seq: uint16(i), TS: ts, Payload: pkts[i]}})
				i++
			}
			ring.ReadPCM(pull)
			if i == 30 && wall == 29 {
				before = ring.Take().Fill
			}
		}
		if after := ring.Take().Fill; after > before+FrameSamples {
			t.Errorf("pause of %d frames: ring fill %d ms after it, %d ms before", pause,
				Duration(after).Milliseconds(), Duration(before).Milliseconds())
		}
	}
}

func TestOpusStreamOneLost(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	f.play(21, 60, 0, 0, 1)
	st := f.s.Take()
	if st.Lost != 1 || st.FEC+st.PLCFrames != 1 || st.ConcealedSamples != FrameSamples ||
		st.Samples != 60*FrameSamples || st.Packets != 59 || st.DecodeErrors != 0 || st.DTXGaps != 0 {
		t.Errorf("stats %+v", st)
	}
	if r := rms(f.sink.s[20*FrameSamples:][:FrameSamples]); r < 0.05 {
		t.Errorf("concealed rms %.3f", r)
	}
}

func TestOpusStreamFECWhenNextHasLBRR(t *testing.T) {
	f := newStreamFixture(t)
	i := 20
	for !OpusHasLBRR(f.pkts[i+1]) {
		i++
	}
	f.play(0, i, 0, 0, 0)
	f.play(i+1, 60, 0, 0, 1)
	f.check(StreamStats{Packets: 59, Lost: 1, FEC: 1, ConcealedSamples: FrameSamples, Samples: 60 * FrameSamples})
}

func TestOpusStreamBurst(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	f.play(23, 60, 0, 0, 3)
	st := f.s.Take()
	if st.Lost != 3 || st.FEC+st.PLCFrames != 3 || st.ConcealedSamples != 3*FrameSamples || st.Samples != 60*FrameSamples {
		t.Errorf("stats %+v", st)
	}
}

func TestOpusStreamLossBeyond120msIsPLCThenZeros(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	f.play(30, 60, 0, 0, 10)
	f.check(StreamStats{Packets: 50, Lost: 10, PLCFrames: 10, ConcealedSamples: 10 * FrameSamples,
		Samples: 50*FrameSamples + maxPacketSamples + maxGapFill})
	tail := f.sink.s[20*FrameSamples+maxPacketSamples:][:maxGapFill]
	for i, v := range tail {
		if v != 0 {
			t.Fatalf("sample %d after 120 ms of PLC = %v", i, v)
		}
	}
}

func TestOpusStreamLossInsideDTXPause(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	// One packet lost, but ts says 380 ms passed: conceal one packet, then (capped) zeros.
	f.play(20, 60, 1, 19*960, 1)
	f.check(StreamStats{Packets: 60, Lost: 1, PLCFrames: 1, ConcealedSamples: 19 * FrameSamples,
		Samples: 61*FrameSamples + maxGapFill})
	tail := f.sink.s[21*FrameSamples:][:maxGapFill]
	for i, v := range tail {
		if v != 0 {
			t.Fatalf("sample %d after the concealed packet = %v", i, v)
		}
	}
}

func TestOpusStreamDTXPackets(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	// Silent stretch as libopus DTX emits it: 1-byte TOC-only packets, 20 ms each.
	for i := 20; i < 40; i++ {
		f.write(uint16(i), uint32(i)*960, []byte{0x48}, 0)
	}
	f.play(40, 60, 0, 0, 0)
	f.check(StreamStats{Packets: 60, DTXPackets: 20, Samples: 60 * FrameSamples})
}

func TestOpusStreamSkipsPaddingAndInvalid(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	// A padding-only packet takes a seq but carries no audio and no time.
	f.write(20, 20*960, nil, 0)
	f.play(20, 30, 1, 0, 0)
	f.check(StreamStats{Packets: 31, Samples: 30 * FrameSamples})

	// Loss before a padding packet is carried to the next audio packet; an invalid
	// packet is concealed like a lost one.
	f.write(32, 30*960, nil, 1)
	f.write(33, 30*960, []byte{0x4b}, 0)
	f.play(32, 60, 2, 0, 0)
	st := f.s.Take()
	if st.Packets != 30 || st.Lost != 1 || st.FEC+st.PLCFrames != 2 || st.DecodeErrors != 1 ||
		st.ConcealedSamples != 2*FrameSamples || st.Samples != 30*FrameSamples || len(f.sink.s) != 60*FrameSamples {
		t.Errorf("stats %+v, sink %d", st, len(f.sink.s))
	}
}

func TestOpusStreamResync(t *testing.T) {
	f := newStreamFixture(t)
	f.play(0, 20, 0, 0, 0)
	f.play(20, 40, 0, 20*48000, 0) // 20 s forward
	f.play(40, 60, 0, 0, 2)        // and back, with loss: not concealed either
	f.check(StreamStats{Packets: 60, Lost: 2, Resyncs: 2, Samples: 60 * FrameSamples})
}

// Add sums every counter, so no caller has to keep its own copy of the field list.
func TestStatsAddCoversEveryField(t *testing.T) {
	for _, pair := range []struct{ a, b any }{{&StreamStats{}, &StreamStats{}}, {&ReorderStats{}, &ReorderStats{}}} {
		b := reflect.ValueOf(pair.b).Elem()
		for i := range b.NumField() {
			switch f := b.Field(i); f.Kind() {
			case reflect.Int, reflect.Int64:
				f.SetInt(3)
			case reflect.Float32:
				f.SetFloat(0.5)
			}
		}
		switch a := pair.a.(type) {
		case *StreamStats:
			a.Add(*pair.b.(*StreamStats))
			a.Add(*pair.b.(*StreamStats))
		case *ReorderStats:
			a.Add(*pair.b.(*ReorderStats))
			a.Add(*pair.b.(*ReorderStats))
		}
		av := reflect.ValueOf(pair.a).Elem()
		for i := range av.NumField() {
			f, name := av.Field(i), av.Type().Field(i).Name
			if f.IsZero() {
				t.Errorf("%s.%s not added", av.Type().Name(), name)
			}
		}
	}
}
