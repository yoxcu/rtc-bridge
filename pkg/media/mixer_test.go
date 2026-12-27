package media

import (
	"math"
	"math/rand/v2"
	"sync"
	"testing"
)

func TestMixerSilenceWhenNone(t *testing.T) {
	m := NewMixer()
	dst := make([]float32, FrameSamples)
	if m.ReadPCM(dst) {
		t.Fatal("no inputs, but audio")
	}
	m.Add(emptySource{})
	m.Add(NewRing(10, 20))
	if m.ReadPCM(dst) {
		t.Fatal("inputs without audio, but audio")
	}
}

func TestMixerSum(t *testing.T) {
	m := NewMixer()
	m.Add(emptySource{}) // has nothing: contributes silence, even though it scribbles
	m.Add(&constSource{v: 0.25})
	m.Add(emptySource{})
	m.Add(&constSource{v: -0.5})
	m.Add(&constSource{v: 0.125})
	dst := make([]float32, FrameSamples)
	if !m.ReadPCM(dst) {
		t.Fatal("no audio")
	}
	for i, s := range dst {
		if s != -0.125 {
			t.Fatalf("sample %d = %v, want -0.125", i, s)
		}
	}
	// The same source added twice counts twice.
	c := &constSource{v: 0.25}
	m2 := NewMixer()
	m2.Add(c)
	m2.Add(c)
	if !m2.ReadPCM(dst) || dst[0] != 0.5 {
		t.Fatalf("twice: %v", dst[0])
	}
}

func TestMixerSinglePassthroughBitExact(t *testing.T) {
	in := make([]float32, 4*FrameSamples)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range in {
		in[i] = (rng.Float32()*2 - 1) * clipKnee
	}
	in[0], in[1], in[2] = clipKnee, -clipKnee, 0
	m := NewMixer()
	m.Add(emptySource{})
	m.Add(NewClip(in, false))
	m.Add(emptySource{})
	dst := make([]float32, FrameSamples)
	for f := range 4 {
		if !m.ReadPCM(dst) {
			t.Fatalf("frame %d: no audio", f)
		}
		for i, s := range dst {
			if want := in[f*FrameSamples+i]; math.Float32bits(s) != math.Float32bits(want) {
				t.Fatalf("frame %d sample %d = %v, want %v", f, i, s, want)
			}
		}
	}
	if m.ReadPCM(dst) {
		t.Fatal("clip exhausted, but audio")
	}
}

func TestSoftClip(t *testing.T) {
	// Identity up to the knee, bounded, odd, monotonic and continuous above it.
	prev := float32(0)
	for i := range 20001 {
		x := float32(i) * 1e-3 // 0 .. 20
		y := []float32{x, -x}
		softClip(y)
		switch {
		case x <= clipKnee && y[0] != x:
			t.Fatalf("clip(%v) = %v below the knee", x, y[0])
		case y[0] > clipMax || y[0] < 0:
			t.Fatalf("clip(%v) = %v out of [0, 1)", x, y[0])
		case y[1] != -y[0]:
			t.Fatalf("clip(-%v) = %v, want %v", x, y[1], -y[0])
		case y[0] < prev:
			t.Fatalf("not monotonic at %v: %v < %v", x, y[0], prev)
		case y[0]-prev > 1.001e-3:
			t.Fatalf("jump at %v: %v → %v", x, prev, y[0])
		}
		prev = y[0]
	}
	if prev < 0.999 {
		t.Fatalf("clip(20) = %v, should approach 1", prev)
	}
	y := []float32{1e30, -1e30, float32(math.Inf(1))}
	softClip(y)
	if y[0] != clipMax || y[1] != -clipMax || y[2] != clipMax {
		t.Fatalf("huge inputs: %v", y)
	}
	// A loud mix is clipped, not wrapped.
	m := NewMixer()
	m.Add(&constSource{v: 0.8})
	m.Add(&constSource{v: 0.8})
	dst := make([]float32, 4)
	if !m.ReadPCM(dst) || dst[0] <= clipKnee || dst[0] >= 1 {
		t.Fatalf("0.8+0.8 mixed to %v", dst[0])
	}
}

func TestMixerAddRemoveDuringReads(t *testing.T) {
	m := NewMixer()
	base := m.Add(&constSource{v: 0.125})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		dst := make([]float32, FrameSamples)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if !m.ReadPCM(dst) {
				t.Error("base input lost")
				return
			}
			// base + 0..4 inputs of 0.125 each: an exact multiple, never clipped.
			if k := dst[0] / 0.125; k != float32(int(k)) || k < 1 || k > 5 {
				t.Errorf("read %v", dst[0])
				return
			}
		}
	})
	var adders sync.WaitGroup
	for range 4 {
		adders.Go(func() {
			for range 500 {
				r := NewRing(FrameSamples, 4*FrameSamples)
				r.WritePCM(make([]float32, 2*FrameSamples))
				remove := m.Add(&constSource{v: 0.125})
				removeRing := m.Add(r)
				remove()
				removeRing()
				remove() // idempotent
			}
		})
	}
	adders.Wait()
	close(stop)
	wg.Wait()

	// After remove returns, the input is not read any more; base's remove is idempotent.
	c := &constSource{v: 0.25}
	remove := m.Add(c)
	dst := make([]float32, 8)
	m.ReadPCM(dst)
	remove()
	n := c.reads.Load()
	m.ReadPCM(dst)
	if c.reads.Load() != n || dst[0] != 0.125 {
		t.Fatalf("removed input still read (%d → %d), dst %v", n, c.reads.Load(), dst[0])
	}
	base()
	base()
	if m.ReadPCM(dst) {
		t.Fatal("all removed, but audio")
	}
}
