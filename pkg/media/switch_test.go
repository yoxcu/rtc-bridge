package media

import (
	"sync"
	"sync/atomic"
	"testing"
)

// constSource always has audio: every sample is v. reads counts its ReadPCM calls.
type constSource struct {
	v     float32
	reads atomic.Int64
}

func (c *constSource) ReadPCM(dst []float32) bool {
	c.reads.Add(1)
	for i := range dst {
		dst[i] = c.v
	}
	return true
}

// emptySource never has audio, and scribbles on dst to prove callers ignore it.
type emptySource struct{}

func (emptySource) ReadPCM(dst []float32) bool {
	for i := range dst {
		dst[i] = 0.5
	}
	return false
}

func TestSwitchSetUnset(t *testing.T) {
	var s Switch
	dst := make([]float32, FrameSamples)
	if s.ReadPCM(dst) {
		t.Fatal("zero Switch has audio")
	}
	a, b := &constSource{v: 0.1}, &constSource{v: 0.2}
	s.Set(a)
	if !s.ReadPCM(dst) || dst[0] != 0.1 || dst[len(dst)-1] != 0.1 {
		t.Fatalf("source a: %v", dst[0])
	}
	s.Set(b)
	if !s.ReadPCM(dst) || dst[0] != 0.2 {
		t.Fatalf("source b: %v", dst[0])
	}
	if a.reads.Load() != 1 || b.reads.Load() != 1 {
		t.Fatalf("reads a=%d b=%d", a.reads.Load(), b.reads.Load())
	}
	s.Set(emptySource{})
	if s.ReadPCM(dst) {
		t.Fatal("empty source has audio")
	}
	s.Set(nil)
	if s.ReadPCM(dst) {
		t.Fatal("unset Switch has audio")
	}
}

func TestSwitchConcurrent(t *testing.T) {
	var s Switch
	srcs := []Source{&constSource{v: 0.1}, &constSource{v: 0.2}, nil, emptySource{}}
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
			if s.ReadPCM(dst) && dst[0] != 0.1 && dst[0] != 0.2 {
				t.Errorf("read %v", dst[0])
				return
			}
		}
	})
	for i := range 2000 {
		s.Set(srcs[i%len(srcs)])
	}
	// Once Set returns, the previous source is not read any more.
	last := &constSource{v: 0.1}
	s.Set(last)
	s.Set(nil)
	n := last.reads.Load()
	for range 100 {
		s.ReadPCM(make([]float32, 8))
	}
	close(stop)
	wg.Wait()
	if last.reads.Load() != n {
		t.Fatal("replaced source still read")
	}
}
