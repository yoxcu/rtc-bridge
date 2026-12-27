package media

import (
	"math"
	"sync"
)

// clipKnee is where the soft clip starts bending; below it samples pass bit-exact.
const clipKnee = 0.9

// Mixer sums any number of Sources into one (design §2 "mixer"): a participant that has
// nothing this frame contributes silence; ReadPCM returns false only if no input had audio.
// The sum is soft-clipped. Add/remove are safe while another goroutine reads.
type Mixer struct {
	mu      sync.Mutex // held across the input reads, so a removed input is never read again
	inputs  []*mixInput
	scratch []float32
}

// mixInput gives each Add its own identity, so the same Source may be added twice.
type mixInput struct{ src Source }

// NewMixer returns a mixer without inputs.
func NewMixer() *Mixer { return &Mixer{} }

// Add mixes src in from the next read on. remove takes it out again (once it returns,
// src is not read any more); it is idempotent.
func (m *Mixer) Add(src Source) (remove func()) {
	in := &mixInput{src: src}
	m.mu.Lock()
	m.inputs = append(m.inputs, in)
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		for i, x := range m.inputs {
			if x == in {
				m.inputs = append(m.inputs[:i], m.inputs[i+1:]...)
				return
			}
		}
	}
}

// ReadPCM implements Source. The first input with audio is read straight into dst, so a
// single participant below the clip knee passes through unchanged.
func (m *Mixer) ReadPCM(dst []float32) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cap(m.scratch) < len(dst) {
		m.scratch = make([]float32, len(dst))
	}
	buf := m.scratch[:len(dst)]
	got := false
	for _, in := range m.inputs {
		if !got {
			// A false read may have touched dst; the next true read overwrites all of it.
			got = in.src.ReadPCM(dst)
			continue
		}
		if in.src.ReadPCM(buf) {
			for i, s := range buf {
				dst[i] += s
			}
		}
	}
	if got {
		softClip(dst)
	}
	return got
}

// clipMax is the largest float32 below 1: the internal format is [-1, 1).
var clipMax = math.Nextafter32(1, 0)

// softClip leaves |x| <= clipKnee untouched and bends larger values smoothly towards ±1
// (tanh-shaped, slope 1 at the knee, monotonic, |x| never above clipMax).
func softClip(x []float32) {
	for i, s := range x {
		a := math.Abs(float64(s))
		if a <= clipKnee {
			continue
		}
		c := min(float32(clipKnee+(1-clipKnee)*math.Tanh((a-clipKnee)/(1-clipKnee))), clipMax)
		if s < 0 {
			c = -c
		}
		x[i] = c
	}
}
