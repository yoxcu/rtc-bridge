package media

import (
	"math"
	"sync"
	"time"
)

// Clip is a Source that plays samples from memory, optionally looping.
// Once a non-looping clip is exhausted it returns false.
type Clip struct {
	mu      sync.Mutex
	samples []float32
	pos     int
	loop    bool
}

// NewClip plays samples (not copied), looping if loop is set.
func NewClip(samples []float32, loop bool) *Clip { return &Clip{samples: samples, loop: loop} }

// ReadPCM implements Source. The last partial frame of a non-looping clip is padded
// with silence.
func (c *Clip) ReadPCM(dst []float32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.samples) == 0 || (!c.loop && c.pos >= len(c.samples)) {
		return false
	}
	for n := 0; n < len(dst); {
		if c.pos == len(c.samples) {
			if !c.loop {
				clear(dst[n:])
				break
			}
			c.pos = 0
		}
		k := copy(dst[n:], c.samples[c.pos:])
		c.pos += k
		n += k
	}
	return true
}

// Tone is one segment of a test signal; Hz == 0 is silence.
type Tone struct {
	Hz  float64
	Dur time.Duration
}

// Tones renders a sequence of sine segments at amplitude amp, with 5 ms fades at each
// segment edge so the joins don't click.
func Tones(amp float32, seq ...Tone) []float32 {
	fade := Samples(5 * time.Millisecond)
	var out []float32
	for _, t := range seq {
		n := Samples(t.Dur)
		seg := make([]float32, n)
		if t.Hz != 0 {
			for i := range seg {
				g := float32(1)
				if e := min(i, n-1-i); e < fade {
					g = float32(e) / float32(fade)
				}
				seg[i] = amp * g * float32(math.Sin(2*math.Pi*t.Hz*float64(i)/SampleRate))
			}
		}
		out = append(out, seg...)
	}
	return out
}

// Ringback is one 5 s period of the European ringback tone (425 Hz for 1 s, then 4 s of
// silence), for a looping Clip: what the Matrix side hears while WhatsApp rings.
func Ringback() []float32 {
	return Tones(0.2, Tone{425, time.Second}, Tone{0, 4 * time.Second})
}

// TestBeeps is the default outbound test signal: three rising beeps, then a pause.
// Distinct pitches make dropouts and reordering audible; the period is 2 s.
func TestBeeps() []float32 {
	const beep, gap = 300 * time.Millisecond, 150 * time.Millisecond
	return Tones(0.3,
		Tone{440, beep}, Tone{0, gap},
		Tone{660, beep}, Tone{0, gap},
		Tone{880, beep}, Tone{0, 2*time.Second - 3*beep - 2*gap},
	)
}
