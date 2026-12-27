package media

import (
	"math"
	"testing"
)

func TestAudioLevel(t *testing.T) {
	sine := func(amp float64) []float32 {
		s := make([]float32, FrameSamples)
		for i := range s {
			s[i] = float32(amp * math.Sin(2*math.Pi*440*float64(i)/SampleRate))
		}
		return s
	}
	square := make([]float32, FrameSamples)
	for i := range square {
		square[i] = float32(1 - 2*(i/20%2))
	}
	for _, c := range []struct {
		name  string
		frame []float32
		want  uint8
	}{
		{"full-scale square", square, 0},
		{"full-scale sine", sine(1), 3},
		{"0.3 sine", sine(0.3), 13},
		{"1e-4 sine", sine(1e-4), 83},
		{"1e-8 sine clamps", sine(1e-8), 127},
		{"zeros", make([]float32, FrameSamples), 127},
		{"empty", nil, 127},
		{"clipping input clamps", []float32{4, -4}, 0},
	} {
		if got := AudioLevel(c.frame); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}
