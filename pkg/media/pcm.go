// Package media is the bridge's audio pipeline: buffers, pacing, files and test
// signals. It has no network dependencies, so everything in it is testable offline
// (design §6).
//
// One internal format everywhere: mono float32 in [-1, 1) at 16 kHz, the rate both
// meowcaller and our Opus codec use directly (design §2), so nothing resamples.
package media

import "time"

const (
	// SampleRate is the internal sample rate in Hz.
	SampleRate = 16000
	// FrameSamples is the internal frame: 20 ms.
	FrameSamples = SampleRate / 50
)

// Samples converts a duration to a sample count, truncating.
func Samples(d time.Duration) int { return int(d * SampleRate / time.Second) }

// Duration converts a sample count to a duration.
func Duration(n int) time.Duration { return time.Duration(n) * time.Second / SampleRate }
