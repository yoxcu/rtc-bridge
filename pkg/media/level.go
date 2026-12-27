package media

import "math"

// silentPower is the mean square below which a frame is reported as level 127
// (-127 dBov), the RFC 6464 floor.
var silentPower = math.Pow(10, -12.7)

// AudioLevel returns the RFC 6464 level of frame for the RTP audio-level header
// extension: -dBov as 0 (loudest) … 127 (silence), with full scale 1.0, so a
// full-scale sine is 3 (libwebrtc's RmsLevel convention). It is clamped because pion
// fails WriteSample for a level above 127.
func AudioLevel(frame []float32) uint8 {
	var e float64
	for _, v := range frame {
		e += float64(v) * float64(v)
	}
	if len(frame) == 0 || e/float64(len(frame)) <= silentPower {
		return 127
	}
	l := math.Round(-10 * math.Log10(e/float64(len(frame))))
	return uint8(min(max(l, 0), 127))
}

// IsSound tells audio someone could hear from silence and a quiet room's noise: a peak
// above -50 dBFS.
func IsSound(frame []float32) bool {
	for _, v := range frame {
		if v > soundPeak || v < -soundPeak {
			return true
		}
	}
	return false
}

const soundPeak = 0.00316

// OnSound returns src as a Source that runs f once, on the puller's goroutine, at the
// first frame that IsSound.
func OnSound(src Source, f func()) Source { return &onSound{src: src, f: f} }

type onSound struct {
	src Source
	f   func()
}

func (o *onSound) ReadPCM(dst []float32) bool {
	ok := o.src.ReadPCM(dst)
	if ok && o.f != nil && IsSound(dst) {
		o.f()
		o.f = nil
	}
	return ok
}
