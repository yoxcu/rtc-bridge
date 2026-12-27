package media

import (
	"fmt"
	"math"
	"sync"
)

// Ring is the bounded FIFO between a pushing and a pulling clock (design §2). It is
// both a Sink and a Source, accepts writes and reads of any length, so it also does
// all re-chunking (e.g. meowcaller's 60 ms frames to our 20 ms ones).
//
// Policy:
//   - Reads return false until Prefill samples are buffered.
//   - A read that finds fewer samples than requested is an underrun: it returns false,
//     keeps what is buffered and waits for Prefill again.
//   - A write that would exceed Max drops the oldest samples down to Prefill, so latency
//     snaps back to its target in one step instead of creeping at Max.
//   - Late audio, as Continue tells it from a pause of the talker, raises Prefill and Max by
//     how late it was, up to maxExtra: a network whose jitter Prefill does not cover costs
//     one gap, not one per late packet. calmReads of playing without any take it back step
//     by step, from the next pause on. The clock is the reads'.
//
// Safe for one writer and one reader goroutine (and Take from a third).
type Ring struct {
	mu      sync.Mutex
	buf     []float32 // max+maxExtra
	max     int
	head    int // index of the oldest sample
	n       int // buffered samples
	prefill int
	primed  bool
	extra   int       // what late audio added to prefill and to the maximum
	dry     bool      // it ran dry, and nothing was written since
	starved int       // samples asked for while dry
	calm    int       // samples read since the last late audio or step back
	acc     RingStats // counters since the last Take
}

const (
	maxExtra  = 200 * SampleRate / 1000 // so at most 300 ms wait in a RingPrefill ring
	maxLate   = SampleRate              // audio later than this is taken for a pause
	calmReads = 10 * SampleRate         // of playing per step back
	extraStep = 20 * SampleRate / 1000
)

// RingStats are a Ring's counters since the previous Take; Fill is the current level.
type RingStats struct {
	In, Out   int     // samples written / read
	Writes    int     // WritePCM calls (packets, for a ring fed by a network leg)
	Underruns int     // reads that found too little
	Overflows int     // writes that dropped old samples
	Dropped   int     // samples dropped by overflows
	Peak      float32 // largest |sample| written
	Fill      int     // samples buffered now
	Late      int     // times the audio went on after the ring had run dry (Continue)
	Extra     int     // samples late audio has added to the prefill by now
}

// Add is s and t together: two rings' counters (Peak is the larger one).
func (s RingStats) Add(t RingStats) RingStats {
	return RingStats{In: s.In + t.In, Out: s.Out + t.Out, Writes: s.Writes + t.Writes,
		Underruns: s.Underruns + t.Underruns, Overflows: s.Overflows + t.Overflows, Dropped: s.Dropped + t.Dropped,
		Peak: max(s.Peak, t.Peak), Fill: s.Fill + t.Fill, Late: s.Late + t.Late, Extra: max(s.Extra, t.Extra)}
}

// NewRing returns a ring that holds at most max samples and starts reading once prefill
// samples are buffered. It panics if max <= prefill.
func NewRing(prefill, max int) *Ring {
	if prefill < 0 || max <= prefill {
		panic(fmt.Sprintf("media: NewRing(prefill=%d, max=%d): need 0 <= prefill < max", prefill, max))
	}
	return &Ring{buf: make([]float32, max+maxExtra), max: max, prefill: prefill}
}

// Continue says that the next write goes on right where the last one ended: if the ring has
// run dry since then, the audio was late, and it was not the talker who paused. A writer
// that cannot tell never calls it, and the ring keeps its Prefill.
func (r *Ring) Continue() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.dry || r.starved > maxLate {
		return
	}
	r.acc.Late++
	r.extra = min(r.extra+r.starved, maxExtra)
	r.calm = 0
}

// WritePCM implements Sink.
func (r *Ring) WritePCM(src []float32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.acc.In += len(src)
	r.acc.Writes++
	for _, s := range src {
		if a := float32(math.Abs(float64(s))); a > r.acc.Peak {
			r.acc.Peak = a
		}
	}
	r.dry, r.starved = false, 0
	if r.n+len(src) > r.max+r.extra {
		drop := r.n + len(src) - r.prefill - r.extra
		r.acc.Overflows++
		r.acc.Dropped += drop
		if drop > r.n {
			src = src[drop-r.n:]
			drop = r.n
		}
		r.head = (r.head + drop) % len(r.buf)
		r.n -= drop
	}
	tail := (r.head + r.n) % len(r.buf)
	c := copy(r.buf[tail:], src)
	copy(r.buf, src[c:])
	r.n += len(src)
}

// ReadPCM implements Source.
func (r *Ring) ReadPCM(dst []float32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.primed {
		if r.dry {
			r.starved += len(dst)
		}
		if r.n < r.prefill+r.extra || r.n < len(dst) {
			return false
		}
		r.primed = true
	}
	if r.n < len(dst) {
		r.acc.Underruns++
		r.primed = false
		r.dry, r.starved = true, len(dst)
		return false
	}
	c := copy(dst, r.buf[r.head:min(r.head+len(dst), len(r.buf))])
	copy(dst[c:], r.buf)
	r.head = (r.head + len(dst)) % len(r.buf)
	r.n -= len(dst)
	r.acc.Out += len(dst)
	if r.calm += len(dst); r.calm >= calmReads {
		r.calm, r.extra = 0, max(0, r.extra-extraStep)
	}
	return true
}

// Take returns the counters since the previous Take and resets them.
func (r *Ring) Take() RingStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.acc
	s.Fill, s.Extra = r.n, r.extra
	r.acc = RingStats{}
	return s
}
