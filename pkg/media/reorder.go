package media

import (
	"sync"
	"time"
)

// RTPPacket is the part of an RTP packet the receive path needs. Payload is owned by
// the packet: the Reorder holds on to it.
type RTPPacket struct {
	Seq     uint16
	TS      uint32
	Marker  bool // the last packet of a video frame
	Payload []byte
}

// Ordered is a packet released in sequence order. Lost is the number of sequence
// numbers skipped right before it, so the decoder knows to conceal a gap.
type Ordered struct {
	RTPPacket
	Lost int
}

// ReorderStats are a Reorder's counters since the previous Take.
type ReorderStats struct {
	Late    int           // dropped: arrived after its slot was declared lost
	Dup     int           // dropped: already delivered or already held
	Resyncs int           // sequence jumps too large to be loss or reordering
	Filled  int           // packets that filled a hole in time (late, or a retransmission)
	MaxHold time.Duration // longest a packet waited behind a hole
}

const (
	// maxReorderWindow keeps every in-window distance an int16 either way.
	maxReorderWindow = 1 << 14
	// maxLossRun is the longest forward sequence jump still taken as loss (a minute of
	// 20 ms audio packets, media-sdk's discontinuity threshold; ~16 s of a camera's);
	// a longer one is a restarted sequence and resyncs without counting loss, so a
	// stream that must not run on across it checks its own continuity.
	maxLossRun = 3000
	// StaleResync is how many consecutive packets far behind the window it takes to
	// accept them as a restarted sequence; one stray old packet must not resync.
	StaleResync = 3
)

type reorderSlot struct {
	p         RTPPacket
	at        time.Time // when it arrived, for held packets
	held      bool
	delivered bool // p.Seq was released; tells Dup from Late
}

// Reorder puts RTP packets back in sequence order with a bounded wait, replacing
// media-sdk/jitter (m2-verify media §3), which double-delivers duplicates and reports
// loss only cumulatively. In-order packets pass straight through; a packet behind a
// hole waits until it has been held for latency, then the hole is declared lost.
// It is deterministic (the caller passes now and calls Expire by Deadline), so it
// needs no goroutine or timer. Only Take may run on another goroutine than the track
// reader's.
type Reorder struct {
	mu      sync.Mutex
	latency time.Duration
	slots   []reorderSlot // the window, indexed by seq % len(slots)
	next    uint16        // the next seq to release
	top     uint16        // the farthest seq held, while held > 0
	started bool
	held    int
	stale   int // consecutive packets far behind next
	out     []Ordered
	acc     ReorderStats
}

// NewReorder returns a Reorder that waits at most latency for a missing packet, over a
// window of slots: a forward jump of window packets or more gives up every hole before
// it. window is a power of two up to 16384, so seq % window runs on across the 16-bit
// wrap. So it has to hold latency's worth of the stream's packets and its bursts (a
// camera's key frame is tens of packets in a few ms).
func NewReorder(latency time.Duration, window int) *Reorder {
	if window <= 0 || window > maxReorderWindow || window&(window-1) != 0 {
		panic("media: the Reorder window must be a power of two up to 16384")
	}
	return &Reorder{latency: latency, slots: make([]reorderSlot, window)}
}

// slot is seq's slot in the window.
func (r *Reorder) slot(seq uint16) *reorderSlot { return &r.slots[int(seq)%len(r.slots)] }

// Push adds a packet that arrived at now and returns the packets that are now in
// order. The returned slice is reused by the next Push or Expire.
func (r *Reorder) Push(p RTPPacket, now time.Time) []Ordered {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.out = r.out[:0]
	if !r.started {
		r.started = true
		r.next = p.Seq
	}
	d, window := int(int16(p.Seq-r.next)), len(r.slots)
	switch {
	case d < 0 && d > -window:
		r.stale = 0
		if s := r.slot(p.Seq); s.delivered && s.p.Seq == p.Seq {
			r.acc.Dup++
		} else {
			r.acc.Late++
		}
	case d < 0:
		if r.stale++; r.stale < StaleResync {
			r.acc.Late++
			break
		}
		r.resync(p, now)
	case d >= maxLossRun:
		r.resync(p, now)
	case d >= window:
		// A loss burst longer than the window: everything before p is given up on.
		r.restart(p, now, true)
	default:
		r.stale = 0
		s := r.slot(p.Seq)
		if s.held {
			r.acc.Dup++
			break
		}
		switch {
		case r.held == 0 || int16(p.Seq-r.top) > 0:
			r.top = p.Seq
		default: // a packet after it is held: p fills a hole
			r.acc.Filled++
		}
		*s = reorderSlot{p: p, at: now, held: true}
		r.held++
		r.drain(now)
	}
	return r.out
}

// Expire releases every packet that has waited at least latency behind a hole, with
// the packets before it in sequence order and the holes counted as lost.
func (r *Reorder) Expire(now time.Time) []Ordered {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.out = r.out[:0]
	for r.held > 0 {
		// The farthest expired packet decides how far to release; anything held
		// before it goes out with it, as order has to be kept.
		last := -1
		for d := 1; d < len(r.slots); d++ {
			if s := r.slot(r.next + uint16(d)); s.held && now.Sub(s.at) >= r.latency {
				last = d
			}
		}
		if last < 0 {
			break
		}
		r.release(r.next+uint16(last), now)
		r.drain(now)
	}
	return r.out
}

// FirstHeld returns the first held packet in sequence order that has a payload, still the
// Reorder's; false if there is none.
func (r *Reorder) FirstHeld() (RTPPacket, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for d := 1; r.held > 0 && d < len(r.slots); d++ {
		if s := r.slot(r.next + uint16(d)); s.held && len(s.p.Payload) > 0 {
			return s.p, true
		}
	}
	return RTPPacket{}, false
}

// Release gives up every hole before seq, a held packet's (FirstHeld), without waiting:
// the caller knows that nothing is missing there. It returns what Expire would.
func (r *Reorder) Release(seq uint16, now time.Time) []Ordered {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.out = r.out[:0]
	if s := r.slot(seq); s.held && s.p.Seq == seq {
		r.release(seq, now)
		r.drain(now)
	}
	return r.out
}

// Deadline returns when the oldest held packet expires, so the reader can bound its
// blocking read; false when nothing is held.
func (r *Reorder) Deadline() (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var dl time.Time
	if r.held == 0 {
		return dl, false
	}
	for i := range r.slots {
		if s := &r.slots[i]; s.held && (dl.IsZero() || s.at.Before(dl)) {
			dl = s.at
		}
	}
	return dl.Add(r.latency), true
}

// Take returns the counters since the previous Take and resets them.
func (r *Reorder) Take() ReorderStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.acc
	r.acc = ReorderStats{}
	return s
}

// Add folds b into a, e.g. to sum intervals.
func (a *ReorderStats) Add(b ReorderStats) {
	a.Late += b.Late
	a.Dup += b.Dup
	a.Resyncs += b.Resyncs
	a.Filled += b.Filled
	a.MaxHold = max(a.MaxHold, b.MaxHold)
}

// drain releases the held packets that are next in sequence.
func (r *Reorder) drain(now time.Time) {
	for {
		s := r.slot(r.next)
		if !s.held || s.p.Seq != r.next {
			return
		}
		r.emit(s, 0, now)
	}
}

// release emits every held packet up to and including seq, declaring the holes
// between them lost.
func (r *Reorder) release(seq uint16, now time.Time) {
	lost := 0
	for r.next != seq+1 {
		s := r.slot(r.next)
		if !s.held {
			lost++
			s.delivered = false
			r.next++
			continue
		}
		r.emit(s, lost, now)
		lost = 0
	}
}

// emit releases the held packet in s (which is r.next) and advances r.next.
func (r *Reorder) emit(s *reorderSlot, lost int, now time.Time) {
	r.acc.MaxHold = max(r.acc.MaxHold, now.Sub(s.at))
	r.out = append(r.out, Ordered{RTPPacket: s.p, Lost: lost})
	s.p.Payload = nil // the receiver owns it now; only the seq is kept for Dup
	s.held, s.delivered = false, true
	r.held--
	r.next++
}

// resync flushes what is held, in order, and restarts the sequence at p.
func (r *Reorder) resync(p RTPPacket, now time.Time) {
	r.acc.Resyncs++
	r.restart(p, now, false)
}

// restart flushes what is held, in order, and releases p as the new next packet. With
// loss set, the sequence numbers between the flushed packets and p count as lost.
func (r *Reorder) restart(p RTPPacket, now time.Time, loss bool) {
	r.stale = 0
	if r.held > 0 {
		for d := len(r.slots) - 1; d > 0; d-- {
			if r.slot(r.next + uint16(d)).held {
				r.release(r.next+uint16(d), now)
				break
			}
		}
	}
	lost := 0
	if loss {
		lost = int(p.Seq - r.next)
	}
	clear(r.slots)
	r.next = p.Seq
	s := r.slot(p.Seq)
	*s = reorderSlot{p: p, at: now, held: true}
	r.held = 1
	r.emit(s, lost, now)
}
