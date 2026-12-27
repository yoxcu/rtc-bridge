package media

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp/codecs"
	"github.com/rs/zerolog"
)

const (
	// minCameraSize: a key frame smaller on either side is one of the SFU's blank
	// frames (six 8×8 key frames before an unsubscribe's EOF, m7-plan [lk] §3), never a
	// camera's picture.
	minCameraSize = 16
	// pliRetry is how long a PLI waits for its key frame before it is sent again: the
	// SFU passes one per layer on to the publisher at most every second (500 ms for LOW,
	// SFU receiver_base.go:60-66), so a faster retry would be dropped there (D25). It is
	// no floor of ours: after a key frame the next request asks at once.
	pliRetry = time.Second
	// pictureIDs is the modulus of the VP8 PictureIDs the SFU forwards: its munger
	// numbers a downtrack's frames without a gap, across its own drops and layer
	// switches, in 15 bits (livekit pkg/sfu/codecmunger/vp8.go:139, :264, :278).
	pictureIDs = 1 << 15

	// VP8Latency is a video packet's wait behind a hole in the Reorder before an assembler:
	// the sender retransmits what is NACKed, and the SFU's retransmissions repaired every
	// hole in 50-150 ms (m7-plan D36).
	VP8Latency = 300 * time.Millisecond
	// VP8Window holds 300 ms of a 2 Mbit/s camera and several key frames, so a key frame's
	// burst gives up no hole before its repair (D36).
	VP8Window = 512

	// maxVP8Frame bounds a frame whose marker never comes: a second of a 16 Mbit/s camera.
	maxVP8Frame = 2 << 20
)

// VP8RxStats are a VP8 stream's receive counters since the previous Take.
type VP8RxStats struct {
	Frames, KeyFrames int // handed on
	// Dropped frames were not handed on: broken by a hole given up, cut off at a layer
	// switch, paused, while waiting for a key frame, or smaller than 16×16 (the SFU's
	// blanks).
	Dropped     int
	Lost        int // holes given up
	Filled      int // packets that filled a hole in time (retransmissions)
	Dup         int // duplicate packets
	SizeChanges int // key frames whose size differs from the one before
	PLIs        int
	W, H        int // the newest key frame's size; 0 if none came
}

// Add sums b into s; W, H become b's if it has a size.
func (s *VP8RxStats) Add(b VP8RxStats) {
	s.Frames += b.Frames
	s.KeyFrames += b.KeyFrames
	s.Dropped += b.Dropped
	s.Lost += b.Lost
	s.Filled += b.Filled
	s.Dup += b.Dup
	s.SizeChanges += b.SizeChanges
	s.PLIs += b.PLIs
	if b.W > 0 {
		s.W, s.H = b.W, b.H
	}
}

// VP8Assembler turns one stream's ordered VP8 RTP into whole frames (m7-plan D36):
// a frame starts at a partition head (S=1, PID=0), takes the packets of its timestamp
// and ends at the marker, with no hole. A new head drops a frame still open (the
// cut-off frame at a layer switch), empty payloads count for the sequence only
// (padding), and after any dropped frame it drops until a key frame. A hole between
// frames may have held only padding, which the SFU never retransmits (its bandwidth
// probes, livekit pkg/sfu/downtrack.go:1355-1362): the next head's PictureID tells
// whether a frame was in it, as it does after a Reorder resync, which reports no hole.
// Without PictureIDs every hole is a lost frame. It asks for the key frame with a PLI
// on its own stream, the one PLI path (D25), and so does WantKey. It runs on the reader's
// goroutine; only Take and WantKey run elsewhere. pkg/lk's cameras and pkg/sig's peer
// video share it. NewVP8Assembler gives Paused, Now, Repairing and WantKey harmless
// defaults; the owner sets the rest, all before the first Write.
type VP8Assembler struct {
	Deliver   func(VideoFrame) bool // takes a whole frame; false = paused, the frame is a gap
	Paused    func() bool           // no PLI while paused
	PLI       func() error          // a PLI for this stream
	Now       func() time.Time      // the reader's clock
	Repairing func() bool           // the Reorder waits for a hole's repair, which a PLI would cancel
	WantKey   *atomic.Bool          // someone wants a key frame: a PLI with the next packet
	Log       zerolog.Logger
	Name      string    // the stream's, in the log lines
	Since     time.Time // the subscribe or accept, for the first key frame's delay

	open, key bool // a frame is being assembled, and it is a key frame
	ts        uint32
	pid       int // the last frame head's PictureID; -1 before the first, or without one
	buf       []byte
	needKey   bool      // frames are dropped until a key frame
	lastPLI   time.Time // our PLI no key frame has answered yet
	w, h      int       // the last key frame's size; 0 before the first
	loggedErr bool

	mu sync.Mutex // st, shared with Take
	st VP8RxStats
}

// NewVP8Assembler returns an assembler that waits for its first key frame.
func NewVP8Assembler() *VP8Assembler {
	return &VP8Assembler{Now: time.Now, Repairing: func() bool { return false },
		Paused: func() bool { return false }, WantKey: &atomic.Bool{}, needKey: true, pid: -1}
}

// Write takes the next packet or hole in sequence order.
func (a *VP8Assembler) Write(o Ordered) {
	now := a.Now()
	if o.Lost > 0 {
		a.count(func(st *VP8RxStats) { st.Lost++ })
		if a.open || a.pid < 0 {
			a.broken()
		} // else the next head's PictureID tells whether a frame was lost
	}
	if len(o.Payload) == 0 {
		return // padding
	}
	var vp codecs.VP8Packet
	data, err := vp.Unmarshal(o.Payload)
	switch {
	case err != nil || len(data) == 0:
		a.broken()
	case vp.S == 1 && vp.PID == 0:
		if a.open {
			a.drop() // its marker never came
		}
		a.follow(&vp)
		a.open, a.ts, a.key, a.buf = true, o.TS, data[0]&1 == 0, append(a.buf[:0], data...)
	case a.open && o.TS == a.ts && len(a.buf)+len(data) > maxVP8Frame:
		a.buf = nil
		a.broken() // the rest of it has no head
	case a.open && o.TS == a.ts:
		a.buf = append(a.buf, data...)
	default:
		a.broken() // a frame without its head
	}
	if !a.open || !a.key {
		a.ask(now) // the packets of a key frame being assembled answer every request
	}
	if a.open && o.Marker {
		a.complete(now)
	}
}

// follow waits for a key frame if the frame head vp does not continue the PictureIDs.
func (a *VP8Assembler) follow(vp *codecs.VP8Packet) {
	if a.pid >= 0 && !a.next(vp) {
		a.needKey = true // a frame was lost
	}
	a.pid = -1
	if vp.I == 1 {
		a.pid = int(vp.PictureID)
	}
}

// next reports whether vp's PictureID is the one after the last frame head's.
func (a *VP8Assembler) next(vp *codecs.VP8Packet) bool {
	return a.pid >= 0 && vp.I == 1 && int(vp.PictureID) == (a.pid+1)%pictureIDs
}

// Continues reports whether payload starts the frame after the last one written, which is
// over: a hole between the two held no video.
func (a *VP8Assembler) Continues(payload []byte) bool {
	var vp codecs.VP8Packet
	data, err := vp.Unmarshal(payload)
	return !a.open && err == nil && len(data) > 0 && vp.S == 1 && vp.PID == 0 && a.next(&vp)
}

// broken drops the open frame, if any, and waits for a key frame.
func (a *VP8Assembler) broken() {
	if a.open {
		a.drop()
	}
	a.needKey = true
}

func (a *VP8Assembler) drop() {
	a.open, a.needKey = false, true
	a.count(func(st *VP8RxStats) { st.Dropped++ })
}

// complete hands the frame on, unless it waits for a key frame or is too small.
func (a *VP8Assembler) complete(now time.Time) {
	a.open = false
	f := VideoFrame{Codec: VP8, RTPTime: a.ts, At: now}
	if a.key {
		w, h, ok := VP8KeyFrame(a.buf)
		switch {
		case !ok:
			a.drop()
			return
		case w < minCameraSize || h < minCameraSize:
			a.count(func(st *VP8RxStats) { st.Dropped++ })
			return
		}
		if a.w == 0 {
			a.Log.Info().Int("width", w).Int("height", h).Int64("after_ms", now.Sub(a.Since).Milliseconds()).
				Msg(a.Name + ": first key frame")
		} else if w != a.w || h != a.h {
			a.count(func(st *VP8RxStats) { st.SizeChanges++ })
		}
		a.w, a.h = w, h
		a.needKey, a.lastPLI = false, time.Time{}
		a.WantKey.Store(false)
	} else if a.needKey {
		a.count(func(st *VP8RxStats) { st.Dropped++ })
		return
	}
	f.AU = bytes.Clone(a.buf)
	if !a.Deliver(f) {
		// Paused: the frames after the resume may refer to this one, which the stage never
		// got (in flight at the pause, or the SFU ignored it: it does while congestion
		// pauses the downtrack, livekit pkg/sfu/forwarder.go:625-632), so it is a gap.
		a.drop()
		return
	}
	a.count(func(st *VP8RxStats) {
		st.Frames++
		if a.key {
			st.KeyFrames++
			st.W, st.H = a.w, a.h
		}
	})
}

// ask sends a PLI while a key frame is wanted (by the assembler or WantKey),
// again after pliRetry while none came, and never while the Reorder waits for a hole,
// because a PLI makes the SFU stop retransmitting until the next key frame ([lk] §5),
// nor while the camera is paused: its resume asks.
func (a *VP8Assembler) ask(now time.Time) {
	if !a.needKey && !a.WantKey.Load() || !a.lastPLI.IsZero() && now.Sub(a.lastPLI) < pliRetry || a.Repairing() ||
		a.Paused() {
		return
	}
	a.lastPLI = now
	err := a.PLI()
	a.count(func(st *VP8RxStats) { st.PLIs++ })
	if err != nil && !a.loggedErr {
		a.loggedErr = true
		a.Log.Warn().Err(err).Msg("sending a PLI for the " + a.Name + " failed")
	}
}

func (a *VP8Assembler) count(f func(st *VP8RxStats)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f(&a.st)
}

// Take returns the counters since the previous Take; Filled and Dup are the Reorder's,
// which the owner adds.
func (a *VP8Assembler) Take() VP8RxStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := a.st
	a.st = VP8RxStats{}
	return st
}

// VP8KeyFrame reports whether data, one VP8 frame, is a key frame, and its size: the
// frame tag's inverse key bit clear, the start code 9d 01 2a, then the 14-bit width
// and height (RFC 6386 §9.1). The VP8 twin of KeyFrame and VideoSize.
func VP8KeyFrame(data []byte) (w, h int, ok bool) {
	if len(data) < 10 || data[0]&1 != 0 || data[3] != 0x9d || data[4] != 0x01 || data[5] != 0x2a {
		return 0, 0, false
	}
	return int(binary.LittleEndian.Uint16(data[6:]) & 0x3fff), int(binary.LittleEndian.Uint16(data[8:]) & 0x3fff), true
}
