package media

import (
	"sync"
	"time"
)

// Video is passed on encoded, in frames: a leg that receives video pushes them into a
// VideoSink, the next to Sink for audio. Unlike audio there is no pull side and no clock:
// frames go on as they arrive.

// VideoCodec is a VideoFrame's codec.
type VideoCodec uint8

const (
	H264 VideoCodec = iota // WhatsApp's
	VP8                    // Signal's, and a Matrix camera's
)

func (c VideoCodec) String() string { return [...]string{"H.264", "VP8"}[c] }

// VideoFrame is one encoded picture as a leg received it, whole: an H.264 access unit in
// Annex-B with start codes, or a VP8 frame as VP8Assembler makes it from RTP. The first
// frames of a stream may precede its first key frame (meowcaller's do), so a sink decodes
// from a key frame on (Key).
type VideoFrame struct {
	Codec   VideoCodec
	AU      []byte    // owned by the receiver; never written after WriteVideo
	RTPTime uint32    // the sender's 90 kHz RTP timestamp
	At      time.Time // arrival
	// Orientation is the clockwise quarter turns (0-3) that show the frame upright, -1
	// unknown: the leg's best value (pkg/wa decides it; CVO from Signal; 0 for a Matrix
	// camera).
	Orientation int
}

// Key reports whether a decoder can start at the frame.
func (f VideoFrame) Key() bool {
	if f.Codec == VP8 {
		_, _, ok := VP8KeyFrame(f.AU)
		return ok
	}
	return KeyFrame(f.AU)
}

// Size is the picture size the frame declares: every VP8 key frame does, and an H.264
// access unit with an SPS.
func (f VideoFrame) Size() (w, h int, ok bool) {
	if f.Codec == VP8 {
		return VP8KeyFrame(f.AU)
	}
	return VideoSize(f.AU)
}

const (
	// MinVideoStep is the least a VideoClock advances per frame.
	MinVideoStep = time.Millisecond
	// maxClockSkew is how far the sender's RTP delta may stray from the arrival delta
	// before a VideoClock takes the arrival delta instead (a new SSRC, a sender restart,
	// another camera).
	maxClockSkew = 500 * time.Millisecond
)

// VideoClock is the RTP time of an outgoing track whose frames come from senders with
// clocks of their own (D16): a running 90 kHz counter from 1. The zero value is ready; it
// is not safe for concurrent use.
type VideoClock struct {
	ts      uint32 // the last frame's time; 0 before the first
	lastRTP uint32 // the last frame's sender RTP time
	lastAt  time.Time
}

// Next is f's time: the counter advanced by the sender's RTP delta, or by the arrival
// delta when the RTP delta is 0, backwards or more than maxClockSkew away from it. Never
// 0, which LiveKit's SDK reads as "not set".
func (c *VideoClock) Next(f VideoFrame) uint32 {
	if c.ts != 0 {
		d := f.RTPTime - c.lastRTP
		arrival := f.At.Sub(c.lastAt)
		if skew := ticksDuration(d) - arrival; d == 0 || d >= 1<<31 || skew > maxClockSkew || skew < -maxClockSkew {
			d = durationTicks(arrival)
		}
		c.ts += max(d, durationTicks(MinVideoStep))
	}
	c.ts = max(c.ts, 1) // the first frame, or the counter wrapped to 0
	c.lastRTP, c.lastAt = f.RTPTime, f.At
	return c.ts
}

func ticksDuration(t uint32) time.Duration { return time.Duration(t) * time.Second / VideoClockRate }

func durationTicks(d time.Duration) uint32 {
	if d <= 0 {
		return 0
	}
	return uint32((d*VideoClockRate + time.Second/2) / time.Second)
}

// CameraIdle without a frame is a camera that is off (D17), whether or not signalling says
// so. Above WhatsApp's ~4 s IDR interval: after a loss meowcaller withholds frames until
// the next IDR, and a shorter idle would show the avatar for every loss the phone does not
// repair at once.
const CameraIdle = 5 * time.Second

// VideoSink is pushed encoded video. Its methods never block.
type VideoSink interface {
	WriteVideo(f VideoFrame)
	// SetVideoActive passes on the far side's camera state from signalling: false = it
	// went off, true = it is on again. Frames decide when a picture shows.
	SetVideoActive(on bool)
}

// VideoStopper is a VideoSink that keeps something running for its camera (the rotate
// stage's ffmpeg). StopVideo ends that, once the camera has been off: the next picture
// starts at a key frame, whatever the frames until then are. It does not block, and asks for
// no key frame before a frame comes.
type VideoStopper interface{ StopVideo() }

// VideoSwitch is a VideoSink that forwards to whichever VideoSink was set last; with
// none it drops. The video analogue of Switch: a producer wired once (a leg) follows a
// consumer that comes later (the LiveKit track). Seal ends it for good. The zero value
// is ready to use; safe from any goroutine.
type VideoSwitch struct {
	mu     sync.Mutex // held across the call, so a replaced sink is never written again
	dst    VideoSink
	sealed bool // Seal: it drops from now on, and Set changes nothing
}

// Set makes dst the sink from the next call on; nil = drop. Once Set returns, the
// previous sink is not called any more. After Seal it does nothing.
func (s *VideoSwitch) Set(dst VideoSink) {
	s.mu.Lock()
	if !s.sealed {
		s.dst = dst
	}
	s.mu.Unlock()
}

// Seal tells the current sink, if any, that the far side's camera is off, then drops
// every call from now on, also a later Set's sink (a leg whose call takes no video any
// more, m8-plan D59). Once Seal returns, no frame reaches a sink; it is idempotent.
func (s *VideoSwitch) Seal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.SetVideoActive(false)
	}
	s.dst, s.sealed = nil, true
}

// WriteVideo implements VideoSink.
func (s *VideoSwitch) WriteVideo(f VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.WriteVideo(f)
	}
}

// SetVideoActive implements VideoSink.
func (s *VideoSwitch) SetVideoActive(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.SetVideoActive(on)
	}
}

// StopVideo implements VideoStopper, for a sink that is one.
func (s *VideoSwitch) StopVideo() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if dst, ok := s.dst.(VideoStopper); ok {
		dst.StopVideo()
	}
}

// VideoRxStats are a video source's counters since the previous take; the times, the
// last values, VideoCall and Upgrades are kept across takes (Kept).
type VideoRxStats struct {
	Frames, Bytes, KeyFrames int
	MaxGap                   time.Duration // longest pause between two frames, ending in this interval
	First, FirstKey, Last    time.Time     // the call's first frame, first key frame and latest frame
	// VideoOn is when the peer's video could start: the media start of a video call,
	// or the first accepted switch to video. The verdict's start check counts from it.
	VideoOn           time.Time
	VideoCall         bool // a video call from its offer; else VideoOn, if set, is the first accepted switch
	Upgrades          int  // accepted switches to video
	Orientation       int  // the last frame's VideoFrame.Orientation (the leg's best value), -1 no frame yet
	RTPOrientation    int  // the last per-packet value, -1 none seen, or none that still holds (raw, for the verdict)
	StanzaOrientation int  // the last stanza's device_orientation, -1 none seen (raw)
	States            int  // <video> state stanzas from the peer
	LastRaw           int  // the last stanza's raw state, -1 none yet
	CameraOff         bool // a camera-off stanza (raw 0 or 6) came in this interval
	KeyframeRequests  int  // RequestKeyframe calls passed on to the far side
}

// Count counts the received frame f.
func (s *VideoRxStats) Count(f VideoFrame) {
	if s.First.IsZero() {
		s.First = f.At
	} else {
		s.MaxGap = max(s.MaxGap, f.At.Sub(s.Last))
	}
	if f.Key() {
		if s.FirstKey.IsZero() {
			s.FirstKey = f.At
		}
		s.KeyFrames++
	}
	s.Last = f.At
	s.Frames++
	s.Bytes += len(f.AU)
	s.Orientation = f.Orientation
}

// Add sums b, another camera's counters of the same call, into s: First, FirstKey and VideoOn
// are the earlier, Last with its orientations the latest. A stanza's values are the
// latest too, of the cameras that got one.
func (s *VideoRxStats) Add(b VideoRxStats) {
	if b.LastRaw >= 0 && (s.LastRaw < 0 || b.Last.After(s.Last)) {
		s.LastRaw, s.StanzaOrientation = b.LastRaw, b.StanzaOrientation
	}
	if b.Last.After(s.Last) {
		s.Last, s.Orientation, s.RTPOrientation = b.Last, b.Orientation, b.RTPOrientation
	}
	s.First, s.FirstKey, s.VideoOn = earlier(s.First, b.First), earlier(s.FirstKey, b.FirstKey), earlier(s.VideoOn, b.VideoOn)
	s.Frames += b.Frames
	s.Bytes += b.Bytes
	s.KeyFrames += b.KeyFrames
	s.MaxGap = max(s.MaxGap, b.MaxGap)
	s.VideoCall = s.VideoCall || b.VideoCall
	s.Upgrades += b.Upgrades
	s.States += b.States
	s.CameraOff = s.CameraOff || b.CameraOff
	s.KeyframeRequests += b.KeyframeRequests
}

// earlier is the earlier of two times, of which a zero one has not come yet.
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// VideoTxStats are a video target's counters for what it sends to its far side, since
// the previous take (m7-plan §5). Every frame written to it is taken, failed, dropped
// for one reason, or still queued.
type VideoTxStats struct {
	Frames int // written to the target
	Taken  int // handed to the far side's sender and taken: what it packetizes
	Errors int // handed and refused (the call's media had ended)
	// Dropped by the target itself, so that a handed frame is a packetized one (D30).
	DroppedBeforeAnswer int // before the answer
	DroppedOff          int // while the source says our camera is off
	DroppedGated        int // while our camera-on announcement or our switch to video is on its way
	DroppedVoice        int // in a voice call
	DroppedWaitIDR      int // while the far side waits for an IDR
	DroppedQueue        int // the queue was full
	DroppedSender       int // handed, and dropped by the far side's sender: a congested connection, a pause, our camera just off
	IDRs                int // of Taken
	KeyframeRequests    int // the far side's, passed on to the source
	OwnRequests         int // the target's own, to the source: after a turn-on, while it waits for an IDR
	// MaxKeyframeWait is the longest time from the first request of a wait to the IDR
	// that ended it.
	MaxKeyframeWait     time.Duration
	CameraOn, CameraOff int // our camera announced on, off
	// Our switches to video in a voice call (state 11, m7-plan D31) and the far side's
	// answers to them: accepted (4 or 1), declined (5 or 8).
	CameraUpgradeSent, CameraUpgradeAccepted, CameraUpgradeDeclined int
}

// Add sums b into s; MaxKeyframeWait is the longer of the two.
func (s *VideoTxStats) Add(b VideoTxStats) {
	s.Frames += b.Frames
	s.Taken += b.Taken
	s.Errors += b.Errors
	s.DroppedBeforeAnswer += b.DroppedBeforeAnswer
	s.DroppedOff += b.DroppedOff
	s.DroppedGated += b.DroppedGated
	s.DroppedVoice += b.DroppedVoice
	s.DroppedWaitIDR += b.DroppedWaitIDR
	s.DroppedQueue += b.DroppedQueue
	s.DroppedSender += b.DroppedSender
	s.IDRs += b.IDRs
	s.KeyframeRequests += b.KeyframeRequests
	s.OwnRequests += b.OwnRequests
	s.MaxKeyframeWait = max(s.MaxKeyframeWait, b.MaxKeyframeWait)
	s.CameraOn += b.CameraOn
	s.CameraOff += b.CameraOff
	s.CameraUpgradeSent += b.CameraUpgradeSent
	s.CameraUpgradeAccepted += b.CameraUpgradeAccepted
	s.CameraUpgradeDeclined += b.CameraUpgradeDeclined
}

// Kept is what a source's next take starts from: the fields kept across takes, with
// every counter zero.
func (s VideoRxStats) Kept() VideoRxStats {
	return VideoRxStats{First: s.First, FirstKey: s.FirstKey, Last: s.Last, VideoOn: s.VideoOn, VideoCall: s.VideoCall,
		Upgrades: s.Upgrades, Orientation: s.Orientation, RTPOrientation: s.RTPOrientation,
		StanzaOrientation: s.StanzaOrientation, LastRaw: s.LastRaw}
}
