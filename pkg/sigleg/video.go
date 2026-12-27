package sigleg

import (
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// Both legs' video (sg6-plan §3), VP8 as it is in either direction: the peer's frames and
// camera state go to SendVideoTo's sink, and what comes into VideoIn's sink is our camera.

var (
	_ bridge.VideoSource = (*Leg)(nil)
	_ bridge.VideoTarget = (*Leg)(nil)
	_ bridge.FarVideo    = (*Leg)(nil)
	_ bridge.VideoSource = (*Outbound)(nil)
	_ bridge.VideoTarget = (*Outbound)(nil)
	_ bridge.FarVideo    = (*Outbound)(nil)
)

// init takes the call and sets its video handler, once: SetVideo waits for a running
// handler call, so it must not run under a lock that one may want. What changes later is
// the switch's sink.
func (m *callMedia) init(c OutCall, log zerolog.Logger) {
	m.c = c
	m.audio.log = log
	m.rx = media.VideoRxStats{Orientation: -1, RTPOrientation: -1, StanzaOrientation: -1, LastRaw: -1}
	c.SetVideo(sig.VideoHandler{Frame: m.peerFrame, KeyRequest: m.peerKeyRequest,
		Camera: m.video.SetVideoActive, Bitrate: m.peerLimit})
}

// SendVideoTo makes sink the destination of the peer's video from the next frame on;
// nil = drop.
func (m *callMedia) SendVideoTo(sink media.VideoSink) { m.video.Set(sink) }

// RefuseVideo takes no video from the peer: its frames are dropped and no key frame is
// asked for. The peer is told nothing: a camera is on or off in any Signal call.
func (m *callMedia) RefuseVideo() { m.c.SetVideo(sig.VideoHandler{}) }

// RequestKeyframe asks the peer for a key frame with its next packet; before the accept
// there is nothing to ask. Never blocks.
func (m *callMedia) RequestKeyframe() {
	if !closed(m.c.Accepted()) {
		return
	}
	m.c.RequestKeyframe()
	m.mu.Lock()
	m.rx.KeyframeRequests++
	m.mu.Unlock()
}

// VideoStats returns the video counters since the previous call, received and sent. Of
// rx the frames' and the requests' are set, of tx MaxKeyframeWait stays 0.
func (m *callMedia) VideoStats() (rx media.VideoRxStats, tx media.VideoTxStats) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rx, tx = m.rx, m.tx
	m.rx, m.tx = rx.Kept(), media.VideoTxStats{}
	return rx, tx
}

// SendLimit is the most we should send, in bit/s (sig.VideoHandler.Bitrate: the stated
// limits only). Nothing here keeps to it: the Matrix side chooses its camera's layer by it
// (cameraSink.SendLimit).
func (m *callMedia) SendLimit() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.limit
}

func (m *callMedia) peerFrame(f media.VideoFrame) {
	m.mu.Lock()
	m.rx.Count(f)
	m.mu.Unlock()
	m.video.WriteVideo(f)
}

func (m *callMedia) peerKeyRequest() {
	m.mu.Lock()
	m.tx.KeyframeRequests++
	request := m.keyframe
	m.mu.Unlock()
	if request != nil {
		request()
	}
}

func (m *callMedia) peerLimit(bps int) {
	m.mu.Lock()
	m.limit = bps
	m.mu.Unlock()
}

// VideoIn is our camera: the sink's frames go to the peer once the call is accepted.
func (m *callMedia) VideoIn(requestKeyframe func()) media.VideoSink {
	m.mu.Lock()
	m.keyframe = requestKeyframe
	m.mu.Unlock()
	return &cameraSink{m: m, request: requestKeyframe, waiting: true}
}

// cameraSink sends our camera (sg6-plan §3's table). The source calls it one call at a
// time. The camera is announced on with its first key frame, so the peer never shows an
// empty tile, and off when the source says so.
type cameraSink struct {
	m       *callMedia
	request func()
	clock   media.VideoClock // one for all of the source's cameras, whose times are unrelated
	on      bool             // the peer was told that our camera is on
	waiting bool             // for a key frame
	asked   bool             // for the one it waits for
}

// WriteVideo implements media.VideoSink. A frame after the call's end is not counted: the
// Matrix camera runs on until that leg is hung up too.
func (s *cameraSink) WriteVideo(f media.VideoFrame) {
	if s.ended() {
		return
	}
	key, ask := f.Key(), false
	n := media.VideoTxStats{Frames: 1}
	switch {
	case !closed(s.m.c.Accepted()):
		s.wait()
		n.DroppedBeforeAnswer++
	case s.waiting && !key:
		n.DroppedWaitIDR++
		if ask = !s.asked; ask {
			s.asked = true
			n.OwnRequests++
		}
	default:
		if err := s.send(f, &n); err != nil {
			if s.ended() {
				return
			}
			n.Errors++
			break
		}
		n.Taken++
		if key {
			n.IDRs++
		}
	}
	s.m.mu.Lock()
	s.m.tx.Add(n)
	s.m.mu.Unlock()
	if ask {
		s.request()
	}
}

// send turns our camera on if it is off, then sends f. A frame that failed in part is a
// loss, which the peer repairs.
func (s *cameraSink) send(f media.VideoFrame, n *media.VideoTxStats) error {
	if !s.on {
		if err := s.m.c.SetCamera(true); err != nil {
			return err
		}
		s.on = true
		n.CameraOn++
	}
	s.waiting = false
	f.RTPTime = s.clock.Next(f)
	return s.m.c.SendVideo(f)
}

// SetVideoActive implements media.VideoSink. On changes nothing: the next key frame turns
// the camera on.
func (s *cameraSink) SetVideoActive(on bool) {
	if on {
		return
	}
	s.wait()
	if !s.on {
		return
	}
	s.on = false
	if s.m.c.SetCamera(false) == nil {
		s.m.mu.Lock()
		s.m.tx.CameraOff++
		s.m.mu.Unlock()
	}
}

// SendLimit is the leg's: the source picks its camera's layer by it (pkg/bridge's
// limitedSink).
func (s *cameraSink) SendLimit() int { return s.m.SendLimit() }

func (s *cameraSink) wait() { s.waiting, s.asked = true, false }

func (s *cameraSink) ended() bool { return s.m.c.End().Kind != 0 }
