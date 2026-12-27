// Package rotate is the camera track's rotate stage (m6-plan §14, M6b): it sits between
// the far side's frames and the LiveKit camera. While the phone reports its frames
// upright (orientation 0) or not at all (-1) they pass through as they are, the same call
// M6a makes; while they need a turn, one ffmpeg process decodes, turns and re-encodes
// them in their own codec: WhatsApp's H.264 as Constrained Baseline, which the camera's
// 42e01f label then describes truly, Signal's VP8 as VP8. The route changes only at a key
// frame of the far side, so neither picture breaks at a switch.
//
// Nothing here blocks the media loop (V3): WriteVideo takes a mutex, decides and either
// calls the camera (which never blocks) or hands the frame to ffmpeg (pkg/ffpipe, a
// non-blocking send to its worker); a full queue drops and asks for a key frame. If
// ffmpeg is missing, fails or wedges, the rest of the call passes through (sideways, as
// in M6a): no restart loop.
package rotate

import (
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/ffpipe"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// filters maps media.VideoFrame.Orientation (the clockwise quarter turns that show a
// frame upright) to the ffmpeg filter that applies them, by ffmpeg's own definitions
// (`ffmpeg -h filter=transpose`: clock rotates clockwise, cclock counter-clockwise; 180°
// is one pass of both flips); "" passes through. TestRealDirections proves each entry
// with a marker pixel. What WhatsApp's values mean is pkg/wa's business (orientation()
// in pkg/wa/video.go, the one knob for docs/m6.md block 1b), never this table's
// (m6-plan §14.2).
var filters = [4]string{0: "", 1: "transpose=clock", 2: "hflip,vflip", 3: "transpose=cclock"}

// keyframeRetry spaces the stage's repeated requests while it drops P frames waiting for
// a key frame (the camera's rule, D17).
const keyframeRetry = 500 * time.Millisecond

// gop is the longest run of frames between our H.264 IDRs: ~3 s at the phone's ~16 fps.
const gop = 48

// vp8Rate is the IVF time base's denominator, each frame being one step: the frame rate
// libvpx budgets its bitrate by, a phone camera's usual one.
const vp8Rate = 30

// aud is an access unit delimiter. Written after each access unit, it tells ffmpeg's
// parser that the unit is complete, so it decodes it at once (2 ms instead of one frame
// later, m6-plan §14.3).
var aud = []byte{0, 0, 0, 1, 9, 0xf0}

// h264Args is the ffmpeg command line for H.264 (m6-plan §14.4), filter being one of
// filters. Single-threaded with tiny probing, so a frame comes out ~2 ms after it went
// in; every WhatsApp IDR becomes one of ours (-force_key_frames source), so a keyframe
// request is answered the way M6a answers it, and -g 48 bounds the wait at ~3 s when the
// phone ignores one; SPS+PPS before every IDR (repeat-headers); AVI, because its muxer
// writes each frame at once as one sized chunk (raw H.264 would end a frame only when
// the next one starts). superfast at 1 Mbit/s, not M6's ultrafast at 300 kbit/s with an
// IDR a second: the phone now steps up from 320x212 to 640x424 within ~30 s, where those
// starved each IDR and pulsed blocky once a second (m7-plan Review notes, rotate stage);
// at 320x212 CRF 23 stays far below the cap.
func h264Args(filter string) []string {
	return []string{"-hide_banner", "-loglevel", "error", "-threads", "1", "-probesize", "32",
		"-analyzeduration", "0", "-f", "h264", "-i", "pipe:0",
		"-vf", filter, "-fps_mode", "passthrough", "-force_key_frames", "source",
		"-c:v", "libx264", "-threads", "1", "-profile:v", "baseline", "-preset", "superfast", "-tune", "zerolatency",
		"-g", strconv.Itoa(gop), "-bf", "0", "-crf", "23", "-maxrate", "1000k", "-bufsize", "1000k",
		"-x264-params", "repeat-headers=1", "-flush_packets", "1", "-f", "avi", "pipe:1"}
}

// vp8Args is the ffmpeg command line for VP8 (sg6-plan §3), shaped as h264Args. libvpx's
// realtime mode at its fastest; its only key frames are the input's (the far side answers a
// request with one), and the cap is the most a Signal peer sends us.
func vp8Args(filter string) []string {
	return []string{"-hide_banner", "-loglevel", "error", "-threads", "1", "-probesize", "32",
		"-analyzeduration", "0", "-f", "ivf", "-i", "pipe:0",
		"-vf", filter, "-fps_mode", "passthrough", "-force_key_frames", "source",
		"-c:v", "libvpx", "-threads", "1", "-deadline", "realtime", "-cpu-used", "12", "-lag-in-frames", "0",
		"-g", "9999", "-crf", "20", "-b:v", "2000k", "-maxrate", "2000k", "-bufsize", "2000k",
		"-flush_packets", "1", "-f", "avi", "pipe:1"}
}

// spec is the process that turns pictures of codec and size by filter.
func spec(codec media.VideoCodec, filter string, size [2]int) ffpipe.Spec {
	if codec == media.VP8 {
		return ffpipe.Spec{Args: vp8Args(filter), Header: media.IVFHeader(size[0], size[1], vp8Rate), Append: appendIVF, Slots: 1}
	}
	return ffpipe.Spec{Args: h264Args(filter), Append: appendAU, Slots: 1}
}

// appendAU is H.264's input framing (ffpipe.Spec.Append): the access unit, then an AUD.
func appendAU(dst []byte, f ffpipe.Frame) []byte { return append(append(dst, f.Data...), aud...) }

// appendIVF is VP8's.
func appendIVF(dst []byte, f ffpipe.Frame) []byte { return media.AppendIVF(dst, f.PTS, f.Data) }

// Stats are the stage's counters since the previous Take; Failed is cumulative.
type Stats struct {
	Frames  int  // rotated frames written to next
	Starts  int  // ffmpeg processes started (one per run of a rotation)
	Dropped int  // frames not written: queue full, waiting for a key frame, a replaced process's tail
	Failed  bool // ffmpeg failed; the rest of the call passes through
}

var _ media.VideoStopper = (*Stage)(nil)

// Stage is one camera track's rotate stage, a media.VideoSink in front of the camera's.
type Stage struct {
	next            media.VideoSink
	requestKeyframe func()
	log             zerolog.Logger
	pipe            *ffpipe.Pipe     // the rotations' ffmpeg; the tests run a fake
	now             func() time.Time // for keyframeRetry; the tests set it

	// mu guards what follows. It is held across next.WriteVideo, by the route decision
	// and by ffmpeg's output (the pipe's callbacks) alike, so a stale frame checked just
	// before a switch can never be written after the switch's key frame; next never
	// blocks.
	mu          sync.Mutex
	st          Stats
	closed      bool
	failed      bool             // the rest of the call passes through
	route       string           // the current filter; "" = pass-through
	codec       media.VideoCodec // the current rotation's
	spec        ffpipe.Spec      // its current process
	frames      uint64           // the frames that process took
	gen         uint64           // bumped by every switch, restart, failure and Close: older output is dropped
	size        [2]int           // the picture size the current rotation started with; zero = unknown
	asked       bool             // a key frame was requested for the pending route change
	needKey     bool             // frames are dropped until a key frame
	lastRequest time.Time
	repair      bool                // the next H.264 key frame passed through gets the input's SPS/PPS
	ps          media.ParameterSets // the H.264 input's
}

// New returns the stage in front of next (the camera's sink). requestKeyframe asks the
// far side for a key frame (the call's requester); the stage uses it only for its own
// needs: a route change, an overflow, a failure. It must not block. LiveKit's own
// keyframe requests do not pass the stage: they reach the far side the same way on both
// routes (m6-plan §14.4).
func New(next media.VideoSink, requestKeyframe func(), log zerolog.Logger) *Stage {
	if requestKeyframe == nil {
		requestKeyframe = func() {}
	}
	s := &Stage{next: next, requestKeyframe: requestKeyframe, log: log, now: time.Now}
	s.pipe = ffpipe.New(s.started, s.output, s.fail, log)
	return s
}

// WriteVideo implements media.VideoSink; it never blocks.
func (s *Stage) WriteVideo(f media.VideoFrame) {
	if s.write(f) {
		s.requestKeyframe()
	}
}

// write routes one frame and reports whether to ask for a key frame (outside the lock).
func (s *Stage) write(f media.VideoFrame) (ask bool) {
	key := f.Key()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.st.Dropped++
		return false
	}
	// full is f with the input's SPS/PPS, which every frame updates, also one that is
	// dropped; VP8 has none.
	full := f
	if f.Codec == media.H264 {
		full.AU, _ = s.ps.Repair(f.AU)
	}
	now := s.now()
	switch want := s.want(f.Orientation); {
	case want == s.route:
		s.asked = false
		if key && want != "" && s.resized(full) {
			// ffmpeg would scale the new size to the encoder's first one: restart it
			// at this key frame instead (m6-plan §14.5).
			s.restart()
		}
	case key:
		s.switchTo(want, full)
	case !s.asked:
		// Until the next key frame the picture keeps its old turn instead of breaking.
		s.asked, s.lastRequest, ask = true, now, true
	}
	if s.needKey {
		if !key {
			s.st.Dropped++
			if now.Sub(s.lastRequest) >= keyframeRetry {
				s.lastRequest, ask = now, true
			}
			return ask
		}
		s.needKey = false
	}
	if s.route == "" {
		if key && s.repair {
			// After a rotation the camera's own repair holds the encoder's sets, which
			// do not fit WhatsApp's picture.
			s.repair, f = false, full
		}
		s.next.WriteVideo(f)
		return ask
	}
	// full, not f: ffmpeg's decoder needs the sets at the key frame it starts from.
	if !s.pipe.Write(s.gen, s.spec, ffpipe.Frame{Data: full.AU, RTPTime: f.RTPTime, At: f.At, PTS: s.frames}) {
		// The decoder must restart from a key frame: a gap would smear the picture
		// until the far side's next key frame.
		s.st.Dropped++
		s.needKey, s.lastRequest, ask = true, now, true
		return ask
	}
	s.frames++
	return ask
}

// want is the route for a frame of this orientation.
func (s *Stage) want(orientation int) string {
	if s.failed || orientation < 0 || orientation >= len(filters) {
		return ""
	}
	return filters[orientation]
}

// switchTo changes the route at key frame f, which has the input's SPS/PPS: an IDR that
// answers our request may come without them, and the size ffmpeg starts with is that of
// the sets it gets (m6-plan §14.5). A rotation is logged when its process starts (the
// worker), so a restart logs too.
func (s *Stage) switchTo(route string, f media.VideoFrame) {
	s.route, s.asked, s.needKey = route, false, false
	s.size = [2]int{}
	if route != "" {
		s.codec = f.Codec
		s.resized(f) // records the size the rotation starts with
		s.restart()
		return
	}
	s.bump()
	s.repair = true // this key frame
	s.log.Info().Int("orientation", f.Orientation).Msg("video passed through again")
}

// restart replaces the current rotation's process: its next frame, a key frame of s.size,
// starts a new one.
func (s *Stage) restart() {
	s.bump()
	s.spec, s.frames = spec(s.codec, s.route, s.size), 0
}

// resized records the size of key frame f and reports whether it differs from the current
// rotation's (false while that is unknown, or f has no SPS). f has the input's SPS/PPS, so
// a bare IDR has the last ones' size.
func (s *Stage) resized(f media.VideoFrame) bool {
	w, h, ok := f.Size()
	if !ok {
		return false
	}
	old := s.size
	s.size = [2]int{w, h}
	return old != [2]int{} && old != s.size
}

// bump starts a new generation: the current process is killed (the pipe's Kill), and its
// frames still coming out are dropped.
func (s *Stage) bump() {
	s.gen++
	s.pipe.Kill()
}

// StopVideo implements media.VideoStopper: ffmpeg ends, and the next frame written is a key
// frame. A decoder that went on after the pause would show its old picture, smeared by
// frames that belong to another one, and the encoder would even call that a key frame.
func (s *Stage) StopVideo() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.route != "" {
		s.restart()
	}
	s.needKey, s.lastRequest = true, time.Time{} // the first frame asks
}

// SetVideoActive implements media.VideoSink: the camera state goes straight to next.
// At most one frame (~2 ms) is inside ffmpeg when a stanza passes it.
func (s *Stage) SetVideoActive(on bool) { s.next.SetVideoActive(on) }

// Take returns the counters since the previous Take.
func (s *Stage) Take() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.st
	s.st = Stats{Failed: st.Failed}
	return st
}

// Close stops ffmpeg and returns once the stage's goroutines are gone: milliseconds,
// since every process is killed, not asked to finish (its last frames are not wanted).
// Later frames are dropped.
func (s *Stage) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.bump()
	}
	s.mu.Unlock()
	s.pipe.Close()
}

// started counts and logs a rotation's process start, so a restart logs too.
func (s *Stage) started(gen uint64) {
	s.mu.Lock()
	current := gen == s.gen && !s.closed
	if current {
		s.st.Starts++
	}
	route, size := s.route, s.size
	s.mu.Unlock()
	if current { // the current generation's route is a rotation, that of one orientation
		s.log.Info().Int("orientation", slices.Index(filters[:], route)).Str("filter", route).
			Str("input_size", fmt.Sprintf("%dx%d", size[0], size[1])).Msg("rotating video")
	}
}

// output writes one rotated picture to next with its input's times, unless its
// generation is over. An empty one is a frame ffmpeg gave nothing for (a corrupt frame
// the decoder dropped, or one a killed process never answered): it is counted, and the
// later frames keep their own times.
func (s *Stage) output(gen uint64, in ffpipe.Frame, au []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(au) == 0 || gen != s.gen || s.closed {
		s.st.Dropped++
		return
	}
	s.next.WriteVideo(media.VideoFrame{Codec: s.codec, AU: au, RTPTime: in.RTPTime, At: in.At, Orientation: 0})
	s.st.Frames++
}

// fail ends the rotations for the rest of the call if gen is still current: logged once,
// Failed set, and from the next key frame on the frames pass through (the ones before it
// are dropped: the camera last saw the encoder's stream). The pipe has killed the process.
func (s *Stage) fail(gen uint64, err error) {
	s.mu.Lock()
	current := gen == s.gen && !s.closed
	if current {
		s.failed, s.st.Failed = true, true
		s.bump()
		s.route, s.size, s.asked = "", [2]int{}, false
		s.needKey, s.repair, s.lastRequest = true, true, s.now()
	}
	s.mu.Unlock()
	if current {
		s.log.Error().Err(err).Msg("rotating video failed: passing it through (sideways) for the rest of the call")
		s.requestKeyframe()
	}
}
