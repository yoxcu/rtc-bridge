// Package transcode is the Matrix camera's VP8 → H.264 for WhatsApp (m7-plan D22,
// D25-D28): one ffmpeg per call (pkg/ffpipe) decodes the forwarded camera's VP8 from an
// IVF pipe and encodes Constrained Baseline at 640 on the long side, the shape the phone
// was shown; each access unit keeps its input frame's times.
//
// WhatsApp's keyframe requests are answered by our own encoder (D25): RequestIDR marks
// the next frame in its pts (the parity bit), and -force_key_frames makes exactly that
// frame an IDR. Our VP8 decoder's own need for a key frame (the start, an overflow) goes
// to the SFU through needKey, once per wait: pkg/lk keeps the request, and repeats its
// PLI, until a key frame comes (D25). A same-aspect size change is absorbed by the
// scale, an aspect change starts a new process at that VP8 key frame (D28). If ffmpeg
// is missing, fails or wedges, the stage logs one Error, calls failed and drops the
// rest of the call's frames: there is nothing to fall back to, and no restart loop.
//
// Nothing here blocks the caller (V3): Write takes a mutex and hands the frame to ffmpeg
// with a non-blocking send; RequestIDR is one atomic store.
package transcode

import (
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/ffpipe"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The fallbacks for the test server blocks' answers (m7-plan §7), one constant each.
const (
	// sourceKeys is D25's fallback (draft A's contract): IDRs at the VP8 key frames
	// (-force_key_frames source, -g 20, frame-count pts), and WhatsApp's request becomes
	// a PLI to the SFU (needKey). For blocks 0 and 1.0: the parity scheme misbehaving in
	// an image.
	sourceKeys = false
	// decimate is D27's fallback: the frame rate ffmpeg keeps of Element's 20-30 (a
	// select on the pts' drop bit, D27); 0 passes the rate through. For block 1a: 15 if
	// the phone shows 20-30 fps badly.
	decimate = 0
	// letterbox is D28's fallback: the first box stays for the call and any other aspect
	// is fitted into it with bars, instead of a new process with a new SPS size. For
	// block 1a's sizes.
	letterbox = false
	// maxRate caps our bitrate (D26, D41): block 1b's knob, 300k if audio suffers.
	maxRate = "400k"
)

const (
	// rate is R (D26), the nominal frame rate x264 budgets maxRate by: Element's highest,
	// so the cap holds up to 30 fps.
	rate = 30
	// long is the output's long side (D26).
	long = 640
	// aspectTolerance is how far a key frame's aspect may differ from the running box's
	// before it starts a new process: browsers round their layer sizes (D28).
	aspectTolerance = 0.02
	// minIDRGap is the shortest time between two IDRs the stage asks for (D25): a request
	// inside it is deferred to its end, not dropped.
	minIDRGap = 300 * time.Millisecond
)

// knobs are the fallbacks a Stage runs with: defaults, the constants above (the tests set
// others).
type knobs struct {
	sourceKeys bool
	decimate   int // frames per second; 0 = none
	letterbox  bool
}

var defaults = knobs{sourceKeys: sourceKeys, decimate: decimate, letterbox: letterbox}

// The pts of frame n of a process is slots·n plus two optional bits: with the parity
// scheme the flag bit (1) makes the frame an IDR, with decimate the drop bit (the next
// one up) makes the select drop it. The AVI muxer pads every pts the stage skips with an
// empty chunk, so each frame owns slots chunks (ffpipe.Spec.Slots).
func (k knobs) slots() uint64 {
	n := uint64(1)
	if !k.sourceKeys {
		n *= 2
	}
	if k.decimate > 0 {
		n *= 2
	}
	return n
}

func (k knobs) flagBit() uint64 {
	if k.sourceKeys {
		return 0
	}
	return 1
}

func (k knobs) dropBit() uint64 {
	if k.decimate == 0 {
		return 0
	}
	return k.slots() / 2
}

// timeBase is the IVF time base's denominator: slots per frame at R. ffmpeg's AVI muxer
// replaces a finer one than 1/1000 (D25), which would break the chunk count.
func (k knobs) timeBase() int { return int(k.slots()) * rate }

// fps is the rate x264 encodes at: R, or the decimated one.
func (k knobs) fps() int {
	if k.decimate > 0 {
		return k.decimate
	}
	return rate
}

func (k knobs) pts(n uint64, drop, flag bool) uint64 {
	pts := k.slots() * n
	if drop {
		pts += k.dropBit()
	}
	if flag {
		pts += k.flagBit()
	}
	return pts
}

func (k knobs) flagged(pts uint64) bool { return pts&k.flagBit() != 0 }
func (k knobs) dropped(pts uint64) bool { return pts&k.dropBit() != 0 }

// ffmpegArgs is the one ffmpeg command line (D26), for a w×h box. Single-threaded on
// both sides (the VP8 decoder's frame threads alone add ~750 ms); Constrained Baseline
// 3.1 with SPS+PPS on every IDR and the SEI removed, the shape the phone showed; every
// IDR the phone needs is asked for, so x264's scene cut is off (a content change, such
// as a camera switch, would make one nobody asked for, outside minIDRGap) and the GOP
// is only a safety net (~4 s, WhatsApp's own); fps= makes x264 budget maxRate per frame
// at R whatever the time base. AVI, as
// pkg/rotate: one sized chunk per frame, written at once. scripts/check-parity.sh runs
// the same line (its test pins the two together).
func ffmpegArgs(w, h int, k knobs) []string {
	box := strconv.Itoa(w) + ":" + strconv.Itoa(h)
	vf := "scale=" + box
	if k.letterbox {
		vf += ":force_original_aspect_ratio=decrease,pad=" + box + ":-1:-1"
	}
	tb := strconv.Itoa(k.timeBase())
	if k.decimate > 0 {
		vf = "select='not(mod(floor(round(t*" + tb + ")/" + strconv.Itoa(int(k.dropBit())) + "),2))'," + vf
	}
	keys, gop := "expr:eq(mod(round(t*"+tb+"),2),1)", 4*k.fps()
	if k.sourceKeys {
		keys, gop = "source", 20
	}
	return []string{"-hide_banner", "-loglevel", "error", "-threads", "1", "-probesize", "32",
		"-analyzeduration", "0", "-f", "ivf", "-i", "pipe:0",
		"-vf", vf, "-fps_mode", "passthrough", "-force_key_frames", keys,
		"-c:v", "libx264", "-threads", "1", "-profile:v", "baseline", "-level:v", "3.1", "-preset", "veryfast",
		"-tune", "zerolatency", "-g", strconv.Itoa(gop), "-bf", "0", "-crf", "23", "-maxrate", maxRate,
		"-bufsize", maxRate, "-forced-idr", "1", "-x264-params", "repeat-headers=1:fps=" + strconv.Itoa(k.fps()) + ":scenecut=0",
		"-bsf:v", "filter_units=remove_types=6", "-flush_packets", "1", "-f", "avi", "pipe:1"}
}

// spec is the ffpipe.Spec of a process for box that starts at a w×h key frame: the line,
// an IVF file header (that size; frame count 0, as a stream has no end yet: the header
// of scripts/ivfpar's clips, which block 0 runs), and each frame with its pts.
func (k knobs) spec(box [2]int, w, h int) ffpipe.Spec {
	return ffpipe.Spec{Args: ffmpegArgs(box[0], box[1], k), Header: media.IVFHeader(w, h, k.timeBase()),
		Slots: int(k.slots()), Append: appendIVF}
}

// appendIVF frames one VP8 frame for ffmpeg's IVF demuxer.
func appendIVF(dst []byte, f ffpipe.Frame) []byte { return media.AppendIVF(dst, f.PTS, f.Data) }

// fit is the output box for a w×h picture: long on its long side, the other side in
// proportion, rounded to even (D26).
func fit(w, h int) [2]int {
	if w >= h {
		return [2]int{long, 2 * ((long*h + w) / (2 * w))}
	}
	return [2]int{2 * ((long*w + h) / (2 * h)), long}
}

// sameAspect reports whether a w×h picture fits box without a new process (D28).
func sameAspect(box [2]int, w, h int) bool {
	return math.Abs(float64(w*box[1])/float64(h*box[0])-1) <= aspectTolerance
}

// Stats are the stage's counters since the previous Take; Failed is cumulative.
type Stats struct {
	Frames int // access units written to out
	Starts int // ffmpeg processes started (the first key frame, each aspect change)
	// Dropped are the frames not transcoded: waiting for a key frame, the queue full, a
	// key frame without a size, ffmpeg dropped it, a replaced process's tail.
	Dropped int
	// IDRs are the IDRs made on request; IDRDeferred the requests that waited for
	// minIDRGap; IDRLate the requested IDRs that did not come out on their frame (D25's
	// check at runtime, on whatever ffmpeg the image has).
	IDRs, IDRDeferred, IDRLate int
	Failed                     bool // ffmpeg failed; nothing more for the rest of the call
}

// Add sums b into s; Failed stays set once it was.
func (s *Stats) Add(b Stats) {
	s.Frames += b.Frames
	s.Starts += b.Starts
	s.Dropped += b.Dropped
	s.IDRs += b.IDRs
	s.IDRDeferred += b.IDRDeferred
	s.IDRLate += b.IDRLate
	s.Failed = s.Failed || b.Failed
}

// Stage is the forwarded camera's transcoder.
type Stage struct {
	out     func(media.VideoFrame)
	needKey func()
	failed  func()
	log     zerolog.Logger
	k       knobs
	pipe    *ffpipe.Pipe     // the tests run a fake
	now     func() time.Time // for minIDRGap and the decimation; the tests set it
	want    atomic.Bool      // an IDR was requested (RequestIDR)

	// mu guards what follows. It is held across out, by Write and by ffmpeg's output (the
	// pipe's callbacks) alike, so an old process's frame can never be written after the
	// first of its successor; out never blocks.
	mu       sync.Mutex
	st       Stats
	closed   bool
	dead     bool        // ffmpeg failed: everything is dropped
	gen      uint64      // bumped by every new process, the failure and Close: older output is dropped
	spec     ffpipe.Spec // the current process's
	box      [2]int      // its output size; zero = none yet
	n        uint64      // the frames it took
	waitKey  bool        // frames are dropped until a VP8 key frame
	asked    bool        // needKey went out for this wait
	lastIDR  time.Time   // the last IDR the stage made: a process's first frame or a flagged one
	deferred bool        // the pending request is counted in IDRDeferred
	due      time.Time   // decimation: the arrival from which the next frame is kept
}

// New returns a stage that writes the camera's access units to out. needKey asks the SFU
// for a VP8 key frame of the forwarded camera, once per wait (at the first frame the
// stage is given, at an overflow); failed tells the stage's owner that no picture will
// come for the rest of the call (the stage itself tells WhatsApp nothing, D29). out,
// needKey and failed must not block.
func New(out func(media.VideoFrame), needKey, failed func(), log zerolog.Logger) *Stage {
	s := &Stage{out: out, needKey: needKey, failed: failed, log: log, k: defaults, now: time.Now, waitKey: true}
	s.pipe = ffpipe.New(s.started, s.output, s.fail, log)
	return s
}

// RequestIDR asks for an IDR on the next frame (WhatsApp's request, D25), or on the first
// one minIDRGap after the stage's last IDR; several requests before it are one IDR. It
// never blocks. With D25's fallback it asks the SFU for a key frame instead.
func (s *Stage) RequestIDR() {
	if s.k.sourceKeys {
		s.needKey()
		return
	}
	s.want.Store(true)
}

// Write takes one VP8 frame of the forwarded camera; it never blocks.
func (s *Stage) Write(f media.VideoFrame) {
	if s.write(f) {
		s.needKey()
	}
}

// write hands one frame to ffmpeg and reports whether to ask for a key frame (outside
// the lock).
func (s *Stage) write(f media.VideoFrame) (ask bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	w, h, key := media.VP8KeyFrame(f.AU)
	switch {
	case s.closed || s.dead:
		s.st.Dropped++
		return false
	case key && (w == 0 || h == 0): // no box to fit (pkg/lk drops such a key frame)
		s.st.Dropped++
		return false
	case key:
		if s.box == ([2]int{}) || !s.k.letterbox && !sameAspect(s.box, w, h) {
			// A new process starts at this key frame, so its decoder needs no PLI.
			s.bump()
			s.box = fit(w, h)
			s.spec, s.n = s.k.spec(s.box, w, h), 0
		}
		s.waitKey = false
	case s.waitKey:
		s.st.Dropped++
		ask, s.asked = !s.asked, true
		return ask
	}
	// A process's first frame is an IDR anyway, and a flag on it would make every later
	// frame one (D25); a dropped frame is never flagged.
	first := s.n == 0
	drop := s.k.decimate > 0 && !first && !key && now.Before(s.due)
	flag := false
	if s.want.Load() && !first && !drop {
		if flag = now.Sub(s.lastIDR) >= minIDRGap; !flag && !s.deferred {
			s.deferred = true
			s.st.IDRDeferred++
		}
	}
	in := ffpipe.Frame{Data: f.AU, RTPTime: f.RTPTime, At: f.At, PTS: s.k.pts(s.n, drop, flag)}
	if !s.pipe.Write(s.gen, s.spec, in) {
		// The decoder must restart from a key frame: a gap would smear the picture.
		s.st.Dropped++
		s.waitKey, s.asked = true, true
		return true
	}
	s.n++
	if s.k.decimate > 0 && !drop { // kept frames on a 1/decimate s grid, from a pause's end
		step := time.Second / time.Duration(s.k.decimate)
		if s.due = s.due.Add(step); !s.due.After(now) {
			s.due = now.Add(step)
		}
	}
	if first || flag {
		s.want.Store(false)
		s.lastIDR, s.deferred = now, false
	}
	return false
}

// bump starts a new generation: the current process is killed (the pipe's Kill), and its
// frames still coming out are dropped.
func (s *Stage) bump() {
	s.gen++
	s.pipe.Kill()
}

// Take returns the counters since the previous Take.
func (s *Stage) Take() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.st
	s.st = Stats{Failed: st.Failed}
	return st
}

// Close stops ffmpeg and returns once the stage's goroutines are gone: milliseconds,
// since the process is killed, not asked to finish. Later frames are dropped.
func (s *Stage) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.bump()
	}
	s.mu.Unlock()
	s.pipe.Close()
}

// started counts a process start.
func (s *Stage) started(gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if gen == s.gen && !s.closed {
		s.st.Starts++
	}
}

// output writes one access unit to out with its input's times, unless its generation is
// over. A missing one is a frame ffmpeg gave nothing for: one the decimation drops (no
// loss), or one the decoder dropped or a killed process never answered (counted).
func (s *Stage) output(gen uint64, in ffpipe.Frame, au []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case au == nil && s.k.dropped(in.PTS):
	case au == nil || gen != s.gen || s.closed:
		s.st.Dropped++
	default:
		if s.k.flagged(in.PTS) {
			if media.KeyFrame(au) {
				s.st.IDRs++
			} else {
				s.st.IDRLate++
			}
		}
		s.out(media.VideoFrame{AU: au, RTPTime: in.RTPTime, At: in.At})
		s.st.Frames++
	}
}

// fail ends the stage for the rest of the call if gen is still current: logged once,
// Failed set, failed called; the pipe has killed the process.
func (s *Stage) fail(gen uint64, err error) {
	s.mu.Lock()
	current := gen == s.gen && !s.closed && !s.dead
	if current {
		s.dead, s.st.Failed = true, true
		s.bump()
	}
	s.mu.Unlock()
	if current {
		s.log.Error().Err(err).Msg("sending your camera to WhatsApp failed: no picture for the rest of the call")
		s.failed()
	}
}
