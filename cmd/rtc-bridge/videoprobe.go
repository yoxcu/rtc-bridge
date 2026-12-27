package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

// wa-test -video, the video probe (docs/video-probe.md): meowcaller's video paths are
// marked NOT VALIDATED. The probe records the peer's H.264 as the leg hands it over
// (SendVideoTo) and writes a looped Annex-B clip into the leg's VideoIn as our camera
// (m7-plan S2), so one call shows whether either direction works. The leg owns the
// peer's video signalling and our camera toward WhatsApp (D18, D30): its stanzas, which
// frames meowcaller gets and their durations; the probe reads its counters (VideoStats)
// and judges them with the video checks run uses. Our camera comes on with the call's
// video: at once for a video call, at the peer's first camera-on for a voice call it
// switches (exactly M6's runs A-C), and stays on. For M6's S0 (m6-plan §10 block 1) the
// probe also follows the frames' RTP clock and orientation and can ask the phone for key
// frames (-request-keyframe). For M7 it can turn our camera off and on (-camera-toggle)
// and turn it on in a voice call, which asks the phone to switch to video (-start-video;
// videocontrol.go).

// testVideo is the built-in clip (scripts/make-test-video.sh): 2 s of a moving test
// pattern at testVideoFPS, an IDR every second.
//
//go:embed testvideo.h264
var testVideo []byte

const testVideoFPS = 15

// videoProbe is the video side of one wa-test call. It is the leg's VideoSink.
type videoProbe struct {
	log    zerolog.Logger
	file   meowcaller.VideoSink // the recording of the peer's video
	path   string               // of file
	clip   [][]byte             // access units written in a loop, the first an IDR; nil = none
	fps    int                  // clip's frame rate
	period time.Duration        // one frame of clip
	sink   media.VideoSink      // the leg's VideoIn (attach)

	requestEvery time.Duration // -request-keyframe: ask the phone for a key frame this often; 0 = never
	startVideo   time.Duration // -start-video (videocontrol.go); 0 = never
	toggle       time.Duration // -camera-toggle; 0 = never

	on        atomic.Bool // our camera is on: the call's video came on, or -start-video
	keyframe  atomic.Bool // the leg asked for an IDR since the last frame written
	paused    atomic.Bool // -camera-toggle: our camera is off, write nothing
	switching atomic.Bool // -start-video turned our camera on; the leg has not asked for an IDR since

	mu   sync.Mutex
	rx   videoRx            // the leg's VideoStats, accumulated
	tx   media.VideoTxStats // likewise
	rec  recorded           // what WriteVideo saw
	ours ourKeyframes
	cam  ourCamera // what -start-video and -camera-toggle did
}

var _ media.VideoSink = (*videoProbe)(nil)

// ourKeyframes are the probe's own keyframe requests (-request-keyframe) and how the
// phone answered them (S0 block 1d): the time to the next IDR, and whether that IDR
// carried its SPS and PPS. The leg counts the requests it passed on (videoRx.reqs).
type ourKeyframes struct {
	answered, withParams int
	pending              time.Time // the oldest request not answered yet
	worst, total         time.Duration
}

// recorded is what the file holds, and the frames' RTP clock (m6-plan D16 counts on
// it): the RTP time between frames that were at most maxVideoGap apart by it, and the
// frames whose RTP time did not move forward like that (0, backwards or a jump: a new
// SSRC, a sender restart).
type recorded struct {
	frames, bytes int
	orientation   int // the last frame's
	lastRTP       uint32
	rtpTicks      int64
	rtpJumps      int
}

// newVideoProbe records the peer's video to recordPath and writes play as our camera:
// an Annex-B file at fps, "" for the built-in clip, "none" for no video.
func newVideoProbe(recordPath, play string, fps int, readFile func(string) ([]byte, error), log zerolog.Logger) (*videoProbe, error) {
	if fps <= 0 {
		return nil, errors.New("frame rate must be positive")
	}
	p := &videoProbe{log: log, path: recordPath}
	switch play {
	case "none":
	case "":
		p.clip, fps = media.SplitAccessUnits(testVideo), testVideoFPS
	default:
		data, err := readFile(play)
		if err != nil {
			return nil, err
		}
		if p.clip = media.SplitAccessUnits(data); len(p.clip) == 0 {
			return nil, fmt.Errorf("%s: no H.264 access units (want raw Annex-B, e.g. ffmpeg -f h264)", play)
		}
		if !media.KeyFrame(p.clip[0]) {
			return nil, fmt.Errorf("%s: does not start with an IDR frame", play)
		}
	}
	p.fps, p.period = fps, time.Second/time.Duration(fps)
	rec, err := meowcaller.AnnexBRecorder(recordPath)
	if err != nil {
		return nil, err
	}
	p.file = rec
	return p, nil
}

// probeLeg is the part of a *wa.Leg the probe is wired to.
type probeLeg interface {
	SendVideoTo(sink media.VideoSink)
	VideoIn(requestKeyframe func()) media.VideoSink
}

// attach wires the probe to leg: the peer's video into the recording, our clip into its
// VideoIn; video: the call is video from its offer (or our dial), so our camera is on
// from the start. For an incoming call do it before Answer, so the first frames are not
// lost; for an outgoing one right after Dial.
func (p *videoProbe) attach(leg probeLeg, video bool) {
	p.on.Store(video)
	p.sink = leg.VideoIn(p.wanted)
	leg.SendVideoTo(p)
}

// wanted is the leg's request for an IDR (VideoIn's requestKeyframe; it must not
// block): the next frame starts the clip again at its IDR. After -start-video the first
// one is meowcaller opening our video (videocontrol.go).
func (p *videoProbe) wanted() {
	p.keyframe.Store(true)
	p.gateOpened(time.Now())
}

// WriteVideo is the leg's sink, on meowcaller's receive goroutine, for each of the
// peer's access units: it follows the RTP clock, logs an orientation change with the
// recording's frame index (S0 block 1b; the leg's line has the raw values), notes the
// answer to our keyframe request and records. Nothing here blocks on the network.
func (p *videoProbe) WriteVideo(f media.VideoFrame) {
	key := media.KeyFrame(f.AU)
	p.mu.Lock()
	r := &p.rec
	frame := r.frames // this frame's index
	if frame > 0 {
		d := f.RTPTime - r.lastRTP // modulo 2^32, as RTP time is
		if d > 0 && time.Duration(d)*time.Second/media.VideoClockRate <= maxVideoGap {
			r.rtpTicks += int64(d)
		} else {
			r.rtpJumps++
		}
	}
	turn := frame > 0 && f.Orientation != r.orientation
	r.lastRTP, r.orientation = f.RTPTime, f.Orientation
	r.frames++
	r.bytes += len(f.AU)
	var waited time.Duration
	answer, params := false, false
	if o := &p.ours; key && !o.pending.IsZero() {
		answer, waited = true, f.At.Sub(o.pending)
		params = media.HasParameterSets(f.AU)
		o.pending = time.Time{}
		o.answered++
		o.total += waited
		o.worst = max(o.worst, waited)
		if params {
			o.withParams++
		}
	}
	p.mu.Unlock()

	if turn {
		p.log.Info().Int("orientation", f.Orientation).Int("frame", frame).Msg("video recording: orientation changed")
	}
	if answer {
		p.log.Info().Dur("after", waited).Bool("sps_pps", params).Int("frame", frame).
			Msg("key frame after our keyframe request")
	}
	if err := p.file.WriteVideo(f.AU); err != nil {
		p.log.Warn().Err(err).Msg("recording the peer's video")
	}
}

// SetVideoActive implements media.VideoSink: the peer's camera state, which the leg logs
// and counts, and passes on before the IDR that follows a camera-on. The first camera-on
// (a voice call's switch to video, its 11 or 4 included) turns our camera on; a
// camera-off leaves it on, as M6's probe did. The recording takes whatever frames come.
func (p *videoProbe) SetVideoActive(on bool) {
	if on {
		p.on.Store(true)
	}
}

// add folds in the leg's video stats of one interval.
func (p *videoProbe) add(rx media.VideoRxStats, tx media.VideoTxStats) {
	p.mu.Lock()
	p.rx.add(rx)
	p.tx.Add(tx)
	p.mu.Unlock()
}

// keyframeRequester is the part of a *wa.Leg -request-keyframe uses.
type keyframeRequester interface{ RequestKeyframe() }

// requestKeyframes asks the phone for a key frame every requestEvery until ctx ends.
func (p *videoProbe) requestKeyframes(ctx context.Context, leg keyframeRequester) {
	if p.requestEvery <= 0 {
		return
	}
	tick := time.NewTicker(p.requestEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			p.requestKeyframe(leg, now)
		}
	}
}

// requestKeyframe asks once, at now; the next IDR answers it (WriteVideo).
func (p *videoProbe) requestKeyframe(leg keyframeRequester, now time.Time) {
	leg.RequestKeyframe()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ours.pending.IsZero() {
		p.ours.pending = now
	}
}

// send writes the clip into the leg's VideoIn at its frame rate until ctx ends.
func (p *videoProbe) send(ctx context.Context) {
	if p.clip == nil {
		return
	}
	tick := time.NewTicker(p.period)
	defer tick.Stop()
	next := 0
	for n := 0; ; n++ {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			next = p.step(next, n)
		}
	}
}

// step writes the clip's access unit next as tick n's frame (RTP time n·90000/fps: the
// clock runs on while nothing is written), while our camera is on and -camera-toggle has
// not paused it, and returns the one to write at the next tick: the clip's first frame
// (an IDR) after a pause, and on the leg's request. While the leg's 11 waits for the
// phone's answer the leg drops the frames itself (gated).
func (p *videoProbe) step(next, n int) int {
	if !p.on.Load() || p.paused.Load() {
		return 0
	}
	if p.keyframe.Swap(false) {
		next = 0
	}
	p.sink.WriteVideo(media.VideoFrame{AU: p.clip[next], RTPTime: uint32(uint64(n) * media.VideoClockRate / uint64(p.fps))})
	return (next + 1) % len(p.clip)
}

// logVideoCounts logs the leg's video counts of one interval, next to wa-test's media
// line.
func logVideoCounts(log zerolog.Logger, rx media.VideoRxStats, tx media.VideoTxStats) {
	log.Info().Int("rx_frames", rx.Frames).Int("rx_kbit", rx.Bytes*8/1000).Int("tx_frames", tx.Frames).
		Int("tx_taken", tx.Taken).Msg("video")
}

// close finishes the recording; the call is over.
func (p *videoProbe) close() error { return p.file.Close() }

// verdict judges the video of a call answered (or accepted by the callee) at answered
// and over at end: the video checks run uses, then the probe's own lines.
func (p *videoProbe) verdict(answered, end time.Time) probe.Verdict {
	p.mu.Lock()
	defer p.mu.Unlock()
	rx, rec, tx := p.rx, p.rec, p.tx
	v := rx.checks(answered, end)
	if rx.frames > 1 {
		v = append(v, probe.Check{Info: true, Name: "inbound RTP clock",
			What: fmt.Sprintf("%.1f s of RTP time over %.1f s of arrivals, %d jumps (0, backwards or > %.0f s)",
				float64(rec.rtpTicks)/media.VideoClockRate, rx.kept.Last.Sub(rx.kept.First).Seconds(), rec.rtpJumps, maxVideoGap.Seconds())})
	}
	if p.requestEvery > 0 {
		o := p.ours
		what := fmt.Sprintf("%d sent every %s, %d answered by an IDR", rx.reqs, p.requestEvery, o.answered)
		if o.answered > 0 {
			what += fmt.Sprintf(" after %.2f s on average (at worst %.2f s), %d of them with SPS+PPS",
				(o.total / time.Duration(o.answered)).Seconds(), o.worst.Seconds(), o.withParams)
		}
		v = append(v, probe.Check{Info: true, Name: "our keyframe requests", What: what})
	}
	v = append(v, p.controlVerdict(p.startVideo, p.toggle)...)

	switch {
	case p.clip == nil:
		v = append(v, probe.Check{Info: true, Name: "outbound video", What: "none sent (-play-video none)"})
	default:
		v = append(v, takenCheck(tx))
	}
	return append(v, keyframeCheck(tx),
		probe.Check{Info: true, Name: "video recording", What: fmt.Sprintf("%s (%d frames, %d kB)", p.path, rec.frames, rec.bytes/1000)})
}

// videoConfirm is what the machine checks cannot see.
const videoConfirm = "And by eye: the phone showed the moving test pattern, and the video recording plays (docs/video-probe.md)."
