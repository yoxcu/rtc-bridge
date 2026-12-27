package bridge

import (
	"math"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// maxCameras is how many people's cameras a call shows at once (m8b-plan D73, the user's
// answer to question 3): what Element shows on one page, and what the server's upstream
// carries.
const maxCameras = 6

// cameras gives the people's cameras their places, first come first served: whoever sends
// stands in line, and the first maxCameras are shown. A camera that sent no frame for
// media.CameraIdle is off and leaves the line, so the next one moves up. What turned its
// picture ends with its showing, so there are never more than maxCameras of those.
type cameras struct {
	mu     sync.Mutex     // taken before a tile's own locks, and before a cameraPlace's
	line   []*cameraPlace // in the order of their first frame
	most   int            // shown at the same time, since the last take
	waited int            // cameras that came when all places were taken, since the last take
}

// cameraPlace is one person's between their camera and their tile: the tile's
// VideoSource, the camera's sink.
type cameraPlace struct {
	of  *cameras
	who VideoSource
	log zerolog.Logger
	out media.VideoSink // the tile's; set before who writes

	// Under of.mu:
	last  time.Time // the last frame's
	shown bool      // logged as shown

	mu  sync.Mutex // the tile asks for key frames under its own locks, so not of.mu
	run cameraRun  // since it is shown; what is counted while it is not is dropped
}

// cameraRun is what one showing of a camera was like, for its line in the log: call over
// has only the sums of all cameras.
type cameraRun struct {
	since                    time.Time
	frames, keyFrames, asked int
	waiting                  time.Time     // since the first request that no key frame has answered yet; zero = none
	keyWait                  time.Duration // the longest such wait
}

// count takes the camera's frame at now.
func (r *cameraRun) count(now time.Time, key bool) {
	r.frames++
	if key {
		r.keyFrames++
		r.answered(now)
	}
}

// ask takes a key frame request at now.
func (r *cameraRun) ask(now time.Time) {
	r.asked++
	if r.waiting.IsZero() {
		r.waiting = now
	}
}

// answered ends the wait for a key frame at now, if there is one.
func (r *cameraRun) answered(now time.Time) {
	if !r.waiting.IsZero() {
		r.keyWait = max(r.keyWait, now.Sub(r.waiting))
		r.waiting = time.Time{}
	}
}

var (
	_ VideoSource     = (*cameraPlace)(nil)
	_ media.VideoSink = (*cameraPlace)(nil)
)

func (c *cameras) place(who VideoSource, log zerolog.Logger) *cameraPlace {
	return &cameraPlace{of: c, who: who, log: log}
}

// SendVideoTo shows the camera on out while it has one of the places; nil = drop, and it
// leaves the line. It is called at most once with each.
func (p *cameraPlace) SendVideoTo(out media.VideoSink) {
	if out == nil {
		p.who.SendVideoTo(nil) // no frame after this
		p.of.leave(p)
		return
	}
	p.out = out
	p.who.SendVideoTo(p)
}

func (p *cameraPlace) RequestKeyframe() {
	p.mu.Lock()
	p.run.ask(time.Now())
	p.mu.Unlock()
	p.who.RequestKeyframe()
}

// WriteVideo implements media.VideoSink. A camera that moves up is in mid-stream. Its
// picture starts at a key frame all the same: the tile asks for one, whether it is new or its
// last showing was stopped (off).
func (p *cameraPlace) WriteVideo(f media.VideoFrame) {
	if p.of.shows(p, f.At, f.Key()) {
		p.out.WriteVideo(f)
	}
}

// SetVideoActive implements media.VideoSink: the tile's track mutes at once.
func (p *cameraPlace) SetVideoActive(on bool) { p.out.SetVideoActive(on) }

// shows takes a frame of p's camera at now and reports whether p has a place.
func (c *cameras) shows(p *cameraPlace, now time.Time, key bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(now)
	at := slices.Index(c.line, p)
	came := at < 0
	if came {
		at = len(c.line)
		c.line = append(c.line, p)
	}
	p.last = now
	show := at < maxCameras
	c.most = max(c.most, min(len(c.line), maxCameras))
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case show && !p.shown:
		p.shown, p.run = true, cameraRun{since: now}
		p.log.Info().Int("cameras", min(len(c.line), maxCameras)).Msg("a person's camera is on their tile")
	case came && !show:
		c.waited++
		p.log.Info().Int("ahead", at-maxCameras).Msg("a person's camera waits for a place")
	}
	if show {
		p.run.count(now, key)
	}
	return show
}

// expire takes the cameras out of the line that are off at now; c.mu must be held.
func (c *cameras) expire(now time.Time) {
	c.line = slices.DeleteFunc(c.line, func(p *cameraPlace) bool {
		if now.Sub(p.last) < media.CameraIdle {
			return false
		}
		p.off()
		return true
	})
}

func (c *cameras) leave(p *cameraPlace) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.line = slices.DeleteFunc(c.line, func(o *cameraPlace) bool { return o == p })
	p.off()
}

// off ends p's showing, if it is shown; of.mu must be held, so no frame of its next one
// comes before the tile has stopped. A request still open then was not answered up to the
// last frame.
func (p *cameraPlace) off() {
	if !p.shown {
		return
	}
	p.shown = false
	if out, ok := p.out.(media.VideoStopper); ok {
		out.StopVideo()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.run.answered(p.last)
	secs, fps := p.last.Sub(p.run.since).Seconds(), 0.0
	if secs > 0 {
		fps = float64(p.run.frames-1) / secs
	}
	p.log.Info().Float64("shown_s", secs).Int("frames", p.run.frames).Float64("fps", math.Round(fps*10)/10).
		Int("key_frames", p.run.keyFrames).Int("key_requests", p.run.asked).
		Int64("key_wait_max_ms", p.run.keyWait.Milliseconds()).Msg("a person's camera is off their tile")
}

// take returns how many were shown at the same time and how many had to wait since the
// previous take, at now.
func (c *cameras) take(now time.Time) (most, waited int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	most, waited = c.most, c.waited
	c.expire(now)
	c.most, c.waited = min(len(c.line), maxCameras), 0
	return most, waited
}
