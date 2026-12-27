package bridge

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

// The Matrix camera toward the far side (m7-plan D23, D24, D29): matrixCall is a
// VideoSource. pkg/lk reports every remote camera publication (onCamera), the picker
// chooses the one to forward, and its frames go through the VP8 stage (pkg/transcode, or
// vp8Pass for a far side that takes VP8) into the sink SendVideoTo set, the far leg's
// VideoIn. matrixCall is the only writer of that sink's SetVideoActive: false when the
// forwarded camera goes with no other candidate, or when the stage fails; true when a
// camera is forwarded again.
// Nothing at wiring or at ConnectMedia: no camera yet is no off (D40), and the frames
// decide when our camera is on (M5). The SDK's callbacks must not call the room, so one
// goroutine (cameras) applies what they decided, in order.

// candidate is one remote camera publication as the picker sees it.
type candidate struct {
	ev    lk.CameraEvent // its CameraPublished, for the codec and the forwarding line
	muted bool
}

func isVP8(ev lk.CameraEvent) bool { return strings.EqualFold(ev.Codec, webrtc.MimeTypeVP8) }

// picker is D24's rule: the first unmuted camera is forwarded, and stays forwarded until
// it mutes, is unpublished or its participant leaves; then the oldest other unmuted one,
// else none. A camera that unmutes while another is forwarded waits. Only a VP8 camera is
// ever forwarded (D22); one in another codec is kept for MatrixStats.CameraOn. A pure type,
// under matrixCall.mu.
type picker struct {
	cams []candidate // oldest first
	fwd  string      // the forwarded camera's SID; "" = none
	// gen counts the changes of fwd: a camera unpublished and published again under its
	// SID (pkg/lk after an SDK restart that ran OnRestarting) is a new publication, to be
	// subscribed again even if no one saw the moment it was not forwarded.
	gen int
	// switches counts the hand-overs from one camera to another (MatrixStats), since
	// matrixCall's previous Stats.
	switches int
}

// event applies one camera event and picks again.
func (p *picker) event(ev lk.CameraEvent) {
	before := p.fwd
	defer func() {
		if p.fwd != before {
			p.gen++
			if before != "" && p.fwd != "" {
				p.switches++
			}
		}
	}()
	i := p.index(ev.SID)
	switch {
	case ev.Kind == lk.CameraPublished && i < 0:
		p.cams = append(p.cams, candidate{ev: ev, muted: ev.Muted})
	case i < 0:
	case ev.Kind == lk.CameraUnpublished:
		p.cams = slices.Delete(p.cams, i, i+1)
	default:
		p.cams[i].muted = ev.Kind == lk.CameraMuted
	}
	if i := p.index(p.fwd); i >= 0 && !p.cams[i].muted {
		return // sticky
	}
	p.fwd = ""
	if i := slices.IndexFunc(p.cams, func(c candidate) bool { return !c.muted && isVP8(c.ev) }); i >= 0 {
		p.fwd = p.cams[i].ev.SID
	}
}

// on reports whether any camera is on, forwarded or not.
func (p *picker) on() bool {
	return slices.ContainsFunc(p.cams, func(c candidate) bool { return !c.muted })
}

// index is the position of the camera sid in cams, -1 if it is none.
func (p *picker) index(sid string) int {
	return slices.IndexFunc(p.cams, func(c candidate) bool { return c.ev.SID == sid })
}

// limitedSink is a sink whose far side limits what we send, in bit/s, all media together
// (sigleg's). The Matrix camera's layer follows it; without one it is MEDIUM.
type limitedSink interface{ SendLimit() int }

const (
	// layerOverhead is what goes out beside the camera's frames: 32 kbit/s Opus and all
	// headers.
	layerOverhead = 50_000
	// layerUpAfter is how long MEDIUM must have fitted before we go back to it: each change
	// costs a key frame, and is seen.
	layerUpAfter = 10 * time.Second
	// layerCheck is how often the limit is read.
	layerCheck = time.Second
)

// layerRule chooses the forwarded camera's simulcast layer by the far side's limit: LOW at
// once when MEDIUM does not fit, MEDIUM again when it has fitted for layerUpAfter. A pure
// type; the zero value is a new camera's, at MEDIUM.
type layerRule struct {
	low  bool
	fits time.Time // while low: since when MEDIUM has fitted; zero = it does not
}

// update takes the limit at now and returns whether the layer is LOW. A camera without a
// LOW and a MEDIUM, or an unknown bitrate or limit, stays as it is.
func (r *layerRule) update(layers []lk.Layer, limit int, now time.Time) bool {
	if len(layers) < 2 || layers[1].Bitrate <= 0 || limit <= 0 {
		return r.low
	}
	switch {
	case layers[1].Bitrate+layerOverhead > limit:
		r.low, r.fits = true, time.Time{}
	case !r.low:
	case r.fits.IsZero():
		r.fits = now
	case now.Sub(r.fits) >= layerUpAfter:
		r.low = false
	}
	return r.low
}

// vp8Stage is what the Matrix camera's frames go through on their way to the far side:
// the part of *transcode.Stage a call uses, or vp8Pass.
type vp8Stage interface {
	Write(f media.VideoFrame)
	RequestIDR()
	Take() transcode.Stats
	Close()
}

// vp8Pass is the VP8 stage for a far side that takes VP8: the camera's frames go on as
// they are, and the far side's key frame requests go to the camera. Its first frame may
// be no key frame, for which the far leg waits.
type vp8Pass struct {
	out     func(media.VideoFrame)
	needKey func()
}

func (p vp8Pass) Write(f media.VideoFrame) { p.out(f) }
func (p vp8Pass) RequestIDR()              { p.needKey() }
func (p vp8Pass) Take() transcode.Stats    { return transcode.Stats{} }
func (p vp8Pass) Close()                   {}

// onCamera is lk.Options.OnCamera, on an SDK goroutine with the room's lock held: it
// logs, picks and wakes cameras, nothing more.
func (c *matrixCall) onCamera(ev lk.CameraEvent) {
	log := c.log.With().Str("identity", logid.Mask(ev.Identity)).Str("track_sid", ev.SID).Logger()
	if ev.Kind == lk.CameraPublished && !isVP8(ev) {
		log.Warn().Str("codec", ev.Codec).Msg("Matrix camera not forwarded: its codec is not VP8")
	}
	c.mu.Lock()
	i := c.pick.index(ev.SID)
	known := i >= 0 && isVP8(c.pick.cams[i].ev)
	before := c.forwarded()
	c.pick.event(ev)
	after := c.forwarded()
	switch {
	case after != "":
		c.off = false
	case before != "":
		c.off = true
	}
	var fwd lk.CameraEvent
	if after != before && after != "" {
		fwd = c.pick.cams[c.pick.index(after)].ev
	}
	c.mu.Unlock()
	switch {
	case !known:
	case ev.Kind == lk.CameraMuted:
		log.Info().Msg("Matrix camera muted")
	case ev.Kind == lk.CameraUnmuted:
		log.Info().Msg("Matrix camera unmuted")
	case ev.Kind == lk.CameraUnpublished:
		log.Info().Msg("Matrix camera ended")
	}
	if fwd.SID != "" {
		c.log.Info().Str("identity", logid.Mask(fwd.Identity)).Str("track_sid", fwd.SID).Str("codec", fwd.Codec).
			Strs("layers", layerStrings(fwd.Layers)).Msg("forwarding a Matrix camera")
	}
	c.wake()
}

// forwarded is the camera whose frames go to the stage: the picker's, none once the
// stage failed. c.mu must be held.
func (c *matrixCall) forwarded() string {
	if c.failed {
		return ""
	}
	return c.pick.fwd
}

// wake makes cameras run once more; it never blocks.
func (c *matrixCall) wake() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// cameras applies the forwarded camera and our camera state until stop is closed. The
// camera no longer forwarded is paused before the new one is subscribed (D23: at
// MEDIUM, its first frame a key frame), so no frame of the old one comes after the
// new one's (PauseCamera returns once the frame in hand is done). For a limitedSink the
// layer is set before the subscribe, then checked every layerCheck, and logged for each new
// camera or sink and at each change. The sink is told each change of our camera state, and
// a new sink an off it missed.
func (c *matrixCall) cameras() {
	defer c.camerasDone.Done()
	defer guard.Recover(c.log, func() { c.finish(guard.ErrPanic.Error()) })
	subscribed, gen, told := "", 0, true // nothing subscribed; a sink knows of no off
	var layer layerRule
	var check <-chan time.Time // runs from the first limitedSink on
	for {
		select {
		case <-c.kick:
		case <-check:
		case <-c.stop:
			return
		}
		now := c.takeCamera()
		sid, on, fresh, limit := now.sid, now.on, now.fresh, now.limit
		changed := sid != subscribed || sid != "" && now.gen != gen
		gen = now.gen
		if changed {
			layer = layerRule{}
			if subscribed != "" {
				c.lk.PauseCamera(subscribed)
			}
		}
		if limit != nil && check == nil {
			t := time.NewTicker(layerCheck)
			defer t.Stop()
			check = t.C
		}
		if limit != nil && sid != "" {
			was, bps := layer.low, limit()
			if low := layer.update(now.layers, bps, time.Now()); low != was || changed || fresh {
				c.lk.SetCameraLow(sid, low)
				name := "MEDIUM"
				if low {
					name = "LOW"
				}
				c.log.Info().Str("track_sid", sid).Str("layer", name).Int("limit_kbps", bps/1000).Msg("Matrix camera layer")
			}
		}
		if changed {
			if sid != "" {
				c.lk.SubscribeCamera(sid, func(f media.VideoFrame) { c.cameraFrame(sid, f) })
			}
			subscribed = sid
		}
		if fresh {
			told = true
		}
		if on != told {
			c.toFar.SetVideoActive(on)
			told = on
		}
	}
}

// cameraNow is what cameras acts on.
type cameraNow struct {
	sid       string // the forwarded camera's, "" for none
	gen       int
	on, fresh bool // our camera is not off; there is a new sink since the last take
	limit     func() int
	layers    []lk.Layer
}

// takeCamera reads it under mu, which a panic here leaves unlocked for the call's end.
func (c *matrixCall) takeCamera() cameraNow {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := cameraNow{sid: c.forwarded(), gen: c.pick.gen, on: !c.off, fresh: c.fresh, limit: c.limit}
	c.fresh = false
	if n.sid != "" {
		n.layers = c.pick.cams[c.pick.index(n.sid)].ev.Layers
	}
	return n
}

// cameraFrame is one frame of the camera sid, on its reader's goroutine. It goes to the
// stage while sid is forwarded and a sink is set: nothing is transcoded for a leg that
// is not wired yet (D23), and the transcoder starts at the first key frame after that.
func (c *matrixCall) cameraFrame(sid string, f media.VideoFrame) {
	c.mu.Lock()
	s := c.vp8
	if !c.sink || sid != c.forwarded() {
		s = nil
	}
	c.mu.Unlock()
	if s != nil {
		s.Write(f)
	}
}

// cameraKeyframe is the stage's needKey: a PLI for the forwarded camera (D25). It runs
// inside the transcoder's Write, on the camera reader's goroutine, or for vp8Pass on the
// far leg's, which may ask before the join returned: there is nothing to ask then, and
// the camera's subscription starts at a key frame.
func (c *matrixCall) cameraKeyframe() {
	c.mu.Lock()
	sid, room := c.forwarded(), c.lk
	c.mu.Unlock()
	if sid != "" && room != nil {
		room.CameraKeyframe(sid)
	}
}

// cameraFailed is the stage's failed (it logged the Error): no picture for the rest of
// the call, so our camera is off and nothing is forwarded any more (D29, M6).
func (c *matrixCall) cameraFailed() {
	c.mu.Lock()
	c.failed, c.off = true, true
	c.mu.Unlock()
	c.wake()
}

// SendVideoTo implements VideoSource: the stage's picture goes to sink (the far
// leg's VideoIn) from now on; nil drops it. Inbound sets it at setup, outbound at the
// callee's accept, Disconnect clears it.
func (c *matrixCall) SendVideoTo(sink media.VideoSink) {
	c.toFar.Set(sink)
	var limit func() int
	if s, ok := sink.(limitedSink); ok {
		limit = s.SendLimit
	}
	c.mu.Lock()
	c.sink, c.limit, c.fresh = sink != nil, limit, true
	c.mu.Unlock()
	c.wake()
}

// RequestKeyframe implements VideoSource: the far side wants a key frame, which the
// transcoder makes itself (D25) and vp8Pass asks the camera for. Nothing to do before
// ConnectMedia built the stage, or under VideoNone.
func (c *matrixCall) RequestKeyframe() {
	if s := c.loadVP8(); s != nil {
		s.RequestIDR()
	}
}

// layerStrings is a camera's simulcast layers as the logs show them: "640x360@500k".
func layerStrings(layers []lk.Layer) []string {
	s := make([]string, len(layers))
	for i, l := range layers {
		s[i] = fmt.Sprintf("%dx%d@%dk", l.Width, l.Height, l.Bitrate/1000)
	}
	return s
}
