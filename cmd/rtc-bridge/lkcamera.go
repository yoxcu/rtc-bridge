package main

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

// cameraAskEvery spaces lk-test's own key frame requests (CameraKeyframe), each timed to
// the key frame that answers it: the browser's PLI latency (m7-plan R37) when pkg/lk
// sent a PLI for it, which it does not while a key frame is on its way already.
const cameraAskEvery = 5 * time.Second

// cameraAskQuiet is how long lk-test waits after an unmute before it asks: the SFU sends
// its own PLI at the resume and drops another one inside its throttle (MEDIUM: 1 s), so
// a request then waits for pkg/lk's retry and times that, not the browser (m7-plan row
// "S10/S11/runbook review").
const cameraAskQuiet = 2 * time.Second

// lkCamera is lk-test's -camera (m7-plan S6, docs/m7.md block 3): it receives the first
// remote VP8 camera through pkg/lk, at MEDIUM as the bridge will, and logs what Element
// sends: the TrackInfo layers, the first key frame's size and delay (pkg/lk's line),
// frames and size every second, mutes, and every cameraAskEvery a key frame request with
// its latency (a mute or the camera's end voids an open one). The camera stays received
// until it is unpublished, then the next one.
// event and frame run on pkg/lk's goroutines, the rest on lkCall's loop.
type lkCamera struct {
	log    zerolog.Logger
	room   cameraRoom     // set once joined, before the loop runs
	ivf    *media.IVFFile // nil without -camera-ivf
	signal chan struct{}

	mu     sync.Mutex
	queue  []lk.CameraEvent // OnCamera's, for the loop
	asked  time.Time        // our request, until a key frame answers it
	answer *keyAnswer       // that key frame, for the loop to judge
	sizes  []string         // the key frames' sizes, in order of first appearance

	// The loop's.
	cams                        []string // the VP8 cameras by SID, oldest first
	fwd                         string   // the one received
	muted                       map[string]bool
	lastAsk                     time.Time
	unmuted                     time.Time     // the received camera's last unmute
	askPLIs                     int           // PLIs pkg/lk sent since our request
	answered, early, unanswered int           // our requests answered after a PLI, without one, never
	maxAnswer                   time.Duration // the longest after a PLI
	mutes                       int
	total                       lk.CameraStats // pkg/lk's counters, summed
}

// keyAnswer is the key frame that answered our request.
type keyAnswer struct {
	after time.Duration
	w, h  int
}

// cameraRoom is the part of *lk.Room lkCamera uses.
type cameraRoom interface {
	SubscribeCamera(sid string, out func(media.VideoFrame))
	CameraKeyframe(sid string)
}

// newLKCamera returns the camera half of lk-test, recording to ivfPath unless it is "".
func newLKCamera(ivfPath string, log zerolog.Logger) (*lkCamera, error) {
	c := &lkCamera{log: log, signal: make(chan struct{}, 1), muted: map[string]bool{}}
	if ivfPath != "" {
		f, err := os.Create(ivfPath)
		if err != nil {
			return nil, err
		}
		c.ivf = media.NewIVFFile(f)
	}
	return c, nil
}

// event is lk.Options.OnCamera: it queues ev for the loop.
func (c *lkCamera) event(ev lk.CameraEvent) {
	c.mu.Lock()
	c.queue = append(c.queue, ev)
	c.mu.Unlock()
	select {
	case c.signal <- struct{}{}:
	default:
	}
}

// events handles the queued events: it logs them and receives the first VP8 camera.
func (c *lkCamera) events(now time.Time) {
	c.mu.Lock()
	q := c.queue
	c.queue = nil
	c.mu.Unlock()
	for _, ev := range q {
		log := c.log.With().Str("identity", logid.Mask(ev.Identity)).Str("track_sid", ev.SID).Logger()
		switch ev.Kind {
		case lk.CameraPublished:
			if !strings.EqualFold(ev.Codec, webrtc.MimeTypeVP8) {
				log.Warn().Str("codec", ev.Codec).Msg("remote camera is not VP8: not received")
				continue
			}
			log.Info().Str("layers", layers(ev.Layers)).Bool("muted", ev.Muted).Msg("remote camera published")
			c.cams, c.muted[ev.SID] = append(c.cams, ev.SID), ev.Muted
		case lk.CameraMuted, lk.CameraUnmuted:
			c.muted[ev.SID] = ev.Kind == lk.CameraMuted
			switch {
			case ev.Kind == lk.CameraMuted:
				c.mutes++
				if ev.SID == c.fwd {
					c.cancelAsk() // the unmute's key frame would answer it
				}
			case ev.SID == c.fwd:
				c.unmuted = now
			}
			log.Info().Msg("remote camera " + ev.Kind.String())
		case lk.CameraUnpublished:
			log.Info().Msg("remote camera unpublished")
			c.cams = slices.DeleteFunc(c.cams, func(sid string) bool { return sid == ev.SID })
			delete(c.muted, ev.SID)
			if c.fwd == ev.SID {
				c.fwd = ""
				c.cancelAsk()
			}
		}
	}
	if c.fwd == "" && len(c.cams) > 0 {
		c.fwd, c.lastAsk = c.cams[0], now
		c.log.Info().Str("track_sid", c.fwd).Msg("receiving the remote camera")
		c.room.SubscribeCamera(c.fwd, c.frame)
	}
}

// frame is the received camera's frame callback (its reader goroutine; the old and the
// new camera's readers can overlap at a switch).
func (c *lkCamera) frame(f media.VideoFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w, h, key := f.Size(); key {
		if !c.asked.IsZero() {
			c.answer, c.asked = &keyAnswer{after: f.At.Sub(c.asked), w: w, h: h}, time.Time{}
		}
		if s := fmt.Sprintf("%dx%d", w, h); !slices.Contains(c.sizes, s) {
			c.sizes = append(c.sizes, s)
		}
	}
	if err := c.ivf.Write(f); err != nil {
		c.log.Error().Err(err).Msg("recording the remote camera failed; not recording any more")
	}
}

// cancelAsk voids our open request.
func (c *lkCamera) cancelAsk() {
	c.mu.Lock()
	c.asked = time.Time{}
	c.mu.Unlock()
}

// second logs one interval and the answer to our request, if it came, and, every
// cameraAskEvery while the received camera is unmuted (and not within cameraAskQuiet of
// its unmute), asks for a key frame.
func (c *lkCamera) second(now time.Time, st lk.CameraStats) {
	c.total.Add(st)
	c.askPLIs += st.PLIs
	c.mu.Lock()
	a := c.answer
	c.answer = nil
	c.mu.Unlock()
	if a != nil {
		c.judge(*a)
	}
	if c.fwd == "" && st == (lk.CameraStats{}) {
		return
	}
	c.log.Info().Int("frames", st.Frames).Int("key_frames", st.KeyFrames).Str("size", fmt.Sprintf("%dx%d", c.total.W, c.total.H)).
		Int("dropped", st.Dropped).Int("lost", st.Lost).Int("filled", st.Filled).Int("dup", st.Dup).
		Int("size_changes", st.SizeChanges).Int("plis", st.PLIs).Msg("camera")
	if c.fwd == "" || c.muted[c.fwd] || now.Sub(c.lastAsk) < cameraAskEvery || now.Sub(c.unmuted) < cameraAskQuiet {
		return
	}
	c.lastAsk = now
	c.mu.Lock()
	if !c.asked.IsZero() {
		c.unanswered++
		c.log.Warn().Msg("remote camera: no key frame for our request")
	}
	c.asked = now
	c.mu.Unlock()
	c.askPLIs = 0
	c.room.CameraKeyframe(c.fwd)
}

// judge counts and logs the key frame that answered our request: the browser's answer
// to a PLI if pkg/lk sent one since the request, else one on its way already.
func (c *lkCamera) judge(a keyAnswer) {
	pli := c.askPLIs > 0
	if pli {
		c.answered++
		c.maxAnswer = max(c.maxAnswer, a.after)
	} else {
		c.early++
	}
	c.log.Info().Int64("after_ms", a.after.Milliseconds()).Int("width", a.w).Int("height", a.h).Bool("pli", pli).
		Msg("remote camera: key frame for our request")
}

// close finishes the recording, once the room is closed.
func (c *lkCamera) close() {
	if err := c.ivf.Close(); err != nil {
		c.log.Error().Err(err).Msg("finishing the camera recording")
	}
}

func (c *lkCamera) verdict() probe.Verdict {
	c.mu.Lock()
	defer c.mu.Unlock()
	what := "none: turn your camera on in Element"
	if t := c.total; t.Frames > 0 {
		what = fmt.Sprintf("%d (%d key frames, sizes %s), %d dropped, %d mutes",
			t.Frames, t.KeyFrames, strings.Join(c.sizes, " "), t.Dropped, c.mutes)
	}
	v := probe.Verdict{{Pass: c.total.Frames > 0, Name: "remote camera frames", What: what},
		{Info: true, Name: "remote camera key frame requests", What: fmt.Sprintf(
			"%d answered after a PLI (longest %d ms), %d by a key frame on its way, %d unanswered; %d PLIs sent in all",
			c.answered, c.maxAnswer.Milliseconds(), c.early, c.unanswered, c.total.PLIs)}}
	if c.ivf != nil {
		v = append(v, probe.Check{Info: true, Name: "remote camera recording", What: fmt.Sprintf("%s (%d frames)", c.ivf.Name(), c.ivf.Frames())})
	}
	return v
}

// layers renders a camera's simulcast layers as "320x180@160k 640x360@450k".
func layers(ls []lk.Layer) string {
	var s []string
	for _, l := range ls {
		s = append(s, fmt.Sprintf("%dx%d@%dk", l.Width, l.Height, l.Bitrate/1000))
	}
	return strings.Join(s, " ")
}
