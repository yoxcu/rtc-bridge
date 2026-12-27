package lk

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	protoCodecs "github.com/livekit/protocol/codecs"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	pmedia "github.com/pion/webrtc/v4/pkg/media"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The camera track (m6-plan D15-D17): the far side's frames, passed through to one
// LiveKit video track without transcoding. It is published at join for every call and
// muted at once; the SFU shows a Go client's video track to no one before its first RTP
// packet, so a voice call's camera is invisible, and the track is bound long before the
// first frame, so the first key frame is written. Its mute state follows the picture:
// only a written key frame unmutes it.

// cameraCodecs are the camera track's codec and label by the frames' codec. H.264's is
// D15, a user decision (m6-plan §13 question 2): WhatsApp sends Main profile, but
// 42e01f (Constrained Baseline, packetization-mode 1) is the H.264 label LiveKit's default
// config offers to every subscriber; an empty fmtp or the honest 4d4c0c bind to
// packetization-mode 0, which pion's payloader does not produce. LiveKit's own constants,
// so the fmtp string has one source.
var cameraCodecs = [...]webrtc.RTPCodecCapability{
	media.H264: protoCodecs.H264ProfileLevelId42e01fPacketizationMode1CodecParameters.RTPCodecCapability,
	media.VP8:  protoCodecs.VP8CodecParameters.RTPCodecCapability,
}

const (
	// cameraIdle without a frame mutes the camera (D17); a camera-off stanza mutes at once.
	cameraIdle = media.CameraIdle
	// cameraBindTimeout after the publish without a bind means the SFU took the track
	// but did not negotiate its codec (room.enabled_codecs): no picture will ever flow.
	cameraBindTimeout = 5 * time.Second
	// keyframeRetry spaces the writer's repeated requests while it waits for a key frame
	// and P frames keep coming.
	keyframeRetry = 500 * time.Millisecond
	// cameraQueue frames (~0.5 s at 15 fps) between the far side's goroutine and the
	// writer; a full queue drops.
	cameraQueue = 8
	// cameraTick is how often the writer checks for idle and for the bind.
	cameraTick = 250 * time.Millisecond
	// sampleDuration is every sample's Duration: only the SDK's floor for the delta, which
	// PacketTimestamp sets (Duration alone drifts, 0 freezes the SDK's clock; m6-plan
	// D16). The clock's own, so its counter stays equal to the SDK's.
	sampleDuration = media.MinVideoStep
)

// VideoStats are the camera track's counters since the previous Take; Published, Bound
// and Subscribed are cumulative, Muted is the current state. Every frame the sink was
// given is either written (Frames) or dropped (Dropped).
type VideoStats struct {
	Published, Bound bool
	Frames           int // written to the bound track
	// DroppedKey frames came while the writer waited for a key frame: before the bind,
	// after it, after an overflow, an idle mute or a cleared camera-off.
	DroppedKey       int
	SPSInserted      int // key frames that came without SPS/PPS and got the last ones
	DroppedOverflow  int // the queue was full
	DroppedOff       int // while a camera-off stanza latched
	Errors           int // WriteSample errors
	KeyframeRequests int // PLI/FIR from the SFU, passed on
	Mutes            int // mutes of an unmuted camera (idle or camera off; not the one at publish)
	Muted            bool
	Subscribed       bool // someone subscribed to the camera track
}

// Dropped is every frame the sink was given and did not write: the one definition of
// "dropped" for the logs and the verdict.
func (s VideoStats) Dropped() int { return s.DroppedKey + s.DroppedOverflow + s.DroppedOff + s.Errors }

// cameraPublication is the part of *lksdk.LocalTrackPublication the writer uses.
type cameraPublication interface {
	SID() string
	SetMuted(muted bool)
}

// trackPublisher is the part of *lksdk.LocalParticipant PublishVideo uses.
type trackPublisher interface {
	PublishTrack(track webrtc.TrackLocal, opts *lksdk.TrackPublicationOptions,
		pubOpts ...lksdk.LocalTrackPublishOption) (*lksdk.LocalTrackPublication, error)
}

// PublishVideo publishes a muted camera track named name and returns the sink for its
// frames, all of codec, written from a key frame on until Close. requestKeyframe asks the
// far side for a key frame (a request from the SFU, or the writer's own); it must
// not block, and runs on SDK goroutines and the writer. Like Publish it returns once the
// SFU acknowledged the track (one round trip, at most 10 s) and must not run on an SDK
// callback goroutine. Call it once, after Publish (one microphone, one camera); an error
// leaves the room audio-only and running.
func (r *Room) PublishVideo(name string, codec media.VideoCodec, requestKeyframe func()) (media.VideoSink, error) {
	return r.publishVideo(r.lk.LocalParticipant, media.RealClock{}, name, codec, requestKeyframe)
}

func (r *Room) publishVideo(p trackPublisher, clk media.Clock, name string, codec media.VideoCodec,
	requestKeyframe func()) (media.VideoSink, error) {
	if err := r.claim("publish video", &r.videoPublished); err != nil {
		return nil, err
	}
	c := newCamera(clk, codec, requestKeyframe, r.o.Log)
	track, err := lksdk.NewLocalTrack(cameraCodecs[codec], lksdk.WithRTCPHandler(c.onRTCP))
	if err != nil {
		return nil, fmt.Errorf("publish video: new track: %w", err)
	}
	// OnBind runs as its own goroutine, after every bind (also after a restart).
	track.OnBind(c.onBind)
	c.track, c.w = track, track
	// The SDK calls OnLocalTrackPublished inside PublishTrack, so the callbacks must find
	// the camera before it; the writer starts after it, and the publication waits for it.
	r.mu.Lock()
	r.camera = c
	r.mu.Unlock()
	if _, err := p.PublishTrack(track, &lksdk.TrackPublicationOptions{Name: name, Source: livekit.TrackSource_CAMERA}); err != nil {
		r.mu.Lock()
		r.camera = nil
		r.mu.Unlock()
		return nil, fmt.Errorf("publish video track: %w", err)
	}
	if err := r.spawn("publish video", context.Background(), nil, c.run); err != nil {
		return nil, err
	}
	return c, nil
}

// localTrackPublished hands a publication of track t to the camera, if t is the
// camera's track (OnLocalTrackPublished, which also fires for the microphone). After
// Close the writer is gone and the publication is never used.
func (r *Room) localTrackPublished(t webrtc.TrackLocal, pub cameraPublication) {
	if c := r.cameraOf(t); c != nil {
		c.setPublication(pub)
	}
}

// cameraOf returns the camera whose track t is, or nil (the microphone's track, or no
// camera). Safe on SDK callback goroutines: r.mu is never held across a call into the
// SDK.
func (r *Room) cameraOf(t webrtc.TrackLocal) *camera {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t == nil || r.camera == nil || r.camera.track != t {
		return nil
	}
	return r.camera
}

// camera is the camera track's sink and its one writer goroutine (run). The far side's
// goroutine, the SDK's callbacks and its RTCP goroutine only store a value or do a
// non-blocking send, then wake the writer (V3: video never stalls audio); the writer
// alone writes samples and sets the mute state.
type camera struct {
	track           webrtc.TrackLocal // ours: tells our publication from the microphone's
	w               sampleWriter
	clk             media.Clock
	codec           media.VideoCodec // the track's
	requestKeyframe func()
	log             zerolog.Logger

	frames   chan media.VideoFrame
	wake     chan struct{} // capacity 1: one of the values below changed
	done     chan struct{} // closed when the writer exits (Close)
	active   atomic.Uint64 // the newest SetVideoActive: a sequence number << 1 | on
	pub      atomic.Pointer[publicationRef]
	bind     atomic.Bool // a bind the writer has not handled yet
	overflow atomic.Bool // a frame was dropped on a full queue since the writer looked

	mu        sync.Mutex // st and loggedErr, shared with Take
	st        VideoStats
	loggedErr bool

	// The writer's own state, touched only by run.
	cur         cameraPublication // nil until the first publication
	publishedAt time.Time
	bound       bool // ever bound
	bindLate    bool // the bind timeout was logged
	muted       bool
	needKey     bool      // waiting for a key frame: frames before it are dropped
	lastRequest time.Time // the writer's own last keyframe request
	latched     bool      // a camera-off stanza: frames are dropped
	latchedAt   time.Time
	activeSeen  uint64
	lastFrame   time.Time // the last frame that came, written or not
	ps          media.ParameterSets
	clock       media.VideoClock // the written frames' PacketTimestamp (D16)
}

// publicationRef boxes an interface for atomic.Pointer.
type publicationRef struct{ p cameraPublication }

func newCamera(clk media.Clock, codec media.VideoCodec, requestKeyframe func(), log zerolog.Logger) *camera {
	if requestKeyframe == nil {
		requestKeyframe = func() {}
	}
	return &camera{clk: clk, codec: codec, requestKeyframe: requestKeyframe, log: log,
		frames: make(chan media.VideoFrame, cameraQueue), wake: make(chan struct{}, 1), done: make(chan struct{}),
		muted: true, st: VideoStats{Muted: true}}
}

// WriteVideo implements media.VideoSink: it queues f for the writer and never blocks.
// A full queue drops f and makes the writer wait for the next key frame; after Close
// every frame is dropped.
func (c *camera) WriteVideo(f media.VideoFrame) {
	select {
	case <-c.done:
		return
	default:
	}
	select {
	case c.frames <- f:
	default:
		c.update(func(st *VideoStats) { st.DroppedOverflow++ })
		c.overflow.Store(true)
		c.poke()
	}
}

// SetVideoActive implements media.VideoSink. The writer applies the newest value before
// each frame it takes, so a frame queued after this call sees it (the IDR that follows a
// camera-on stanza is written); the sequence number makes every call count, also one
// that repeats the value.
func (c *camera) SetVideoActive(on bool) {
	for {
		old := c.active.Load()
		v := (old>>1 + 1) << 1
		if on {
			v |= 1
		}
		if c.active.CompareAndSwap(old, v) {
			break
		}
	}
	c.poke()
}

// setPublication hands the writer a new publication of our track (the first, or a
// republish after an SDK restart). The SDK calls it inside PublishTrack.
func (c *camera) setPublication(p cameraPublication) {
	c.pub.Store(&publicationRef{p})
	c.poke()
}

func (c *camera) onBind() {
	c.bind.Store(true)
	c.poke()
}

func (c *camera) subscribed() { c.update(func(st *VideoStats) { st.Subscribed = true }) }

// onRTCP runs on the SDK's RTCP goroutine for the binding, which also reads RTCP for
// NACKs: it must not block. The SFU sends a PLI while it waits for a key frame (after a
// bind, for a new or re-shown subscriber, a viewer's own PLI).
func (c *camera) onRTCP(p rtcp.Packet) {
	switch p.(type) {
	case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
		c.update(func(st *VideoStats) { st.KeyframeRequests++ })
		c.requestKeyframe()
	}
}

func (c *camera) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *camera) update(f func(st *VideoStats)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f(&c.st)
}

func (c *camera) take() VideoStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.st
	c.st = VideoStats{Published: st.Published, Bound: st.Bound, Muted: st.Muted, Subscribed: st.Subscribed}
	return st
}

// run is the writer, until ctx ends (Close). It never calls PublishTrack, so Close
// waits for nothing that waits on the SFU: at most for the frame being written, since
// the queue is dropped once ctx ends (select picks among ready cases at random).
func (c *camera) run(ctx context.Context) {
	defer close(c.done)
	t := c.clk.NewTicker(cameraTick)
	defer t.Stop()
	c.enterNeedKey(c.clk.Now()) // start
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-c.frames:
			if ctx.Err() != nil {
				return
			}
			c.frame(f, c.clk.Now())
		case <-c.wake:
			c.apply(c.clk.Now())
		case now := <-t.C():
			c.tick(now)
		}
	}
}

// frame handles one frame from the queue: first what was stored before it, then the
// frame itself.
func (c *camera) frame(f media.VideoFrame, now time.Time) {
	c.apply(now)
	c.write(f, now)
}

// apply takes what the other goroutines stored. Triggers that come together are one
// entry into "need key", so one request.
func (c *camera) apply(now time.Time) {
	needKey := false
	if ref := c.pub.Load(); ref != nil && ref.p != c.cur {
		first := c.cur == nil
		c.cur = ref.p
		// The SDK starts every publication unmuted, and a republish does not carry the
		// state: set it on each (unmuted is a no-op in the SDK).
		c.cur.SetMuted(c.muted)
		if first {
			c.publishedAt = now
			c.update(func(st *VideoStats) { st.Published = true })
			c.log.Info().Str("track_sid", c.cur.SID()).Msg("camera track published")
			if c.muted {
				c.log.Info().Str("why", "start").Msg("camera muted")
			}
		} else {
			// A bind follows, with a new packetizer on a new PeerConnection.
			c.log.Info().Str("track_sid", c.cur.SID()).Bool("muted", c.muted).Msg("camera track republished")
			needKey = true
		}
	}
	if c.bind.Swap(false) {
		c.bound = true
		c.update(func(st *VideoStats) { st.Bound = true })
		c.log.Info().Msg("camera track bound")
		needKey = true
	}
	if c.overflow.Swap(false) {
		needKey = true
	}
	if v := c.active.Load(); v != c.activeSeen {
		c.activeSeen = v
		switch on := v&1 == 1; {
		case !on: // latches, from now: also a repeated off moves the key-frame escape
			c.latched, c.latchedAt = true, now
			c.mute("camera_off")
		case c.latched:
			c.latched = false
			needKey = true
		}
		// on while not latched: the picture is flowing or will start with a key frame.
	}
	if needKey {
		c.enterNeedKey(now)
	}
}

// tick mutes an idle camera, and reports a bind that never came.
func (c *camera) tick(now time.Time) {
	if !c.muted && now.Sub(c.lastFrame) >= cameraIdle {
		c.mute("idle")
		c.enterNeedKey(now) // P frames that resume ask for an IDR instead of waiting for one
	}
	if c.cur != nil && !c.bound && !c.bindLate && now.Sub(c.publishedAt) >= cameraBindTimeout {
		c.bindLate = true
		c.log.Error().Msgf("camera track not bound after %s: does the SFU accept %s (room.enabled_codecs)?",
			cameraBindTimeout, c.codec)
	}
}

// write writes one frame, or drops it: while a camera-off latches, before the bind, and
// in "need key" until a key frame (then it asks again at most every keyframeRetry).
func (c *camera) write(f media.VideoFrame, now time.Time) {
	c.lastFrame = now
	key := f.Key()
	au, inserted := f.AU, false
	if c.codec == media.H264 { // every frame updates the parameter sets, also one that is dropped
		au, inserted = c.ps.Repair(f.AU)
	}
	if c.latched && key && now.Sub(c.latchedAt) >= cameraIdle {
		// The "on" stanza was lost or never sent (after a 6 the phone may upgrade with
		// 3 or 11 instead of a 1): a key frame this late is the stronger evidence.
		c.latched = false
		c.log.Info().Msg("camera-off ended by a key frame")
	}
	switch {
	case c.latched:
		c.update(func(st *VideoStats) { st.DroppedOff++ })
		return
	case !c.bound || (c.needKey && !key):
		c.update(func(st *VideoStats) { st.DroppedKey++ })
		if c.bound && now.Sub(c.lastRequest) >= keyframeRetry {
			c.request(now)
		}
		return
	}
	c.needKey = false
	err := c.w.WriteSample(pmedia.Sample{Data: au, PacketTimestamp: c.clock.Next(f), Duration: sampleDuration}, nil)
	c.mu.Lock()
	if err != nil {
		c.st.Errors++
		first := !c.loggedErr
		c.loggedErr = true
		c.mu.Unlock()
		if first { // 15 a second otherwise; the count is in Stats
			c.log.Warn().Err(err).Msg("sending video frame failed")
		}
		return
	}
	c.st.Frames++
	if inserted {
		c.st.SPSInserted++
	}
	c.mu.Unlock()
	if key && c.muted {
		c.unmute(now)
	}
}

func (c *camera) enterNeedKey(now time.Time) {
	c.needKey = true
	c.request(now)
}

func (c *camera) request(now time.Time) {
	c.lastRequest = now
	c.requestKeyframe()
}

func (c *camera) mute(why string) {
	if c.muted {
		return
	}
	c.muted = true
	if c.cur != nil {
		c.cur.SetMuted(true)
	}
	c.update(func(st *VideoStats) { st.Mutes++; st.Muted = true })
	c.log.Info().Str("why", why).Msg("camera muted")
}

// unmute follows a written key frame. It asks for another key frame: the unmute travels
// over signalling and the IDR over media, and a subscriber that resumes after the IDR
// went by waits for the next one otherwise (m6-plan R6).
func (c *camera) unmute(now time.Time) {
	c.muted = false
	if c.cur != nil {
		c.cur.SetMuted(false)
	}
	c.update(func(st *VideoStats) { st.Muted = false })
	c.log.Info().Msg("camera unmuted")
	c.request(now)
}
