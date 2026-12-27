package wa

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The Leg's video (m6-plan §4.4): it receives the peer's H.264 access units and passes
// them on to SendVideoTo's sink with the peer's camera state (a group call's both to the tile
// of whose camera it is), and it is the only sender
// of our camera's stanzas (D18), which follow VideoIn's source (send.go, m7-plan D30).

// RefuseVideo is the bridge's, before Answer or right after Dial: the call takes no
// video, so the Leg sends state 0 at a video call's media start and after each switch to
// video it accepts, after which the phone turns the call to voice (docs/m6.md block 1a),
// and our camera is never sent. A group call, also one a call turned into, gets no 0, which
// might do that to everybody's (m8-plan D59): a 6 at most.
func (l *Leg) RefuseVideo() {
	l.smu.Lock()
	l.snd.refuse()
	l.snd.grouped = l.snd.grouped || l.group
	l.smu.Unlock()
}

// camera is one far camera of a call: its frames with their orientation, its counters and
// where it goes. A 1:1 call has one, the peer's; in a group call each person has their own.
type camera struct {
	log     zerolog.Logger
	request func(ssrc uint32) error // asks the sender of ssrc's frames for an IDR
	out     media.VideoSwitch       // to SendVideoTo's sink

	mu sync.Mutex
	// report is what we last told the peer about its video (meowcaller's VideoReport); nil in
	// a group call, also one a 1:1 call turned into: its cameras get no picture lines.
	report func() (rtp.RtcpReceptionReport, bool)
	rx     media.VideoRxStats // since the previous take; its RTPOrientation is held (hold)
	named  time.Time          // when a frame last named an orientation
	ssrc   uint32             // the last frame's; 0 before the first
	due    *time.Timer        // expect's; nil before the first
	pic    picture            // logPicture's
}

// noPicture is how long a camera that was turned on may show nothing before the log says so:
// above the wait for a phone's periodic key frame.
const noPicture = 6 * time.Second

// pictureEvery is how often the log says how a 1:1 call's picture comes in, while it does.
const pictureEvery = 10 * time.Second

// picture is what those lines are about: the size, and the frames and their bytes after the
// one at since.
type picture struct {
	w, h          int // the last frame's with a size; 0 before the first
	since         time.Time
	frames, bytes int
}

// logPicture logs a new size of a 1:1 call's picture, the first one too (was 0x0), and every
// pictureEvery how f and the frames before it came in and what we reported about them. gap is
// the time since the frame before f; after a camera's pause the counting starts again. c.mu
// must be held.
func (c *camera) logPicture(f media.VideoFrame, gap time.Duration) {
	p := &c.pic
	if w, h, ok := f.Size(); ok && (w != p.w || h != p.h) {
		c.log.Info().Str("size", fmt.Sprintf("%dx%d", w, h)).Str("was", fmt.Sprintf("%dx%d", p.w, p.h)).
			Msg("whatsapp video size")
		p.w, p.h = w, h
	}
	if p.since.IsZero() || gap >= media.CameraIdle {
		p.since, p.frames, p.bytes = f.At, 0, 0
		return
	}
	p.frames++
	p.bytes += len(f.AU)
	took := f.At.Sub(p.since)
	if took < pictureEvery {
		return
	}
	e := c.log.Info().Float64("fps", math.Round(float64(p.frames)/took.Seconds()*10)/10).
		Int("kbps", int(math.Round(float64(p.bytes)*8/1000/took.Seconds())))
	if r, ok := c.report(); ok {
		e.Uint32("reported_kbps", r.ReceiveRateBps/1000).
			Float64("reported_loss", math.Round(float64(r.FractionLost)/256*1000)/1000)
	}
	e.Msg("whatsapp video received")
	p.since, p.frames, p.bytes = f.At, 0, 0
}

func newCamera(request func(ssrc uint32) error, log zerolog.Logger) *camera {
	return &camera{log: log, request: request,
		rx: media.VideoRxStats{RTPOrientation: -1, StanzaOrientation: -1, LastRaw: -1, Orientation: -1}}
}

// SendVideoTo makes sink the destination of the camera's video from the next frame on;
// nil = drop (bridge.VideoSource). After a 1:1 call turned into a group call (m8-plan D59)
// it only drops: the switch is sealed.
func (c *camera) SendVideoTo(sink media.VideoSink) { c.out.Set(sink) }

// RequestKeyframe asks the phone for an IDR: meowcaller sends a PLI with the next video
// packet (throttled to one per 300 ms). It never blocks; SDK goroutines call it.
func (c *camera) RequestKeyframe() {
	c.mu.Lock()
	ssrc := c.ssrc
	c.mu.Unlock()
	if err := c.request(ssrc); err != nil {
		c.log.Debug().Err(err).Msg("keyframe request not passed on")
		return
	}
	c.mu.Lock()
	c.rx.KeyframeRequests++
	c.mu.Unlock()
}

// take returns the counters since the previous take (media.VideoRxStats.Kept).
func (c *camera) take() media.VideoRxStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	rx := c.rx
	c.rx = rx.Kept()
	return rx
}

// frame takes one of the camera's access units (owned by us) at now: it counts, logs the
// start, each change of orientation and a 1:1 call's picture lines, and passes the frame on. Nothing here blocks.
func (c *camera) frame(now time.Time, f meowcaller.ParticipantVideoFrame) {
	vf := media.VideoFrame{AU: f.AccessUnit, RTPTime: f.RTPTimestamp, At: now}
	c.mu.Lock()
	c.ssrc = f.SSRC
	s := &c.rx
	first := s.First.IsZero()
	if f.Orientation >= 0 {
		s.RTPOrientation, c.named = f.Orientation, now
	}
	o := orientation(s.RTPOrientation, s.StanzaOrientation)
	turned := !first && o != s.Orientation
	vf.Orientation = o
	gap := now.Sub(s.Last)
	s.Count(vf)
	held, stanza := s.RTPOrientation, s.StanzaOrientation
	if c.report != nil {
		c.logPicture(vf, gap)
	}
	c.mu.Unlock()

	if first {
		c.log.Info().Uint32("ssrc", f.SSRC).Bool("key", vf.Key()).Int("orientation", o).Msg("whatsapp video started")
	} else if turned {
		c.log.Info().Int("orientation", o).Int("rtp", held).Int("stanza", stanza).
			Msg("whatsapp video orientation")
	}
	// Under the switch's lock: the sink sees no frame after escalated's Seal.
	c.out.WriteVideo(vf)
}

// turnLead is how much earlier than its stanza a turn of the phone may show in the packets:
// 50 to 140 ms in the calls measured.
const turnLead = 300 * time.Millisecond

// hold is how long a packet's orientation lasts for the frames after it that name none, as
// some phones leave it out of some, and in a group call of three all do: until the stanzas
// name another one, unless the packets were just ahead of the stanza. The same one again
// changes nothing: only the packets tell a rear camera (3 upright) from a front one (1).
// c.mu must be held.
func (c *camera) hold(now time.Time, stanza int) {
	if stanza != c.rx.StanzaOrientation && now.Sub(c.named) > turnLead {
		c.rx.RTPOrientation = -1
	}
	c.rx.StanzaOrientation = stanza
}

// state takes a stanza about the camera at now: its orientation, and whether it is on, which the
// sink learns before any later frame: ahead of the IDR that follows a camera-on.
func (c *camera) state(now time.Time, s meowcaller.VideoState) {
	on, known := peerCameraOn(s.Raw)
	c.mu.Lock()
	c.rx.States++
	c.rx.LastRaw = s.Raw
	if s.Orientation >= 0 { // -1: this stanza carries none; keep the last real value
		c.hold(now, s.Orientation)
	}
	if known && !on {
		c.rx.CameraOff = true
		c.expectNone()
	}
	c.mu.Unlock()
	if known {
		c.out.SetVideoActive(on)
	}
}

// turn makes orientation the only one known for the frames from now on, the stanza's of the
// device that films; -1: none is.
func (c *camera) turn(orientation int) {
	c.mu.Lock()
	c.rx.RTPOrientation, c.rx.StanzaOrientation = -1, orientation
	c.mu.Unlock()
}

// left turns the camera off when its person leaves the call: nobody else says so, and the last
// picture would stand still for media.CameraIdle. They may come back with the other camera.
func (c *camera) left() {
	c.mu.Lock()
	c.rx.CameraOff, c.rx.RTPOrientation = true, -1
	c.expectNone()
	c.mu.Unlock()
	c.out.SetVideoActive(false)
}

// expect warns if the camera shows no frame within d.
func (c *camera) expect(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expectNone()
	before := c.rx.Last
	c.due = time.AfterFunc(d, func() {
		c.mu.Lock()
		none := c.rx.Last.Equal(before)
		c.mu.Unlock()
		if none {
			c.log.Warn().Float64("after_s", d.Seconds()).Msg("a camera is on but no picture of it arrives")
		}
	})
}

// expectNone ends an expect; c.mu must be held.
func (c *camera) expectNone() {
	if c.due != nil {
		c.due.Stop()
	}
}

// end is the call's end: nothing is expected any more.
func (c *camera) end() {
	c.mu.Lock()
	c.expectNone()
	c.mu.Unlock()
}

// SendVideoTo is where the peer's camera goes (bridge.VideoSource). A group portal's call
// has none of its own: its people's cameras go to their tiles (Person), and the call's own
// tile is audio only (m8b-plan, question 6).
func (l *Leg) SendVideoTo(sink media.VideoSink) {
	if l.people == nil {
		l.cam.SendVideoTo(sink)
	}
}

// RequestKeyframe asks the peer whose camera SendVideoTo shows for an IDR.
func (l *Leg) RequestKeyframe() {
	if l.people == nil {
		l.cam.RequestKeyframe()
	}
}

// VideoStats returns the video counters since the previous call, received (a group call's
// people's together) and sent; of rx the times, the last values, VideoCall and Upgrades
// are kept (media.VideoRxStats.Kept). One taker per Leg.
func (l *Leg) VideoStats() (rx media.VideoRxStats, tx media.VideoTxStats) {
	rx = l.cam.take()
	if l.group {
		l.people.addVideo(&rx)
	}
	l.smu.Lock()
	tx = l.snd.take()
	l.smu.Unlock()
	return rx, tx
}

// videoFrame is meowcaller's OnParticipantVideoFrame, on its media loop, for each access
// unit.
func (l *Leg) videoFrame(now time.Time, f meowcaller.ParticipantVideoFrame) {
	if l.group {
		l.people.video(now, f)
		return
	}
	l.cam.frame(now, f)
}

// turns maps WhatsApp's per-packet orientation value (0-3) to media.VideoFrame.Orientation's
// clockwise quarter turns. docs/m6.md block 1b (m6-plan §14.2) measured it: an upright
// phone sends 1 and its frames need a counter-clockwise turn, landscape left sends 0 and
// needs none, landscape right sends 2 and needs a half turn; 3 (upside down) follows.
// pkg/rotate's filters follow from the meaning and never change.
var turns = [4]int{0, 3, 2, 1}

// stanzaRTP converts the stanza's device_orientation to the per-packet scale, as block 1b
// measured it: upright 1, landscape left 2, landscape right 4. Unmeasured values are
// missing, and orientation reads them as unknown.
var stanzaRTP = map[int]int{1: 1, 2: 0, 4: 2}

// orientation is the Leg's best value for a frame (m6-plan F22), in quarter turns: the
// per-packet RTP value when one is known (hold), else the last stanza's
// device_orientation, else -1 (also for a value outside 0-3 or a stanza value block 1b
// did not see). The one place that converts WhatsApp's values (V2).
func orientation(rtp, stanza int) int {
	v := rtp
	if v < 0 {
		var ok bool
		if v, ok = stanzaRTP[stanza]; !ok {
			return -1
		}
	}
	if v >= len(turns) {
		return -1
	}
	return turns[v]
}

// videoState is meowcaller's OnVideoState, on whatsmeow's event goroutine, for each
// <video> state stanza of the peer: it hands the state to our camera's sender (D30's rows
// for the phone's states), passes it on to their camera and queues the acceptance of a
// switch to video. It sends nothing itself. In a group call it is about the sender's camera
// alone (people.state): no one member decides about ours for all (m8b-plan 4.1).
func (l *Leg) videoState(s meowcaller.VideoState) {
	ev := l.log.Info().Bool("active", s.Active).Bool("upgrade", s.Upgrade).Int("orientation", s.Orientation).
		Int("raw", s.Raw)
	if l.group {
		ev.Int("person", l.people.state(l.clk.Now(), s)).Msg("whatsapp peer video state")
		return
	}
	ev.Msg("whatsapp peer video state")
	if l.inGroupCall() { // turned into one: no video either way (escalated)
		return
	}
	// First our camera's sender: a source that turns its camera on at the peer's
	// camera-on (wa-test's probe) must find the peer's switch pending, so that its frames
	// wait for the accept and never ask for a switch of ours (D30's order trap).
	now := l.clk.Now()
	l.sendEvent(func(sn *sender) step { return sn.peerState(now, s.Raw) })
	l.cam.state(now, s)
	if s.Upgrade {
		l.stanzas.add(func() { l.acceptUpgrade(l.clk.Now()) })
	}
}

// peerCameraOn is what a state stanza from the peer says about its camera (D17): off for
// 0 (disabled) and 6 (stopped); on for 1 (enabled), 3 and 11 (its switch to video, which
// after a 6 may come instead of a 1) and 4 (it accepted video); known false for the rest
// (5 reject, 8 cancel). meowcaller's Active alone is false for 3, 4 and 11.
func peerCameraOn(raw int) (on, known bool) {
	switch raw {
	case signaling.VideoStateDisabled, signaling.VideoStateStopped:
		return false, true
	case signaling.VideoStateEnabled, signaling.VideoStateUpgradeRequest, signaling.VideoStateUpgradeRequestV2,
		signaling.VideoStateUpgradeAccept:
		return true, true
	}
	return false, false
}

// acceptUpgrade takes the peer's switch from voice to video (at now, on the stanza
// goroutine); then our camera follows its source (D30). A call that turned into a group
// call since the stanza takes none (m8-plan D59).
func (l *Leg) acceptUpgrade(now time.Time) {
	l.smu.Lock()
	grouped := l.snd.grouped
	l.smu.Unlock()
	if grouped {
		l.log.Info().Msg("not accepting a switch to video: the call is a group call")
		return
	}
	if err := l.call.AcceptVideo(); err != nil {
		l.log.Error().Err(err).Msg("accepting the peer's switch to video failed")
		l.sendEvent(func(s *sender) step { return s.acceptFailed() })
		return
	}
	l.cam.mu.Lock()
	l.cam.rx.Upgrades++
	l.cam.mu.Unlock()
	l.markVideoOn(now)
	l.log.Info().Msg("accepted the peer's switch to video")
	l.sendEvent(func(s *sender) step { return s.accepted(now) })
}

// markVideoOn marks the peer's video as able to start at now (the verdict's start), once.
func (l *Leg) markVideoOn(now time.Time) {
	l.cam.mu.Lock()
	if l.cam.rx.VideoOn.IsZero() {
		l.cam.rx.VideoOn = now
	}
	l.cam.mu.Unlock()
}

// queue runs the Leg's work in order until the call is done: our video stanzas
// (AcceptVideo, SetVideoEnabled, StopVideo; D18), which meowcaller sends synchronously
// while the callbacks that ask for them must not block or race each other, and our
// frames (SendVideoWithDuration), which the source's goroutine must not wait for. add
// never blocks. A goroutine runs only while work is queued, so a Leg whose call never
// reports its end (an unanswered call the bridge left, whose terminate never comes)
// keeps none.
type queue struct {
	done <-chan struct{} // the call's end: nothing left to send

	mu      sync.Mutex
	todo    []func()
	running bool // a drain goroutine owns todo's head
}

func (q *queue) add(f func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.todo = append(q.todo, f)
	if !q.running {
		q.running = true
		go q.drain()
	}
}

// len is how much work waits, not counting the one running.
func (q *queue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.todo)
}

// drain runs the queued work one after the other and ends when none is left; one drain
// runs at a time, so the order holds.
func (q *queue) drain() {
	for {
		q.mu.Lock()
		select {
		case <-q.done:
			q.todo = nil
		default:
		}
		if len(q.todo) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		f := q.todo[0]
		q.todo = q.todo[1:]
		q.mu.Unlock()
		f()
	}
}

// busy reports whether a drain goroutine runs (tests).
func (q *queue) busy() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.running
}
