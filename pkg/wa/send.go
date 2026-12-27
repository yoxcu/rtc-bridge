package wa

import (
	"fmt"
	"time"

	"github.com/purpshell/meowcaller/signaling"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The Leg's send half (m7-plan D27, D29, D30, D31): our camera toward WhatsApp. A source
// (the bridge's Matrix camera, wa-test's clip) writes H.264 access units and its camera
// state into VideoIn's sink. The Leg alone decides what WhatsApp is told about our camera
// and which frames meowcaller gets: it drops what meowcaller would drop (before the
// answer, our camera off, our camera-on or our switch to video still on its way, waiting
// for an IDR), so a handed frame is a packetized one, but for the frames that a pause or a
// congested relay costs and those still queued when an off or such a loss overtakes them
// (handed). meowcaller's own camera-on
// (it answers any phone 4 with our 1) is corrected, never trusted (M4). In a voice call
// our camera asks the phone to switch to video (our 11, D31); the phone answers it by
// itself with its 4 (docs/m7.md block 1d), and from then on the call is video for us.

const (
	// sendIdle without a frame, while our camera is announced on, announces it off (D29):
	// a source that died without saying so, a paused layer, an answer with the camera off
	// (D40). Above a browser's frame gaps under load; not pkg/lk's cameraIdle, whose reason
	// (WhatsApp's IDR interval) does not hold for our own encoder.
	sendIdle = 5 * time.Second
	// keyframeRetry spaces the Leg's repeated requests while it waits for an IDR and P
	// frames keep coming, as pkg/lk's camera does, and its retries of a failed 1 (an
	// outage of whatsmeow's connection fails each at once).
	keyframeRetry = 500 * time.Millisecond
	// sendQueue frames wait between the source's goroutine and the writer; a full queue
	// drops (V3: SendVideoWithDuration does not block on the network, so it fills only
	// if our own goroutine stalls, D41).
	sendQueue = 8
	// heldLimit is how long our camera may be on without reaching WhatsApp before the log
	// says why: above every wait of a call that works.
	heldLimit = 3 * time.Second
)

// D27's durations for SendVideoWithDuration, which sets the RTP step after the frame.
const (
	// nominalStep is the first frame's after a start, a turn-on or a drop, and after a
	// discontinuity: RTP time collapses a pause into one step.
	nominalStep = time.Second / 20
	minStep     = time.Second / 60 // a 30 fps stream's jitter stays unclamped
	maxStep     = 200 * time.Millisecond
)

// duration is D27's step for a frame whose RTP time is ticks after the previous handed
// frame's: the delta, raised to minStep, or nominalStep above maxStep (a pause, or a
// backwards jump, which wraps). Never 0, after which meowcaller steps 1/30 s.
func duration(ticks uint32) time.Duration {
	d := time.Duration(ticks) * time.Second / media.VideoClockRate
	switch {
	case d > maxStep:
		return nominalStep
	case d < minStep:
		return minStep
	}
	return d
}

// announcement is what we told WhatsApp about our camera (D29's announced).
type announcement int

const (
	announcedNone announcement = iota // nothing yet: before the answer, or a voice call
	announcedOn                       // the video offer, our video dial, our 1, or our 11 (D31)
	announcedOff                      // our 6, or the 6 AcceptVideo sends before its 4
	turningOn                         // our 1 is queued: frames are dropped until it returned
)

// cameraStanza is one of our camera stanzas; the Leg sends it on its stanza queue.
type cameraStanza int

const (
	noStanza      cameraStanza = iota
	stanzaOn                   // SetVideoEnabled(true): state 1
	stanzaOff                  // StopVideo: state 6, never 0 for an off (0 turns the call to voice, B1)
	stanzaMute                 // SetVideoEnabled(false): state 0, for a call that takes no video (RefuseVideo)
	stanzaUpgrade              // StartVideo: state 11, our switch to video in a voice call (D31)
)

// state is the stanza's video state.
func (s cameraStanza) state() int {
	return [...]int{stanzaOn: signaling.VideoStateEnabled, stanzaOff: signaling.VideoStateStopped,
		stanzaMute: signaling.VideoStateDisabled, stanzaUpgrade: signaling.VideoStateUpgradeRequestV2}[s]
}

// step is what one sender event asks the Leg to do.
type step struct {
	hand      bool          // hand the frame to meowcaller ...
	d         time.Duration // ... with this duration (D27)
	stanza    cameraStanza  // queue it
	why       string        // the stanza's reason, for its log line
	request   bool          // call VideoIn's requestKeyframe
	arm, stop bool          // (re)start the idle timer at sendIdle, or stop it
	info      string        // an Info line: our camera does not reach WhatsApp, the answer to our 11
}

// sender is the state of the Leg's send half (D29, D30), a pure type: the Leg calls it
// under smu with the time and does what it returns. Its initial state: not open, the
// latch clear, nothing announced, no IDR wanted, no timer.
type sender struct {
	idle time.Duration // sendIdle; tests shorten it

	ready, answered bool // meowcaller's OnReady; our answer or the callee's accept: open = both
	refused         bool // RefuseVideo: the call never becomes video for us
	// grouped: a group voice call, or a 1:1 call that turned into a group call (m8-plan
	// D59): it never becomes video for us and never gets our 0, which would turn the
	// members' call to voice [I], also when refused. A group call we dialled as video is
	// not grouped: it sends our camera as a 1:1 video call does (m8b-plan 4.1).
	// videoCall: the call was video at its media start and no 0 of ours made it voice, so
	// the call announces our camera on at open, which grouped answers with our 6.
	grouped, videoCall bool
	// video: the call is video for us (the offer had video, we dialled video, we accepted
	// the phone's switch, the phone's 4 or 1 answered our 11); cleared by the phone's 0.
	// Never meowcaller's IsVideo, which flips with either side's camera.
	video bool
	// asked: our 11 (D31) is queued or out and the phone has not answered it (its 4, 1, 5
	// or 8) nor sent its 0; a failed 11 clears it, and the escalation to a group call; our
	// 6 does not (the phone answers by itself, docs/m7.md block 1d, also after our 6).
	// Meanwhile frames are gated and no
	// second 11 goes out: an 11 into a call the phone already made video is untested.
	asked bool
	// peerUpgrade: the phone's own switch to video (its 3 or 11) waits for our
	// AcceptVideo; meanwhile our camera sends no 11 of ours (D30's order trap) and its
	// frames are gated. Cleared by the accept, a failed one and the phone's 5 or 8 (it
	// cancelled its switch, and meowcaller drops it).
	peerUpgrade bool
	// noUpgrade: the phone declined our 11 (its 5 or 8) or turned the call to voice (its
	// 0): no 11 again until the latch is set (and cleared).
	noUpgrade   bool
	latch       bool      // SetVideoActive(false), until SetVideoActive(true)
	lastFrame   time.Time // the last frame written, handed or not (live); zero = none yet
	announced   announcement
	needIDR     bool      // the mirror of meowcaller's key-frame wait: frames before an IDR are dropped
	lastRequest time.Time // the last request to the source; zero = none yet
	waitFrom    time.Time // the first request of the current wait while announced on; zero = none
	onFailed    time.Time // our last 1 or 11 that failed: a frame keyframeRetry later tries again; zero = none
	prevRTP     uint32    // the previous handed frame's RTP time ...
	prevHanded  bool      // ... if the previous frame was handed: the next duration is the delta
	held        string    // why our camera's frames do not reach WhatsApp now; "" = they do, or it is off
	heldFrom    time.Time // since when; zero = logged
	voiceLogged bool
	errLogged   bool               // a frame meowcaller refused
	onLogged    bool               // a failed 1 or 11
	st          media.VideoTxStats // since the previous take
}

func (s *sender) open() bool { return s.ready && s.answered }

// live: the source's camera is on at now: not latched and a frame within idle, also a
// frame the Leg dropped.
func (s *sender) live(now time.Time) bool {
	return !s.latch && !s.lastFrame.IsZero() && now.Sub(s.lastFrame) < s.idle
}

// on: we told WhatsApp our camera is on (also by our 11), or our 1 is on its way.
func (s *sender) on() bool { return s.announced == announcedOn || s.announced == turningOn }

// refuse is RefuseVideo: the call takes no video (D21's voice).
func (s *sender) refuse() { s.refused, s.video = true, false }

// escalated is the call turning into a group call (m8-plan D59): it takes no video for
// us from now on, and a camera we announced on is announced off (6, as any off), now or,
// before open, at open; the idle timer stops. An 11 of ours still out is forgotten.
// No 0 follows from here on (grouped).
func (s *sender) escalated() step {
	s.grouped, s.video, s.asked = true, false, false
	st := s.off("group_call")
	st.stop = true
	return st
}

// mediaReady is meowcaller's OnReady; offerVideo: the call was video when wired. A video
// call that takes no video gets our 0 now, also before the answer (B7), unless it turned
// into a group call (its 6 comes at open).
func (s *sender) mediaReady(offerVideo bool) step {
	s.ready, s.videoCall = true, offerVideo
	if s.refused && offerVideo && !s.grouped {
		s.videoCall = false
		return step{stanza: stanzaMute, why: "refused"}
	}
	return s.opened()
}

// answer is our answer (inbound) or the callee's accept (outbound).
func (s *sender) answer() step {
	if s.answered {
		return step{}
	}
	s.answered = true
	return s.opened()
}

// opened runs at both of open's events; it acts at the second. In a video call our
// camera is announced on by the call itself: no stanza, unless an off arrived before
// (then 6), and meowcaller waits for an IDR (its sender starts that way). A video call
// that turned into a group call before gets our 6.
func (s *sender) opened() step {
	switch {
	case !s.open():
		return step{}
	case s.grouped:
		if s.videoCall && s.announced == announcedNone {
			s.announced = announcedOn
			return s.off("group_call")
		}
		return step{}
	case !s.video:
		return step{}
	}
	s.needIDR = true
	if s.announced == announcedNone {
		s.announced = announcedOn
	}
	if s.latch {
		return s.off("camera_off")
	}
	return step{arm: true}
}

// off announces our camera off, if we said it is on.
func (s *sender) off(why string) step {
	if !s.on() {
		return step{}
	}
	s.announced = announcedOff
	s.waitFrom = time.Time{}
	return step{stanza: stanzaOff, why: why}
}

// frame is one frame of the source at now (key: an IDR; rtp: its RTP time); full: the
// writer's queue is full. D30's frame rows.
func (s *sender) frame(now time.Time, key bool, rtp uint32, full bool) step {
	s.st.Frames++
	s.lastFrame = now
	st := step{arm: s.open() && s.video && !s.latch}
	retry := now.Sub(s.onFailed) < keyframeRetry // after a failed 1 or 11
	var dropped *int
	held := "" // why, if it is not as it should be
	switch {
	case !s.open():
		dropped = &s.st.DroppedBeforeAnswer
		if s.answered {
			held = "no audio of the call has arrived yet"
		}
	case s.latch:
		dropped = &s.st.DroppedOff
	case !s.video && (s.refused || s.noUpgrade || s.grouped): // D21's voice, a declined 11, the phone's 0, a group call
		// After the phone's 0 meowcaller's sender runs on: a return to video needs an IDR.
		dropped = &s.st.DroppedVoice
		s.needIDR = true
		if !s.voiceLogged {
			st.info, s.voiceLogged = "our camera is on in a voice call: not sent", true
		}
	case s.asked || s.peerUpgrade || !s.video && retry: // our 11 or the phone's switch waits; glare: the phone's 1 opens it
		dropped = &s.st.DroppedGated
	case !s.video: // D31: our switch to video; the phone's 4 or 1 opens meowcaller's sender
		s.announced, s.asked = announcedOn, true
		st.stanza, st.why = stanzaUpgrade, "frame"
		dropped = &s.st.DroppedGated
	case s.announced == announcedOff && retry:
		dropped = &s.st.DroppedGated
	case s.announced == announcedOff: // the turn-on: our 1, then one IDR asked for after it
		s.announced = turningOn
		st.stanza, st.why = stanzaOn, "frame"
		dropped = &s.st.DroppedGated
	case s.announced == turningOn:
		dropped = &s.st.DroppedGated
	case s.needIDR && !key:
		dropped, held = &s.st.DroppedWaitIDR, "it needs a key frame of its source"
		st.request = now.Sub(s.lastRequest) >= keyframeRetry
		if st.request {
			s.ask(now)
		}
	case full: // the P frames after it would reference a frame the phone never got
		dropped, held = &s.st.DroppedQueue, "the queue to WhatsApp is full"
		s.needIDR = true
		st.request = true
		s.ask(now)
	}
	if dropped == &s.st.DroppedGated {
		held = "WhatsApp was not told yet that it is on"
	}
	if s.stuck(now, held) {
		st.info = "our camera does not reach WhatsApp: " + held
	}
	if dropped != nil {
		*dropped++
		s.prevHanded = false
		return st
	}
	st.hand, st.d = true, nominalStep
	if s.prevHanded {
		st.d = duration(rtp - s.prevRTP)
	}
	s.prevRTP, s.prevHanded = rtp, true
	if key {
		s.needIDR = false
		if !s.waitFrom.IsZero() {
			s.st.MaxKeyframeWait = max(s.st.MaxKeyframeWait, now.Sub(s.waitFrom))
			s.waitFrom = time.Time{}
		}
	}
	return st
}

// stuck notes why a frame at now does not reach WhatsApp ("": it does, or our camera is off)
// and reports, once, that the same reason has held for heldLimit.
func (s *sender) stuck(now time.Time, why string) bool {
	if why != s.held {
		s.held, s.heldFrom = why, now
	}
	if why == "" || s.heldFrom.IsZero() || now.Sub(s.heldFrom) < heldLimit {
		return false
	}
	s.heldFrom = time.Time{}
	return true
}

// handed is meowcaller's answer to a handed frame; it reports whether to log the error
// (once per call). waits: meowcaller waits for an IDR after it, so it dropped the frame: one
// that goes out is an IDR or needs none.
func (s *sender) handed(key bool, err error, waits bool) (logErr bool) {
	switch {
	case err != nil:
		s.st.Errors++
		logErr, s.errLogged = !s.errLogged, true
		return logErr
	case waits:
		s.st.DroppedSender++
		return false
	}
	s.st.Taken++
	if key {
		s.st.IDRs++
	}
	return false
}

// ask notes a request of the Leg's own at now.
func (s *sender) ask(now time.Time) {
	s.st.OwnRequests++
	s.requested(now)
}

// requested notes a request to the source at now.
func (s *sender) requested(now time.Time) {
	s.lastRequest = now
	if s.announced == announcedOn && s.waitFrom.IsZero() {
		s.waitFrom = now
	}
}

// peerKeyframe is meowcaller's OnVideoKeyframeRequest: a phone's PLI/FIR, someone who joined
// a group call, or its own after the phone's 4 or a loss of ours. held: meowcaller drops our
// video until the IDR, and so do we; else it goes on until then, as the others decode it (D85).
func (s *sender) peerKeyframe(now time.Time, held bool) step {
	s.st.KeyframeRequests++
	s.needIDR = s.needIDR || held
	s.requested(now)
	return step{request: true}
}

// setActive is the source's SetVideoActive: false latches and announces our camera off
// (never 0); true only clears the latch, and the next frame decides (M5).
func (s *sender) setActive(on bool) step {
	if on {
		s.latch = false
		return step{}
	}
	s.latch, s.noUpgrade = true, false
	st := s.off("camera_off")
	st.stop = true
	return st
}

// idleFired is the idle timer at now: no frame for idle announces our camera off.
func (s *sender) idleFired(now time.Time) step {
	if !s.video || s.live(now) { // a frame that came meanwhile restarted the timer
		return step{}
	}
	return s.off("idle")
}

// sent is the Leg's stanza st, returned at now with meowcaller's err; it reports whether
// to log the error. After our 1, meowcaller waits for an IDR and fires no keyframe
// callback: the Leg asks itself. After our 11 it waits for the phone's 4 or 1, whose
// keyframe callback asks. A failed 1 or 11 leaves our camera off (meowcaller turns it off
// again); a frame keyframeRetry later tries again, and only the first failure of a call
// is logged (M6).
func (s *sender) sent(now time.Time, st cameraStanza, err error) (next step, logErr bool) {
	switch {
	case err != nil:
	case st == stanzaOn:
		s.st.CameraOn++
	case st == stanzaUpgrade:
		s.st.CameraUpgradeSent++
	default:
		s.st.CameraOff++
	}
	if !(st == stanzaOn && s.announced == turningOn || st == stanzaUpgrade && s.asked && err != nil) {
		return step{}, err != nil // an off was queued after it; our 11 went out (the phone's answer opens our sender)
	}
	if err != nil {
		s.announced, s.asked, s.onFailed = announcedOff, false, now
		logErr, s.onLogged = !s.onLogged, true
		return step{}, logErr
	}
	s.announced = announcedOn
	s.needIDR = true
	s.ask(now)
	return step{request: true}, false
}

// accepted is our AcceptVideo of the phone's switch, at now. AcceptVideo sent 6 before
// its 4 unless our camera was on for meowcaller; so the camera is announced off, and a
// live camera turns on at once. With our 11 out (glare) meowcaller still gates our
// sender, until the phone's 1; after our 6 it does not, and the call is video now: our 11
// waits for nothing. In a call that turned into a group call meanwhile (the Leg queued
// the AcceptVideo before) it stays off, with no 0.
func (s *sender) accepted(now time.Time) step {
	s.peerUpgrade = false
	s.asked = s.asked && s.on()
	switch {
	case s.grouped:
		if !s.on() {
			s.announced = announcedOff
		}
		return step{}
	case s.refused:
		return step{stanza: stanzaMute, why: "refused"}
	}
	s.video = true
	if !s.on() {
		s.announced = announcedOff
	}
	if s.announced != announcedOff || !s.open() || !s.live(now) {
		return step{}
	}
	s.announced = turningOn
	return step{stanza: stanzaOn, why: "accepted", arm: true}
}

// acceptFailed is our AcceptVideo of the phone's switch, failed (the phone cancelled it
// first and meowcaller dropped it, or the stanza failed): the next
// frame decides again.
func (s *sender) acceptFailed() step {
	s.peerUpgrade = false
	return step{}
}

// peerState is one of the phone's video states at now, in a 1:1 call only (Leg.videoState).
// On its 4 meowcaller has just sent our 1 and enabled our sender (and fired the keyframe
// callback before this, so the IDR wait starts here): a live camera in a video call takes
// it, a call that takes no video gets our 0 (as accepted), anything else our 6 again. Its 4
// or 1 to our 11 makes the call video for us (meowcaller opened our sender as above, D31),
// also after our 6. Its 5 or 8 declines our 11 (meowcaller closed our sender) and cancels
// its own switch. Its 3 or 11 is its own switch, which waits for our AcceptVideo. Its 0 [U,
// block 1e] makes the call voice for us: frames are dropped from now on, no stanza.
func (s *sender) peerState(now time.Time, raw int) step {
	switch raw {
	case signaling.VideoStateUpgradeAccept, signaling.VideoStateEnabled:
		if s.asked {
			return s.upgraded(now, raw)
		}
	case signaling.VideoStateUpgradeReject, signaling.VideoStateUpgradeCancel:
		s.peerUpgrade = false // meowcaller drops the phone's own switch too
		if s.asked {
			s.announced, s.asked, s.noUpgrade = announcedOff, false, true
			s.st.CameraUpgradeDeclined++
			return step{info: "the contact declined our switch to video"}
		}
	case signaling.VideoStateUpgradeRequest, signaling.VideoStateUpgradeRequestV2:
		s.peerUpgrade = !s.video
	}
	switch raw {
	case signaling.VideoStateUpgradeAccept:
		if s.on() {
			return step{}
		}
		if s.video && s.open() && s.live(now) {
			s.announced = announcedOn
			if s.needIDR {
				s.waitFrom = now
			}
			return step{arm: true}
		}
		if s.refused {
			return step{stanza: stanzaMute, why: "refused"}
		}
		s.announced = announcedOn // meowcaller's 1
		return s.off("phone_4")
	case signaling.VideoStateDisabled:
		s.video, s.asked, s.noUpgrade = false, false, true
	}
	return step{}
}

// upgraded is the phone's 4 or 1 (raw) to our 11, at now: the call is video for us.
// Without our 6 since the 11 meowcaller opened our sender (the 4 with its 1): a live
// camera takes it, one that is no longer live gets our 6. After our 6 (out or still
// queued) our camera stays off: a live one turns on at its next frame (our 1, behind
// the 6), and the 4's 1 of meowcaller gets our 6 again.
func (s *sender) upgraded(now time.Time, raw int) step {
	s.video, s.asked = true, false
	s.st.CameraUpgradeAccepted++
	var st step
	switch live := s.live(now); {
	case s.announced == announcedOn && live:
		if s.needIDR {
			s.waitFrom = now
		}
		st.arm = true
	case s.announced == announcedOn || raw == signaling.VideoStateUpgradeAccept && !live:
		s.announced = announcedOn // also meowcaller's 1 after our 6
		st = s.off(fmt.Sprintf("phone_%d", raw))
	}
	st.info = "the contact accepted our switch to video"
	return st
}

// take returns the counters since the previous take and resets them.
func (s *sender) take() media.VideoTxStats {
	st := s.st
	s.st = media.VideoTxStats{}
	return st
}

// VideoIn is where our camera's frames for WhatsApp are written (bridge.VideoTarget):
// Annex-B access units, each IDR with its SPS and PPS, and the source's camera state.
// requestKeyframe asks the source for an IDR on its next frame; it may be called from
// inside the sink's WriteVideo, on the source's goroutine, so it must not block or take
// a lock the source holds while it writes. The sink never blocks: a writer goroutine
// hands the frames to meowcaller, and runs only while frames wait.
func (l *Leg) VideoIn(requestKeyframe func()) media.VideoSink {
	l.smu.Lock()
	l.request = requestKeyframe
	l.smu.Unlock()
	return sendSink{l}
}

// sendSink is VideoIn's sink.
type sendSink struct{ l *Leg }

func (s sendSink) WriteVideo(f media.VideoFrame) { s.l.writeVideo(s.l.clk.Now(), f) }

func (s sendSink) SetVideoActive(on bool) {
	s.l.sendEvent(func(sn *sender) step { return sn.setActive(on) })
}

// writeVideo is one of our frames at now: queued for the writer or dropped, as the
// sender decides.
func (l *Leg) writeVideo(now time.Time, f media.VideoFrame) {
	key := media.KeyFrame(f.AU)
	l.sendEvent(func(s *sender) step {
		st := s.frame(now, key, f.RTPTime, l.out.len() >= sendQueue)
		if st.hand {
			l.out.add(func() { l.hand(f.AU, key, st.d) })
		}
		return st
	})
}

// hand gives one frame to meowcaller, on the writer goroutine. meowcaller may call
// peerKeyframe inside it (it dropped the frame, as the relay is congested), so without smu.
func (l *Leg) hand(au []byte, key bool, d time.Duration) {
	err := l.call.SendVideoWithDuration(au, d)
	waits := l.call.VideoWaitsForKeyframe()
	l.smu.Lock()
	logErr := l.snd.handed(key, err, waits)
	l.smu.Unlock()
	if logErr { // a frame rate of them otherwise; the count is in VideoTxStats
		l.log.Warn().Err(err).Msg("sending our video frame failed")
	}
}

// peerKeyframe is meowcaller's OnVideoKeyframeRequest, on its media goroutine or
// whatsmeow's: it only sets the sender's flag and asks the source.
func (l *Leg) peerKeyframe(now time.Time) {
	held := l.call.VideoWaitsForKeyframe()
	l.sendEvent(func(s *sender) step { return s.peerKeyframe(now, held) })
}

// idleFired is the idle timer's function.
func (l *Leg) idleFired() {
	now := l.clk.Now()
	l.sendEvent(func(s *sender) step { return s.idleFired(now) })
}

// sendEvent runs one sender event under smu and does what it asks. The timer and the
// queues are handled under the lock too, so each queue keeps the order of the
// decisions; the request comes after it. The two queues drain apart: an off can overtake
// frames queued before it (at most sendQueue, when the writer stalls), as a loss of ours
// can; meowcaller drops those (DroppedSender). Once
// the call is done the timer is not armed again (finish stops it).
func (l *Leg) sendEvent(ev func(s *sender) step) {
	l.smu.Lock()
	st := ev(&l.snd)
	switch {
	case st.stop:
		if l.idle != nil {
			l.idle.Stop()
		}
	case st.arm && !closed(l.done):
		if l.idle == nil {
			l.idle = time.AfterFunc(l.snd.idle, l.idleFired)
		} else {
			l.idle.Reset(l.snd.idle)
		}
	}
	if st.stanza != noStanza {
		l.stanzas.add(func() { l.announce(st.stanza, st.why) })
	}
	request := l.request
	l.smu.Unlock()
	if st.info != "" {
		l.log.Info().Msg(st.info)
	}
	if st.request && request != nil {
		request()
	}
}

// announce sends one of our camera stanzas, on the stanza goroutine; why is the
// sender's reason.
func (l *Leg) announce(s cameraStanza, why string) {
	var err error
	switch s {
	case stanzaOn:
		err = l.call.SetVideoEnabled(true)
	case stanzaOff:
		err = l.call.StopVideo()
	case stanzaMute:
		err = l.call.SetVideoEnabled(false)
	case stanzaUpgrade:
		err = l.call.StartVideo()
	}
	now := l.clk.Now()
	var logErr bool
	l.sendEvent(func(sn *sender) (next step) {
		next, logErr = sn.sent(now, s, err)
		return next
	})
	switch {
	case logErr:
		l.log.Error().Err(err).Int("state", s.state()).Str("why", why).Msg("announcing our camera failed")
	case err != nil: // a retry of our 1 or 11
	case s == stanzaOn || s == stanzaUpgrade:
		l.log.Info().Int("state", s.state()).Str("why", why).Msg("announced our camera on")
	default:
		l.log.Info().Int("state", s.state()).Str("why", why).Msg("announced our camera off")
	}
}

// stopIdle stops the idle timer for good, at the call's end.
func (l *Leg) stopIdle() {
	l.smu.Lock()
	defer l.smu.Unlock()
	if l.idle != nil {
		l.idle.Stop()
	}
}

func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
