package wa

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// RingConfig sizes a Leg's receive buffer (design §2; defaults are proposals).
type RingConfig struct{ Prefill, Max time.Duration }

// DefaultRing absorbs meowcaller's 60 ms packets on one side and our 20 ms frames on
// the other, plus network jitter.
var DefaultRing = RingConfig{Prefill: media.RingPrefill, Max: media.RingMax}

func (c RingConfig) new() *media.Ring {
	return media.NewRing(media.Samples(c.Prefill), media.Samples(c.Max))
}

// Leg is a WhatsApp call as a bridge.Leg: a 1:1 call, or a group call, placed by us
// (DialGroup) or by others (NewLeg), whose audio is one voice per member (people.go). meowcaller pushes
// received audio into rings (voice.go; from its relay goroutine) and pulls outbound audio from a
// Switch set by Play (on its 60 ms ticker); both sides stay non-blocking.
// It is also the call's bridge.VideoSource (video.go) and bridge.VideoTarget (send.go),
// and the only sender of its video stanzas; it reads the call's group roster (group.go).
type Leg struct {
	call     control
	id       string // its call ID; "" in tests
	log      zerolog.Logger
	ring     RingConfig // of each device we hear
	rx       *voice     // a 1:1 call's received audio; unused in a group call
	people   *people    // whose voices AudioOut mixes; nil for a DM portal's call
	tx       media.Switch
	src      *sourceAdapter // meowcaller's view of tx; counts the pulls
	ready    chan struct{}
	accepted chan struct{}
	done     chan struct{}
	once     sync.Once // closes ready
	accept   sync.Once // closes accepted

	// An incoming call's (Session.NewLeg), before the callbacks.
	incoming bool
	ownOther func(types.JID) bool // Session.ownOtherDevice

	// rejoins: we went into a group call that ran already (Session.rejoin); before the
	// callbacks.
	rejoins bool

	// endMu serialises Answer and the local ends (Hangup, Reject, EndLocally): each
	// checks Done and acts as one step, and Done is closed when an end returns. meowcaller
	// fires OnEnd → finish inside them, which takes mu only.
	endMu       sync.Mutex
	mu          sync.Mutex
	localReason string // the reason given to Hangup or Reject, over meowcaller's
	reason      string
	refused     bool   // Refused
	answered    bool   // Answer was called and did not fail: what comes after is no longer another device's
	acceptedBy  string // what closed accepted (AcceptedByAccept, …)
	onDone      func() // Session.NewLeg's and DialGroup's: forget the call once the leg is done

	// Video (video.go).
	cam     *camera // the peer's: a 1:1 call's; a group call's members have their own (people.go)
	stanzas queue   // our video stanzas, sent in order (D18)

	// Our video (send.go).
	clk     media.Clock // the send half's time; tests run it in virtual time
	out     queue       // our frames to meowcaller, in order
	smu     sync.Mutex
	snd     sender
	request func()      // VideoIn's requestKeyframe; nil before VideoIn
	idle    *time.Timer // the sender's idle timer (D29); nil until first armed

	// The group roster (group.go, m8-plan D59).
	group  bool // a group call from its start (setGroup); false for a 1:1 call, also one turned into a group call
	gmu    sync.Mutex
	roster Roster
	turned bool // under gmu: a 1:1 call's roster named a second member besides us (escalated ran)
}

// control is what the Leg does to a wired *meowcaller.Call (an interface so the
// lifecycle and the video signalling are testable without a live call).
type control interface {
	Answer() error
	Reject() error
	Hangup() error
	EndLocally(reason string) bool
	IsVideo() bool
	AcceptVideo() error
	SetVideoEnabled(enabled bool) error
	StopVideo() error
	StartVideo() error
	RequestPeerKeyframe() error
	VideoReport() (rtp.RtcpReceptionReport, bool)
	RequestParticipantKeyframe(ssrc uint32) error
	VideoWaitsForKeyframe() bool
	SendVideoWithDuration(accessUnit []byte, duration time.Duration) error
	OnParticipantAudio(fn func(meowcaller.ParticipantAudioFrame))
	GroupState() (meowcaller.GroupCallState, bool)
	State() meowcaller.CallPhase
	RingParticipant(ctx context.Context, target string) error
	SetMediaPaused(paused bool)
}

var (
	_ bridge.InboundLeg  = (*Leg)(nil)
	_ bridge.OutboundLeg = (*Leg)(nil)
	_ bridge.VideoSource = (*Leg)(nil)
	_ bridge.VideoTarget = (*Leg)(nil)
	_ bridge.FarVideo    = (*Leg)(nil)
	_ bridge.FarSilence  = (*Leg)(nil)
	_ bridge.Pausable    = (*Leg)(nil)
)

// wireLeg wires a call's audio, video and lifecycle, for both directions: Session.NewLeg
// for an incoming call (before Answer, so nothing is missed), Session.Dial and DialGroup
// for an outgoing one (only after meowcaller placed it). setup, if not nil, runs before the
// callbacks: it makes it an incoming call, a group portal's (setGroup, setMember). Until Play
// is called the call sends silence; until SendVideoTo the peer's video is dropped; until
// VideoIn we send no video (and a video call announces our camera off sendIdle after the
// answer, D40). If the contact turns a 1:1 call into a group call, video stops both ways
// (m8-plan D59).
func wireLeg(call *meowcaller.Call, rx RingConfig, log zerolog.Logger, setup func(*Leg)) *Leg {
	l := newLeg(call, rx, log)
	l.id = call.ID()
	if setup != nil {
		setup(l)
	}
	l.receive()
	// Once only: Player.Play closes the previous source. Play switches upstream instead.
	call.Play(l.src)
	call.OnReady(func() { l.mediaReady(time.Now()) })
	call.OnParticipantVideoFrame(func(f meowcaller.ParticipantVideoFrame) { l.videoFrame(time.Now(), f) })
	call.OnVideoState(l.videoState)
	call.OnVideoKeyframeRequest(func() { l.peerKeyframe(l.clk.Now()) })
	call.OnStateChange(func(p meowcaller.CallPhase) { log.Info().Str("phase", phaseName(p)).Msg("whatsapp call phase") })
	call.OnMuteState(func(muted bool) { log.Info().Bool("muted", muted).Msg("whatsapp peer mute state") })
	call.OnEnd(l.remoteEnd)
	// Fires only for outgoing calls, and replays an accept that came before this.
	call.OnPeerAccept(l.markAccepted)
	// Replays the latest roster, an outgoing group call's seed of its targets.
	call.OnGroupState(l.groupState)
	return l
}

func newLeg(call control, rx RingConfig, log zerolog.Logger) *Leg {
	// IsVideo is "either direction has video now": read once, here, so a later switch
	// cannot make a voice call look like a video call.
	video := call.IsVideo()
	l := &Leg{
		call:     call,
		log:      log,
		ring:     rx,
		rx:       newVoice(rx),
		ready:    make(chan struct{}),
		accepted: make(chan struct{}),
		done:     make(chan struct{}),
		cam:      newCamera(func(uint32) error { return call.RequestPeerKeyframe() }, log),
		clk:      media.RealClock{},
		snd:      sender{idle: sendIdle, video: video},
	}
	l.cam.report = call.VideoReport
	l.cam.rx.VideoCall = video
	l.src = &sourceAdapter{src: &l.tx}
	l.stanzas.done = l.done
	l.out.done = l.done
	return l
}

// receive takes the call's audio, packet by packet: meowcaller's own playout and mixer have
// no sink (D80).
func (l *Leg) receive() { l.call.OnParticipantAudio(l.packet) }

// packet puts f into rx, or in a group call to its people.
func (l *Leg) packet(f meowcaller.ParticipantAudioFrame) {
	if l.group {
		l.people.packet(f)
		return
	}
	l.rx.packet(f)
}

// mediaReady is meowcaller's OnReady (once media flows; at now): Ready closes, a video
// call's peer video can start, and our camera's sender learns it (D29's open). In a
// group call a member's media is also a join (m8-plan D59).
func (l *Leg) mediaReady(now time.Time) {
	l.once.Do(func() {
		l.log.Info().Msg("whatsapp media flowing (first inbound packet decoded)")
		close(l.ready)
		l.cam.mu.Lock()
		video := l.cam.rx.VideoCall
		l.cam.mu.Unlock()
		if video {
			l.markVideoOn(now)
		}
		l.sendEvent(func(s *sender) step { return s.mediaReady(video) })
	})
	if l.group {
		l.acceptBy(AcceptedByMedia)
	}
}

// CallID is the WhatsApp call's ID, as the Leg's log lines name it ("" in tests).
func (l *Leg) CallID() string { return l.id }

// ErrEnded is Answer's error for a call that has already ended (or is ending), e.g.
// answered on another device: nothing is sent.
var ErrEnded = errors.New("the WhatsApp call has already ended")

// Answer accepts the (ringing, inbound) call; once it returned nil our camera may be
// sent (D29's open). A call that ended, or another device answered, is not answered.
// meowcaller sends our <accept> inside it, and from then on the call is ours (EndLocally).
// If a 1:1 call's could not be sent the call still rings, here and on the other devices, and
// may be answered again; a group call is over then.
func (l *Leg) Answer() error {
	l.endMu.Lock()
	if l.ended() {
		l.endMu.Unlock()
		return ErrEnded
	}
	l.mu.Lock()
	l.answered = true
	l.mu.Unlock()
	err := l.call.Answer()
	if err != nil {
		l.mu.Lock()
		l.answered = false
		l.mu.Unlock()
	}
	l.endMu.Unlock()
	if err != nil {
		return err
	}
	l.sendEvent(func(s *sender) step { return s.answer() })
	return nil
}

// Reject declines the (ringing, inbound) call. Done is closed when it returns, even if
// sending the reject failed: the call is gone locally either way. Once the call ended
// (also by a local end that ran meanwhile: see EndReason) it does nothing: meowcaller
// would send a stray reject for a call it already dropped.
func (l *Leg) Reject() error { return l.end("rejected", l.call.Reject) }

// Ready is closed when the first inbound audio packet has been decoded. For an
// outgoing call this is not an answer signal: media runs from the offer ack on.
func (l *Leg) Ready() <-chan struct{} { return l.ready }

// Accepted is closed when the peer accepts an outgoing call (meowcaller's
// OnPeerAccept, a 1:1 call's only answer signal); for a group call also at a member's
// join in the roster or its media, whichever comes first (m8-plan D59, R100; AcceptedBy
// says which). Never for an incoming call, whose members were there before us.
func (l *Leg) Accepted() <-chan struct{} { return l.accepted }

// markAccepted is meowcaller's OnPeerAccept, on whatsmeow's event goroutine.
func (l *Leg) markAccepted() { l.acceptBy(AcceptedByAccept) }

// acceptBy closes Accepted, once, for by's reason, and our camera may be sent (D29's
// open). Not in an incoming call: Answer did that.
func (l *Leg) acceptBy(by string) {
	if l.incoming {
		return
	}
	l.accept.Do(func() {
		ev := l.log.Info()
		if l.group {
			ev = ev.Str("by", by)
		}
		ev.Msg("whatsapp peer accepted the call")
		l.mu.Lock()
		l.acceptedBy = by
		l.mu.Unlock()
		if l.people != nil && !l.group {
			l.people.accepted()
		}
		close(l.accepted)
		l.sendEvent(func(s *sender) step { return s.answer() })
	})
}

// Play sets what the caller hears from the next 60 ms frame on; nil = silence.
func (l *Leg) Play(src media.Source) { l.tx.Set(src) }

// PauseMedia stops or resumes everything we send (bridge.Pausable): the peer gets nothing
// from us, as if our network were gone, and we still hear it. What we play is pulled all
// the time, so nothing old is sent at the resume.
func (l *Leg) PauseMedia(paused bool) { l.call.SetMediaPaused(paused) }

// AudioOut is what we hear; with People, every voice nobody took.
func (l *Leg) AudioOut() media.Source {
	if l.people != nil {
		return l.people.out
	}
	return l.rx
}

func (l *Leg) Done() <-chan struct{} { return l.done }

// OnParticipantAudio passes each inbound packet, decoded, with the member it came from to
// fn, besides AudioOut (meowcaller's OnParticipantAudio: on its relay goroutine, so fn must
// not block). wa-test -dial-group's table per person reads it.
func (l *Leg) OnParticipantAudio(fn func(meowcaller.ParticipantAudioFrame)) {
	// meowcaller has one callback.
	l.call.OnParticipantAudio(func(f meowcaller.ParticipantAudioFrame) { l.packet(f); fn(f) })
}

// EndReason is meowcaller's reason ("hangup", "rejected", the peer's terminate reason
// such as "timeout", PeerHungUp for a plain terminate, "media_lost" when the relay is, ...) or, for a local Hangup or
// Reject, the reason given to it.
func (l *Leg) EndReason() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reason
}

// Refused reports whether an outgoing call ended because WhatsApp's server refused it, or
// one we went back into (rejoins) ended before we were really in it; EndReason says what
// happened, for a notice.
func (l *Leg) Refused() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.refused
}

// Hangup ends the call (before an outgoing call is accepted: cancels it) and tells WhatsApp;
// a group call that others started goes on for them (D76). Done is closed when it returns,
// even if meowcaller does not report the end. Once the call ended it does nothing: meowcaller would send a stray terminate for a
// call it already dropped.
func (l *Leg) Hangup(reason string) {
	if err := l.end(reason, l.call.Hangup); err != nil {
		l.log.Debug().Err(err).Msg("hangup")
	}
}

// Stats returns the counters of the rx rings, in a group call everyone's, and the tx
// pull counters (see sourceAdapter) since the previous call.
func (l *Leg) Stats() (rx, tx media.RingStats) {
	rx = l.rx.stats()
	if l.people != nil {
		rx = rx.Add(l.people.stats())
	}
	return rx, l.src.take()
}

// end ends the call locally with reason via send (call.Hangup or call.Reject), unless it
// ended: then nothing is sent. meowcaller runs OnEnd → finish synchronously inside send,
// so l.mu must not be held.
func (l *Leg) end(reason string, send func() error) error {
	l.endMu.Lock()
	defer l.endMu.Unlock()
	if l.ended() {
		return nil
	}
	l.mu.Lock()
	l.localReason = reason
	l.mu.Unlock()
	err := send()
	l.finish(reason)
	return err
}

// EndLocally ends the incoming call with reason and without a word to WhatsApp, because
// another device of our account took it (Session.acceptedElsewhere and groupState, on
// whatsmeow's event goroutine) or because we stop offering it, and reports whether it did:
// not once the call ended, nor once meowcaller sent our <accept> (the call is answered
// here). A terminate or reject from this device could end the call on the phone. meowcaller's
// EndLocally drops the call there (its media, its state, so no later stanza for it) and
// fires OnEnd with reason.
func (l *Leg) EndLocally(reason string) bool {
	l.endMu.Lock()
	defer l.endMu.Unlock()
	if l.ended() || !l.call.EndLocally(reason) {
		return false
	}
	l.finish(reason) // a no-op after meowcaller's OnEnd
	return true
}

// ended reports whether Done is closed.
func (l *Leg) ended() bool { return closed(l.done) }

// PeerHungUp is the end reason for a terminate without a reason: the peer hung up.
const PeerHungUp = "hung up by the peer"

// remoteReason names meowcaller's end reason; a plain terminate carries none (seen on
// the test server: the caller hanging up gave ""). accepted_elsewhere (reported for a terminate and
// an ended-shaped offer) is our own other device's answer unless we answered before.
func (l *Leg) remoteReason(reason string) string {
	l.mu.Lock()
	answered := l.answered
	l.mu.Unlock()
	switch {
	case reason == "":
		return PeerHungUp
	case reason == "accepted_elsewhere" && l.incoming && !answered:
		return bridge.AnsweredElsewhere
	}
	return reason
}

// What meowcaller's end reasons and WhatsApp's own mean here.
const (
	refusedPrefix    = "server:" // meowcaller's, before the code of an error ack
	noMedia          = "no_media"
	groupCallEnded   = "group_call_ended" // a terminate from the group call itself: nobody is in it any more
	codeGroupHasCall = "411"              // seen once: for a new call to a group whose call was running
)

// remoteEnd is meowcaller's OnEnd. It words the end of a call that never came about
// (Refused) for the notice.
func (l *Leg) remoteEnd(reason string) {
	text := l.remoteReason(reason)
	code, refused := strings.CutPrefix(reason, refusedPrefix)
	if refused {
		text = "refused by the server (" + code + ")"
	}
	l.mu.Lock()
	switch {
	case l.localReason != "": // we ended it
	case l.rejoins && (refused || reason == noMedia || !closed(l.accepted)):
		l.refused = true
		switch reason {
		case groupCallEnded:
			text = "it has ended"
		case noMedia:
			text = "WhatsApp gave us no key or no relay for it"
		}
		text = "could not go back into the running group call: " + text
		if reason != groupCallEnded {
			text += "; join it in the WhatsApp app"
		}
	case refused:
		l.refused = true
		if l.group && code == codeGroupHasCall {
			text += "; this group may already have a running call: join it in the WhatsApp app"
		}
	}
	l.mu.Unlock()
	l.finish(text)
}

func (l *Leg) finish(reason string) {
	l.mu.Lock()
	if closed(l.done) {
		l.mu.Unlock()
		return
	}
	if l.localReason != "" {
		reason = l.localReason
	}
	l.reason = reason
	close(l.done)
	l.stopIdle()
	onDone := l.onDone
	l.mu.Unlock()
	if l.people != nil {
		l.people.end()
	}
	l.log.Info().Str("reason", reason).Msg("whatsapp call ended")
	if onDone != nil {
		onDone()
	}
}

// sourceAdapter gives meowcaller exactly the 960-sample frames it needs, or nil for
// silence. meowcaller encodes the frame before the next call, so one buffer suffices.
// It counts the pulls as RingStats: Out = samples meowcaller pulled (silence included),
// Underruns = pulls src had nothing for (sent as silence); Fill stays 0.
type sourceAdapter struct {
	src media.Source
	buf [meowcaller.FrameSamples]float32

	mu  sync.Mutex // ReadFrame runs on meowcaller's ticker, take on the state machine
	acc media.RingStats
}

func (a *sourceAdapter) ReadFrame() ([]float32, error) {
	ok := a.src.ReadPCM(a.buf[:])
	a.mu.Lock()
	a.acc.Out += len(a.buf)
	if !ok {
		a.acc.Underruns++
	}
	a.mu.Unlock()
	if !ok {
		return nil, nil
	}
	return a.buf[:], nil
}

func (a *sourceAdapter) Close() error { return nil }

// take returns the counters since the previous take and resets them.
func (a *sourceAdapter) take() media.RingStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.acc
	a.acc = media.RingStats{}
	return s
}

func phaseName(p meowcaller.CallPhase) string {
	switch p {
	case meowcaller.CallPhaseIdle:
		return "idle"
	case meowcaller.CallPhaseCalling:
		return "calling"
	case meowcaller.CallPhaseRinging:
		return "ringing"
	case meowcaller.CallPhaseConnecting:
		return "connecting"
	case meowcaller.CallPhaseActive:
		return "active"
	case meowcaller.CallPhaseEnded:
		return "ended"
	case meowcaller.CallPhaseWaitingRoom:
		return "waiting_room"
	}
	return "unknown"
}
