package wa

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The adapter must satisfy meowcaller's contract (design §0): ReadFrame returns exactly
// FrameSamples or nil (= silence), never blocks.
var _ meowcaller.AudioSource = (*sourceAdapter)(nil)

func TestSourceAdapterThroughRing(t *testing.T) {
	if meowcaller.FrameSamples != 3*media.FrameSamples || meowcaller.SampleRate != media.SampleRate {
		t.Fatalf("meowcaller format changed: %d samples at %d Hz", meowcaller.FrameSamples, meowcaller.SampleRate)
	}
	tx := DefaultRing.new()
	src := &sourceAdapter{src: tx}
	if f, err := src.ReadFrame(); f != nil || err != nil {
		t.Fatalf("empty ring: %v %v", len(f), err)
	}
	frame := make([]float32, media.FrameSamples)
	for i := range 5 { // 100 ms = prefill
		frame[0] = float32(i + 1)
		tx.WritePCM(frame)
	}
	f, err := src.ReadFrame()
	if err != nil || len(f) != meowcaller.FrameSamples {
		t.Fatalf("got %d samples, %v", len(f), err)
	}
	if f[0] != 1 || f[media.FrameSamples] != 2 || f[2*media.FrameSamples] != 3 {
		t.Fatal("frames out of order")
	}
	if f, _ := src.ReadFrame(); f != nil { // 40 ms left < 60 ms
		t.Fatal("expected silence on underrun")
	}
	// Three pulls, two of them silence.
	if st := src.take(); st.Out != 3*meowcaller.FrameSamples || st.Underruns != 2 || st.Fill != 0 {
		t.Fatalf("tx stats %+v", st)
	}
	if st := src.take(); st != (media.RingStats{}) {
		t.Fatalf("tx stats not reset: %+v", st)
	}
}

// fakeCall stands in for *meowcaller.Call: like meowcaller it reports the end via
// onEnd synchronously inside Reject/Hangup (finishCall runs before the stanza is sent),
// unless the call is already over. The video stanzas come from the Leg's stanza
// goroutine and the frames from its writer, so the calls are recorded under a lock.
//
// It models meowcaller's video sender (m7-plan §6.1): active from the media start iff
// the call is video, dropping everything while inactive or
// gated and every non-IDR while it waits for one, an IDR that went out ends
// the wait, enable, disable and a keyframe request (peerRequestedKeyframe),
// our stanzas (StartVideo gates until the phone's 4 or 1) and the
// phone's 1, 4, 5 and 8. packets is what it would packetize. pli, peer4 and
// peer play the phone.
type fakeCall struct {
	onEnd       func(reason string)
	onKeyframe  func() // the Leg's OnVideoKeyframeRequest
	onVoice     func(meowcaller.ParticipantAudioFrame)
	onState     func(meowcaller.VideoState) // the Leg's OnVideoState
	sendErr     error
	video       bool                     // IsVideo
	from        types.JID                // whose state peer and peer4 pass on; empty: nobody's
	group       bool                     // of more than the peer and us (mc's multiParty)
	acceptErr   error                    // AcceptVideo's
	acceptBlock chan struct{}            // non-nil: AcceptVideo waits until it is closed
	stopBlock   chan struct{}            // non-nil: StopVideo waits until it is closed, before it takes the lock
	enableErr   error                    // SetVideoEnabled(true)'s, read under mu
	startErr    error                    // StartVideo's, read under mu
	keyframeErr error                    // RequestPeerKeyframe's
	report      *rtp.RtcpReceptionReport // VideoReport's; nil: none
	roster      meowcaller.GroupCallState
	phase       meowcaller.CallPhase
	ringErr     error         // RingParticipant's
	block       chan struct{} // non-nil: SendVideoWithDuration waits until it is closed
	endIn       chan struct{} // non-nil: EndLocally closes it on entry, then waits for endBlock
	endBlock    chan struct{}
	answerErr   error
	acceptSent  bool // meowcaller sent our <accept>: EndLocally refuses (mc's endLocally)

	mu                                   sync.Mutex
	ended                                bool
	calls                                []string
	localVideo, active, keyframeRequired bool
	gate, sendGated                      bool // the engine's videoGate (our 11 waits), the sender's
	paused, congested                    bool // SetMediaPaused's last; the relay's channel is full
	packets                              []packet
}

// packet is an access unit the fake's sender packetized; d, handed with it, is
// meowcaller's RTP step to the next one.
type packet struct {
	key bool
	d   time.Duration
}

func (f *fakeCall) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fakeCall) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeCall) sent() []packet {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.packets)
}

func (f *fakeCall) Answer() error {
	f.record("answer")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acceptSent = f.answerErr == nil
	return f.answerErr
}
func (f *fakeCall) Reject() error { return f.finish("reject", "rejected") }
func (f *fakeCall) Hangup() error { return f.finish("hangup", "hangup") }
func (f *fakeCall) EndLocally(reason string) bool {
	f.record("end locally")
	if f.endIn != nil {
		close(f.endIn)
		<-f.endBlock
	}
	f.mu.Lock()
	refused := f.ended || f.acceptSent
	f.ended = f.ended || !refused
	f.mu.Unlock()
	if !refused {
		f.onEnd(reason)
	}
	return !refused
}
func (f *fakeCall) IsVideo() bool { return f.video }
func (f *fakeCall) OnParticipantAudio(fn func(meowcaller.ParticipantAudioFrame)) {
	f.onVoice = fn
}

// SetMediaPaused loses our video while paused, and asks at the end for the IDR an open
// sender then waits for (mc's mediaResumed).
func (f *fakeCall) GroupState() (meowcaller.GroupCallState, bool) {
	return f.roster, f.roster.Participants != nil
}
func (f *fakeCall) State() meowcaller.CallPhase { return f.phase }
func (f *fakeCall) RingParticipant(_ context.Context, target string) error {
	f.record("ring " + target)
	return f.ringErr
}
func (f *fakeCall) SetMediaPaused(paused bool) {
	f.mu.Lock()
	ask := f.paused && !paused && f.active && !f.sendGated && f.keyframeRequired
	f.paused = paused
	f.mu.Unlock()
	if ask {
		f.onKeyframe()
	}
}
func (f *fakeCall) AcceptVideo() error {
	if f.acceptBlock != nil {
		<-f.acceptBlock
	}
	f.record("accept video")
	return f.acceptErr
}
func (f *fakeCall) SetVideoEnabled(enabled bool) error {
	f.record(fmt.Sprintf("video enabled %v", enabled))
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localVideo, f.gate = enabled, false
	if enabled {
		f.enable(false)
	} else {
		f.disable()
	}
	if enabled && f.enableErr != nil { // the stanza failed: our camera off again
		f.localVideo = false
		f.disable()
		return f.enableErr
	}
	return nil
}
func (f *fakeCall) StopVideo() error {
	if f.stopBlock != nil {
		<-f.stopBlock
	}
	f.record("stop video")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localVideo, f.gate = false, false
	f.disable()
	return nil
}
func (f *fakeCall) StartVideo() error {
	f.record("start video")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localVideo, f.gate = true, true
	f.enable(true)
	if f.startErr != nil { // the stanza failed: our camera off again
		f.localVideo, f.gate = false, false
		f.disable()
		return f.startErr
	}
	return nil
}
func (f *fakeCall) RequestPeerKeyframe() error {
	f.record("keyframe")
	return f.keyframeErr
}

func (f *fakeCall) VideoReport() (rtp.RtcpReceptionReport, bool) {
	if f.report == nil {
		return rtp.RtcpReceptionReport{}, false
	}
	return *f.report, true
}

func (f *fakeCall) RequestParticipantKeyframe(ssrc uint32) error {
	f.record(fmt.Sprintf("keyframe of %d", ssrc))
	return f.keyframeErr
}

func (f *fakeCall) SendVideoWithDuration(au []byte, d time.Duration) error {
	if f.block != nil {
		<-f.block
	}
	key := rtp.AUHasIDR(au)
	f.mu.Lock()
	if f.congested && f.active && !f.sendGated {
		ask := !f.keyframeRequired || key
		f.keyframeRequired = true
		f.mu.Unlock()
		if ask {
			f.onKeyframe() // inside the send, as mc's videoSender.send
		}
		return nil
	}
	defer f.mu.Unlock()
	if f.ended {
		return errors.New("meowcaller: call has no active video media")
	}
	if f.paused {
		f.keyframeRequired = true
		return nil // lost, silently
	}
	if !f.active || f.sendGated || (f.keyframeRequired && !key) {
		return nil // dropped, silently
	}
	if key {
		f.keyframeRequired = false
	}
	f.packets = append(f.packets, packet{key: key, d: d})
	return nil
}

// start is the media start: meowcaller's sender, active iff our video is on.
func (f *fakeCall) start() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localVideo, f.active, f.keyframeRequired = f.video, f.video, true
}

func (f *fakeCall) enable(gated bool) { // f.mu held
	f.keyframeRequired = f.keyframeRequired || !f.active || f.sendGated && !gated
	f.active, f.sendGated = true, gated
}

func (f *fakeCall) disable() { // f.mu held
	f.active, f.sendGated, f.keyframeRequired = false, false, true
}

// pli is a phone's PLI for our video: it stops nothing (mc's runMedia).
func (f *fakeCall) pli() { f.onKeyframe() }

func (f *fakeCall) VideoWaitsForKeyframe() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keyframeRequired
}

// peer4 is the phone's state 4: meowcaller announces our camera on itself and asks for
// a key frame, then passes the state on. In a group call it only passes a member's on.
func (f *fakeCall) peer4() {
	if f.group {
		f.onState(meowcaller.VideoState{Raw: 4, Sender: f.from, Orientation: -1})
		return
	}
	f.record("their 4: meowcaller's 1")
	f.mu.Lock()
	f.localVideo, f.gate = true, false
	f.enable(false)
	f.mu.Unlock()
	f.onKeyframe()
	f.onState(meowcaller.VideoState{Raw: 4})
}

// peer is the phone's state raw, but 4 (peer4): its 1 opens our gated sender and asks
// for a key frame, its 5 or 8 closes it; then the state is passed on.
func (f *fakeCall) peer(raw int) {
	f.mu.Lock()
	gated := f.gate
	switch raw {
	case 1:
		if f.localVideo && f.gate {
			f.gate = false
			f.enable(false)
		}
	case 5, 8:
		if f.gate {
			f.localVideo, f.gate = false, false
			f.disable()
		}
	}
	f.mu.Unlock()
	if raw == 1 && gated && f.localVideo {
		f.onKeyframe()
	}
	f.onState(meowcaller.VideoState{Raw: raw, Upgrade: raw == 3 || raw == 11, Sender: f.from})
}

func (f *fakeCall) finish(call, reason string) error {
	f.record(call)
	f.mu.Lock()
	ended := f.ended
	f.ended = true
	f.mu.Unlock()
	if !ended {
		f.onEnd(reason)
	}
	return f.sendErr
}

func newFakeLeg() (*Leg, *fakeCall) { return newFakeCallLeg(&fakeCall{}, zerolog.Nop()) }

// newFakeCallLeg wires a Leg to f as wireLeg wires one to a *meowcaller.Call, whose media
// has started.
func newFakeCallLeg(f *fakeCall, log zerolog.Logger) (*Leg, *fakeCall) {
	l := newLeg(f, DefaultRing, log)
	f.onEnd = l.finish
	f.onKeyframe = func() { l.peerKeyframe(l.clk.Now()) }
	f.onState = l.videoState
	f.start()
	return l, f
}

func isDone(l *Leg) bool {
	select {
	case <-l.Done():
		return true
	default:
		return false
	}
}

func TestLegReject(t *testing.T) {
	for _, sendErr := range []error{nil, errors.New("send reject: offline")} {
		l, f := newFakeLeg()
		f.sendErr = sendErr
		if err := l.Reject(); err != sendErr {
			t.Fatalf("Reject() = %v, want %v", err, sendErr)
		}
		// Done is closed on return, even when the send failed (no retry possible).
		if !isDone(l) || l.EndReason() != "rejected" {
			t.Fatalf("after Reject (err %v): done %v, reason %q", sendErr, isDone(l), l.EndReason())
		}
		l.Hangup("later") // no-op on the outcome
		if l.EndReason() != "rejected" {
			t.Fatalf("reason changed to %q", l.EndReason())
		}
	}

	// The call already ended remotely: nothing is sent (meowcaller would send a stray
	// reject), the peer's reason stays.
	l, f := newFakeLeg()
	f.ended = true
	l.finish("timeout")
	if err := l.Reject(); err != nil || len(f.got()) != 0 {
		t.Fatalf("Reject after the end: %v, calls %v", err, f.got())
	}
	if !isDone(l) || l.EndReason() != "timeout" {
		t.Fatalf("after remote end: done %v, reason %q", isDone(l), l.EndReason())
	}

	// meowcaller does not report the end (media already died): Done still closes.
	l, f = newFakeLeg()
	f.ended = true
	_ = l.Reject()
	if !isDone(l) || l.EndReason() != "rejected" {
		t.Fatalf("unreported end: done %v, reason %q", isDone(l), l.EndReason())
	}
}

// Another device of our account answered the ringing call (m5-plan R1): the leg ends
// with meowcaller's local end only, and afterwards nothing it does reaches meowcaller.
// It does so too after an Answer whose <accept> could not be sent; once meowcaller sent it, or
// once the call ended, it changes nothing.
func TestLegEndLocally(t *testing.T) {
	l, f := newFakeLeg()
	if !l.EndLocally(bridge.AnsweredElsewhere) {
		t.Fatal("a ringing call was not ended")
	}
	if !isDone(l) || l.EndReason() != bridge.AnsweredElsewhere {
		t.Fatalf("done %v, reason %q", isDone(l), l.EndReason())
	}
	if err := l.Answer(); !errors.Is(err, ErrEnded) {
		t.Errorf("Answer after the end: %v, want ErrEnded", err)
	}
	if err := l.Reject(); err != nil {
		t.Errorf("Reject after the end: %v", err)
	}
	l.Hangup("later")
	if l.EndLocally("again") {
		t.Error("ended twice")
	}
	if calls := f.got(); !slices.Equal(calls, []string{"end locally"}) || l.EndReason() != bridge.AnsweredElsewhere {
		t.Fatalf("calls %q, reason %q; want only meowcaller's local end", calls, l.EndReason())
	}

	// Our <accept> could not be sent: the call rings on and is not ours, so an end that
	// WhatsApp reports as accepted_elsewhere is another device's answer.
	l, f = newFakeLeg()
	f.answerErr = errors.New("not connected")
	l.incoming = true
	if err := l.Answer(); !errors.Is(err, f.answerErr) {
		t.Fatalf("Answer: %v", err)
	}
	if r := l.remoteReason("accepted_elsewhere"); r != bridge.AnsweredElsewhere {
		t.Errorf("accepted_elsewhere after a failed Answer reads %q", r)
	}
	if !l.EndLocally(bridge.AnsweredElsewhere) || !isDone(l) || l.EndReason() != bridge.AnsweredElsewhere {
		t.Fatalf("after a failed Answer: done %v, reason %q", isDone(l), l.EndReason())
	}
	if calls := f.got(); !slices.Equal(calls, []string{"answer", "end locally"}) {
		t.Fatalf("calls %q", calls)
	}

	// Our <accept> went out: the call is answered here.
	l, f = newFakeLeg()
	if err := l.Answer(); err != nil {
		t.Fatal(err)
	}
	if l.EndLocally(bridge.AnsweredElsewhere) || isDone(l) {
		t.Fatal("ended a call we accepted")
	}
	l.Hangup("bye") // still ours to end
	if calls := f.got(); !slices.Equal(calls, []string{"answer", "end locally", "hangup"}) || l.EndReason() != "bye" {
		t.Fatalf("calls %q, reason %q", calls, l.EndReason())
	}

	l, f = newFakeLeg()
	l.finish("timeout")
	if l.EndLocally(bridge.AnsweredElsewhere) || l.EndReason() != "timeout" || len(f.got()) != 0 {
		t.Fatalf("after the end: reason %q, calls %q", l.EndReason(), f.got())
	}
}

// A decline in Element while the phone's accept is being handled (AE-SF3): Reject waits
// for the local end, sends nothing, and returns with Done closed and the end's reason, so
// the bridge sees answered elsewhere, not its decline.
func TestLegRejectDuringEndLocally(t *testing.T) {
	l, f := newFakeLeg()
	f.endIn, f.endBlock = make(chan struct{}), make(chan struct{})
	ended := make(chan bool)
	go func() { ended <- l.EndLocally(bridge.AnsweredElsewhere) }()
	<-f.endIn
	rejected := make(chan error)
	go func() { rejected <- l.Reject() }()
	select {
	case err := <-rejected:
		t.Fatalf("Reject returned (%v) while the local end ran", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(f.endBlock)
	if !<-ended {
		t.Fatal("not ended elsewhere")
	}
	if err := <-rejected; err != nil {
		t.Fatal(err)
	}
	if !isDone(l) || l.EndReason() != bridge.AnsweredElsewhere || slices.Contains(f.got(), "reject") {
		t.Fatalf("done %v, reason %q, calls %q", isDone(l), l.EndReason(), f.got())
	}
}

func TestLegHangupReason(t *testing.T) {
	l, f := newFakeLeg()
	l.Hangup("watchdog")
	if calls := f.got(); !isDone(l) || l.EndReason() != "watchdog" || len(calls) != 1 || calls[0] != "hangup" {
		t.Fatalf("done %v, reason %q, calls %v", isDone(l), l.EndReason(), calls)
	}
}

func TestLegPlay(t *testing.T) {
	l, _ := newFakeLeg()
	if f, _ := l.src.ReadFrame(); f != nil {
		t.Fatal("audio before Play")
	}
	tone := make([]float32, meowcaller.FrameSamples)
	for i := range tone {
		tone[i] = 0.25
	}
	l.Play(media.NewClip(tone, true))
	if f, _ := l.src.ReadFrame(); len(f) != meowcaller.FrameSamples || f[0] != 0.25 {
		t.Fatalf("after Play: %d samples", len(f))
	}
	l.Play(nil)
	if f, _ := l.src.ReadFrame(); f != nil {
		t.Fatal("audio after Play(nil)")
	}
	if _, tx := l.Stats(); tx.Out != 3*meowcaller.FrameSamples || tx.Underruns != 2 {
		t.Fatalf("tx stats %+v", tx)
	}
}

// A terminate's accepted_elsewhere is our own other device's answer of an incoming call,
// but not once we answered (Answer was called), nor in a call we placed.
func TestRemoteReason(t *testing.T) {
	for _, c := range []struct {
		incoming, answered bool
		reason, want       string
	}{
		{true, false, "", PeerHungUp},
		{true, false, "timeout", "timeout"},
		{true, false, "accepted_elsewhere", bridge.AnsweredElsewhere},
		{true, true, "accepted_elsewhere", "accepted_elsewhere"},
		{false, false, "accepted_elsewhere", "accepted_elsewhere"},
	} {
		l, _ := newFakeLeg()
		l.incoming = c.incoming
		if c.answered {
			if err := l.Answer(); err != nil {
				t.Fatal(err)
			}
		}
		if got := l.remoteReason(c.reason); got != c.want {
			t.Errorf("%+v: %q", c, got)
		}
	}
}

func TestLegHangupAfterEnd(t *testing.T) {
	// The peer ended the call: meowcaller already dropped it, a hangup would send a
	// stray terminate.
	l, f := newFakeLeg()
	l.finish("rejected")
	l.Hangup("dial timeout")
	if len(f.got()) != 0 || l.EndReason() != "rejected" {
		t.Fatalf("calls %v, reason %q", f.got(), l.EndReason())
	}
}

func TestLegAccepted(t *testing.T) {
	l, _ := newFakeLeg()
	select {
	case <-l.Accepted():
		t.Fatal("accepted before the peer accepted")
	default:
	}
	l.markAccepted()
	l.markAccepted() // closes once
	select {
	case <-l.Accepted():
	default:
		t.Fatal("not accepted")
	}
	if isDone(l) {
		t.Fatal("accept ended the call")
	}
}

// meowcaller ends a call whose offer WhatsApp's server refused with "server:<code>".
func TestLegRefused(t *testing.T) {
	for reason, want := range map[string]bool{"server:463": true, "rejected": false, "timeout": false, "": false} {
		l, _ := newFakeLeg()
		if reason != "" {
			l.remoteEnd(reason)
		}
		if got := l.Refused(); got != want {
			t.Errorf("end %q: Refused() = %v, want %v", reason, got, want)
		}
	}
}

// PauseMedia is the call's; what the leg plays stays connected.
func TestLegPauseMedia(t *testing.T) {
	f := &fakeCall{}
	var leg bridge.Pausable = newLeg(f, DefaultRing, zerolog.Nop())
	for _, paused := range []bool{true, false} {
		if leg.PauseMedia(paused); f.paused != paused {
			t.Errorf("PauseMedia(%v): the call's media is paused %v", paused, f.paused)
		}
	}
}
