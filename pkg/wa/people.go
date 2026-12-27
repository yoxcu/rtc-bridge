package wa

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The people of a call from a group portal (m8b-plan sections 3 and 4.2), one voice and one camera each. A group
// call's come from meowcaller's OnParticipantAudio, one voice each; the 1:1 call to a
// group's one other member (m8-plan D51) has one person, whose voice is the whole call's
// audio: meowcaller may name the answering device by phone number, and someone the member
// adds is in its mix (D59). A DM portal's call has no people.

// people is a Leg's bridge.People. Its lock is taken before a mixer's and never by a
// reader, so the pullers of the voices do not wait for it.
type people struct {
	lid     func(types.JID) types.JID // Session.LID: a phone-number account's LID, empty if unknown
	rx      RingConfig                // of each device's ring
	log     zerolog.Logger
	request func(ssrc uint32) error // of each person's camera
	out     *media.Mixer            // the Leg's AudioOut: every voice not taken
	changed chan struct{}

	mu       sync.Mutex
	list     []*person             // everyone a roster or a packet named, in that order
	accounts map[types.JID]*person // by each JID, without its device, that named them
	decided  bool                  // a roster named a connected device: rosters alone say who is connected
	over     bool                  // the call ended: nobody is connected any more
	heard    int                   // people heard at least once
}

// person is one account, a bridge.Person. The people's lock guards it, but for the camera,
// which has its own.
type person struct {
	*camera
	p         *people
	id        string
	number    int  // in list, from 1: names them in the log
	self      bool // our own account on another device: not a person of the call, and not heard
	connected bool
	heard     bool
	voice     *voice
	leave     func() // takes voice out of AudioOut; nil while taken

	filming types.JID // the device whose frames the camera shows
	filmed  time.Time // its last frame
	other   bool      // another device's frames were dropped: logged
	// said is what each of their devices' stanzas said last, by its number. The camera
	// follows the filming device's.
	said map[uint16]said
}

// said is a device's own word about its camera.
type said struct {
	orientation int  // -1: none
	off         bool // it is off
}

var (
	_ bridge.PeopleSource = (*Leg)(nil)
	_ bridge.People       = (*people)(nil)
	_ bridge.Person       = (*person)(nil)
)

// errNoFrame: whoever sent no frame yet has no stream to ask for a key frame.
var errNoFrame = errors.New("no frame of this person's camera yet")

func newPeople(lid func(types.JID) types.JID, rx RingConfig, request func(ssrc uint32) error,
	log zerolog.Logger) *people {
	return &people{lid: lid, rx: rx, request: request, log: log, out: media.NewMixer(), changed: make(chan struct{}, 1),
		accounts: map[types.JID]*person{}}
}

// Connected are the people in the call now. In a group call they are the members with a
// connected device in the roster, once one named any; before that, whoever was heard. The
// one member of a 1:1 call is connected from the accept to the end.
func (p *people) Connected() []bridge.Person {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []bridge.Person
	for _, who := range p.list {
		if who.connected {
			out = append(out, who)
		}
	}
	return out
}

func (p *people) Changed() <-chan struct{} { return p.changed }

func (who *person) ID() string { return who.id }

func (who *person) Number() int { return who.number }

func (who *person) Take() media.Source {
	who.p.mu.Lock()
	defer who.p.mu.Unlock()
	if who.leave != nil {
		who.leave()
		who.leave = nil
	}
	return who.voice
}

func (who *person) Return() {
	who.p.mu.Lock()
	defer who.p.mu.Unlock()
	if who.leave == nil {
		who.leave = who.p.out.Add(who.voice)
	}
}

// account is the person jids name (a member's JID and, if a roster gives it, their
// number), new if none of them is known; p.mu must be held. A number's LID is looked up
// only while the number is new, so the packets read the store at most once per account.
func (p *people) account(jids ...types.JID) *person {
	var names []types.JID
	for _, j := range jids {
		if !j.IsEmpty() {
			names = append(names, j.ToNonAD())
		}
	}
	var who *person
	for _, j := range names {
		if who = p.accounts[j]; who != nil {
			break
		}
	}
	if who == nil && len(names) > 0 {
		if lid := p.lid(names[0]); !lid.IsEmpty() && lid != names[0] {
			names = append([]types.JID{lid}, names...)
			who = p.accounts[lid]
		}
	}
	if who == nil {
		n := len(p.list) + 1
		who = &person{p: p, number: n, camera: newCamera(p.request, p.log.With().Int("person", n).Logger()),
			voice: newVoice(p.rx), said: map[uint16]said{}}
		if len(names) > 0 {
			who.id = names[0].String() // the LID, if one is known
		}
		who.leave = p.out.Add(who.voice)
		p.list = append(p.list, who)
	}
	for _, j := range names {
		p.accounts[j] = who
	}
	return who
}

// packet is meowcaller's OnParticipantAudio of a group call, on its relay goroutine: f
// into its device's ring. A voice is heard also while the roster does not have the
// person, only our own account's never.
func (p *people) packet(f meowcaller.ParticipantAudioFrame) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return
	}
	who := p.account(f.Sender)
	if who.self {
		return
	}
	who.voice.packet(f)
	if !who.heard {
		who.heard = true
		p.heard++
		p.log.Info().Int("people", p.heard).Msg("first audio from a group member")
	}
	if !p.decided {
		p.connect(who, true)
	}
}

// video is meowcaller's OnParticipantVideoFrame of a group call, on its relay goroutine: f
// to its sender's camera. A camera is one device's at a time: another's frames are dropped
// until it has been off, by when bridge's cameras have ended the first's showing: the
// other's starts at a key frame.
func (p *people) video(now time.Time, f meowcaller.ParticipantVideoFrame) {
	who, on := p.films(now, f)
	if who == nil {
		return
	}
	if on { // another device's off must not hide this one's picture
		who.camera.out.SetVideoActive(true)
	}
	who.camera.frame(now, f)
}

// films is who f shows, nil if it goes nowhere; on: its device starts to film, or does again
// after a pause, and did not say that its camera is off.
func (p *people) films(now time.Time, f meowcaller.ParticipantVideoFrame) (who *person, on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return nil, false
	}
	who = p.account(f.Sender)
	if who.self {
		return nil, false
	}
	if shows := who.shows(now); shows && f.Device != who.filming {
		if !who.other {
			who.other = true
			who.camera.log.Info().Msg("a person sends the cameras of two devices: only the first is shown")
		}
		return nil, false
	} else if !shows {
		s := who.word(f.Device)
		who.camera.turn(s.orientation)
		on = !s.off
	}
	who.filming, who.filmed = f.Device, now
	return who, on
}

// word is what device said last; p.mu must be held.
func (who *person) word(device types.JID) said {
	if s, ok := who.said[device.Device]; ok {
		return s
	}
	return said{orientation: -1}
}

// shows reports whether the camera shows a device at now; p.mu must be held.
func (who *person) shows(now time.Time) bool {
	return !who.filmed.IsZero() && now.Sub(who.filmed) <= media.CameraIdle
}

// state is a video stanza of a group call at now: how its sender's device is held and
// whether its camera is on (D82). It goes to that person's camera alone, also before their
// first frame; a device that is not the one shown only leaves its word. It returns
// their number, 0 for a stanza that names nobody of the call's: nobody's camera changes then.
func (p *people) state(now time.Time, s meowcaller.VideoState) int {
	p.mu.Lock()
	if p.over || s.Sender.IsEmpty() {
		p.mu.Unlock()
		return 0
	}
	who := p.account(s.Sender)
	if who.self {
		p.mu.Unlock()
		return 0
	}
	word := who.word(s.Sender)
	if s.Orientation >= 0 {
		word.orientation = s.Orientation
	}
	if on, known := peerCameraOn(s.Raw); known {
		word.off = !on
	}
	who.said[s.Sender.Device] = word
	shown := s.Sender.Device == who.filming.Device || !who.shows(now)
	p.mu.Unlock()
	if shown { // the switch's sink may take its time: not under p.mu
		who.camera.state(now, s)
		if s.Raw == signaling.VideoStateEnabled {
			who.camera.expect(noPicture)
		}
	}
	return who.number
}

// addVideo adds the counters of everyone's camera since the previous call to rx.
func (p *people) addVideo(rx *media.VideoRxStats) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, who := range p.list {
		rx.Add(who.camera.take())
	}
}

// update takes a group call's roster. The camera of whoever left goes off at once, and is on
// again when they are back, unless its device said last that it is off; a picture shows with
// the next key frame.
func (p *people) update(st meowcaller.GroupCallState) {
	left, back := p.roster(st)
	for _, who := range left { // the switch's sink may take its time: not under p.mu
		who.camera.left()
	}
	for _, who := range back {
		who.camera.out.SetVideoActive(true)
	}
}

// roster is update's part under p.mu: who left, and who is there with a camera that is not off.
func (p *people) roster(st meowcaller.GroupCallState) (left, back []*person) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return nil, nil
	}
	in := map[*person]bool{}
	for _, m := range st.Participants {
		who := p.account(m.JID, m.PN)
		who.self = who.self || m.Self
		if !who.self && connectedDevices(m, nil) > 0 {
			in[who] = true
		}
	}
	p.decided = p.decided || len(in) > 0
	if !p.decided {
		return nil, nil
	}
	for _, who := range p.list {
		switch {
		case !p.connect(who, in[who]):
		case !in[who]:
			left = append(left, who)
		case !who.word(who.filming).off:
			back = append(back, who)
		}
	}
	return left, back
}

// accepted connects the one person of a 1:1 call: the member answered.
func (p *people) accepted() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.over {
		p.connect(p.list[0], true)
	}
}

// end is the end of the call: everyone has left.
func (p *people) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return
	}
	p.over = true
	for _, who := range p.list {
		p.connect(who, false)
		who.camera.end()
	}
	if p.heard > 0 {
		p.log.Info().Int("people", p.heard).Msg("whatsapp group call audio")
	}
}

// connect records whether who is connected and reports whether that is new; p.mu must be held.
// Whoever left leaves no audio behind, and their devices start anew if they come back.
func (p *people) connect(who *person, on bool) bool {
	if who.connected == on {
		return false
	}
	who.connected = on
	if !on {
		who.voice.drop()
	}
	select {
	case p.changed <- struct{}{}:
	default:
	}
	return true
}

// stats sums the rings' counters since the previous call: everyone's, also of voices
// taken and of people who left, so the watchdog sees every packet played.
func (p *people) stats() media.RingStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	var s media.RingStats
	for _, who := range p.list {
		s = s.Add(who.voice.stats())
	}
	return s
}

// People are the call's people (bridge.PeopleSource); nil for a DM portal's call.
func (l *Leg) People() bridge.People {
	if l.people == nil {
		return nil
	}
	return l.people
}

// setMember makes l the 1:1 call to a group's one other member (m8-plan D51), before
// meowcaller's callbacks are registered: member is its one person.
func (l *Leg) setMember(member types.JID, lid func(types.JID) types.JID) {
	l.setPeople(lid)
	who := l.people.account(member)
	who.voice.Add(l.rx)
	who.camera = l.cam // the call's one camera, with the phone's states
}

// setPeople gives l people.
func (l *Leg) setPeople(lid func(types.JID) types.JID) {
	l.people = newPeople(lid, l.ring, func(ssrc uint32) error {
		if ssrc == 0 {
			return errNoFrame
		}
		return l.call.RequestParticipantKeyframe(ssrc)
	}, l.log)
}

// Members are the people of a running group call's latest roster (portal.MemberRinger), us
// left out, by Person's ID: who is connected, as meowcaller's RingParticipant takes it, whose
// phone rings, and who is not in it otherwise. Nobody before the first voice reached us: until
// then meowcaller rings nobody.
func (l *Leg) Members() (in, ringing, out []string) {
	st, ok := l.call.GroupState()
	if !l.group || !ok || l.call.State() != meowcaller.CallPhaseActive {
		return nil, nil, nil
	}
	p := l.people
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range st.Participants {
		if m.Self {
			continue
		}
		list := &out
		switch m.State {
		case "connected":
			list = &in
		case "outgoing", "receipt": // someone rings them; then: the ring reached a device of theirs
			list = &ringing
		}
		*list = append(*list, p.account(m.JID, m.PN).id)
	}
	return in, ringing, out
}

// RingMember rings person, one of Members' who are not in the call, again: one offer of this call to all
// their devices. The error is masked as Dial's.
func (l *Leg) RingMember(ctx context.Context, person string) error {
	return MaskError(l.call.RingParticipant(ctx, person))
}
