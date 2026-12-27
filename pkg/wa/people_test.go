package wa

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// testLID is Session.LID with a store that maps only memberPN, to memberLID.
func testLID(j types.JID) types.JID {
	switch j = j.ToNonAD(); {
	case j == memberPN:
		return memberLID
	case j.Server == types.DefaultUserServer:
		return types.EmptyJID
	}
	return j
}

// deviceOf is user's device n.
func deviceOf(user types.JID, n uint16) types.JID {
	user.Device = n
	return user
}

// peopleTest is a group call's Leg whose members talk through the fake call.
type peopleTest struct {
	*testing.T
	l    *Leg
	f    *fakeCall
	logs syncBuffer
	seq  map[types.JID]uint16
}

func newPeopleTest(t *testing.T) *peopleTest {
	pt := &peopleTest{T: t, f: &fakeCall{}, seq: map[types.JID]uint16{}}
	pt.l, _ = newFakeCallLeg(pt.f, zerolog.New(&pt.logs))
	pt.l.setGroup(testLID)
	pt.l.receive()
	t.Cleanup(func() { pt.l.finish("test over"); noLeak(t, pt.logs.Bytes()) })
	return pt
}

// packet is device's packet seq: 60 ms at level.
func (t *peopleTest) packet(device types.JID, seq uint16, level float32) {
	t.f.onVoice(meowcaller.ParticipantAudioFrame{Sender: device.ToNonAD(), Device: device, SequenceNumber: seq,
		PCM: level60(level)})
}

// say is device's next 120 ms, more than a ring's prefill.
func (t *peopleTest) say(device types.JID, level float32) {
	for range 2 {
		t.seq[device]++
		t.packet(device, t.seq[device], level)
	}
}

func level60(level float32) []float32 {
	return slices.Repeat([]float32{level}, meowcaller.FrameSamples)
}

// roster names members as participant makes them.
func (t *peopleTest) roster(members ...meowcaller.GroupCallParticipant) {
	t.l.groupState(meowcaller.GroupCallState{TransactionID: 1, Participants: members})
}

// connected checks the IDs of the people connected, and whether Changed fired since.
func (t *peopleTest) connected(what string, changed bool, want ...types.JID) []bridge.Person {
	t.Helper()
	return checkConnected(t.T, t.l, what, changed, want...)
}

func checkConnected(t *testing.T, l *Leg, what string, changed bool, want ...types.JID) []bridge.Person {
	t.Helper()
	fired := false
	select {
	case <-l.People().Changed():
		fired = true
	default:
	}
	people := l.People().Connected()
	var got, ids []string
	for _, p := range people {
		got = append(got, p.ID())
	}
	for _, j := range want {
		ids = append(ids, j.String())
	}
	if !slices.Equal(got, ids) || fired != changed {
		t.Fatalf("%s: connected %v (changed %v), want %v (%v)", what, got, fired, ids, changed)
	}
	return people
}

// hears checks the level of src's next 20 ms; 0: nothing to read.
func hears(t *testing.T, what string, src media.Source, want float32) {
	t.Helper()
	frame := make([]float32, media.FrameSamples)
	var got float32
	if src.ReadPCM(frame) {
		got = frame[0]
	}
	if math.Abs(float64(got-want)) > 1e-6 {
		t.Errorf("%s: level %v, want %v", what, got, want)
	}
}

// drain reads what src has.
func drain(src media.Source) {
	for frame := make([]float32, media.FrameSamples); src.ReadPCM(frame); {
	}
}

// Who is connected (m8b-plan §1.3): whoever is heard, until a roster names a connected
// device; from then on that roster and its successors alone. A person is one object
// under one ID for the call.
func TestPeopleConnected(t *testing.T) {
	pt := newPeopleTest(t)
	pt.roster(participant(peerLID, peerPN, "outgoing"), participant(memberLID, memberPN, "outgoing")) // the seed
	pt.connected("ringing", false)
	pt.say(deviceOf(peerLID, 1), 0.1)
	first := pt.connected("first audio", true, peerLID)[0]
	pt.say(deviceOf(peerLID, 1), 0.1)
	pt.connected("more audio", false, peerLID)
	pt.roster(participant(peerLID, peerPN, "connected"), participant(memberLID, memberPN, "invited", 2)) // no PID, not connected
	pt.connected("a roster without a connected device", false, peerLID)

	pt.roster(participant(peerLID, peerPN, "invited"), participant(memberLID, memberPN, "connected", 2))
	pt.connected("the roster decides", true, memberLID)
	pt.say(deviceOf(peerLID, 1), 0.1)
	pt.connected("audio decides nothing any more", false, memberLID)
	pt.roster(participant(memberLID, memberPN, "connected", 2), participant(peerLID, peerPN, "connected", 1))
	again := pt.connected("both", true, peerLID, memberLID)
	if again[0] != first {
		t.Error("the same person is another object")
	}
	pt.roster(participant(memberLID, memberPN, "connected", 2), participant(peerLID, peerPN, "connected", 1))
	pt.connected("the same roster", false, peerLID, memberLID)
	pt.roster()
	pt.connected("everyone left", true)
	pt.roster(participant(memberLID, memberPN, "connected", 2))
	pt.connected("one is back", true, memberLID)
	pt.l.finish("over")
	pt.connected("the end", true)
	pt.say(deviceOf(memberLID, 1), 0.1)
	pt.roster(participant(memberLID, memberPN, "connected", 2))
	pt.connected("after the end", false)
}

// One account is one person whatever names it: its LID, its number (by the store, or only
// by the roster), a second device. The devices' voices add up; the ID stays the first.
func TestPeopleAccounts(t *testing.T) {
	lidFirst := newPeopleTest(t)
	lidFirst.say(deviceOf(memberLID, 1), 0.1)
	lidFirst.say(deviceOf(memberPN, 2), 0.2)
	lidFirst.connected("a LID, then its number", true, memberLID)
	hears(t, "both devices", lidFirst.l.AudioOut(), 0.3)

	pt := newPeopleTest(t)
	pt.say(deviceOf(memberPN, 2), 0.2)
	pt.say(deviceOf(memberLID, 1), 0.1)
	member := pt.connected("a number the store knows, then its LID", true, memberLID)[0]
	pt.say(deviceOf(peerPN, 1), 0.4) // no LID known yet
	pt.connected("a number without a LID", true, memberLID, peerPN)
	pt.roster(participant(peerLID, peerPN, "connected", 1), participant(memberPN, types.EmptyJID, "connected", 2, 3))
	pt.connected("the roster joins number and LID", false, memberLID, peerPN)
	pt.say(deviceOf(peerLID, 1), 0)
	pt.connected("heard under the LID", false, memberLID, peerPN)
	voice := member.Take()
	hears(t, "both devices of one person", voice, 0.3)
	hears(t, "the other alone", pt.l.AudioOut(), 0.4)
	if n := len(infoLines(t, &pt.logs, "first audio from a group member")); n != 2 {
		t.Errorf("%d first-audio lines, want 2", n)
	}
	pt.l.finish("over")
	if l := infoLines(t, &pt.logs, "whatsapp group call audio"); len(l) != 1 || l[0]["people"] != 2.0 {
		t.Errorf("audio line %v", l)
	}
}

// Our own phone in the same call is nobody (Self): not connected, not heard, in no count.
func TestPeopleSelf(t *testing.T) {
	pt := newPeopleTest(t)
	us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 0)
	us.Self = true
	pt.roster(us, participant(memberLID, memberPN, "invited"))
	pt.say(deviceOf(ownLID.ToNonAD(), 0), 0.5)
	pt.say(deviceOf(ownJID.ToNonAD(), 0), 0.5)
	pt.connected("our own phone", false)
	hears(t, "our own phone", pt.l.AudioOut(), 0)
	if rx, _ := pt.l.Stats(); rx.In != 0 {
		t.Errorf("%d samples of our own phone counted", rx.In)
	}
}

func infoLines(t *testing.T, logs *syncBuffer, msg string) []map[string]any {
	t.Helper()
	return (&fixture{logs: logs}).lines(t, msg)
}

// A voice is in exactly one place (D67): AudioOut, or whoever took it, also when taken or
// returned twice.
func TestPeopleTakeReturn(t *testing.T) {
	pt := newPeopleTest(t)
	a, b := deviceOf(memberLID, 1), deviceOf(peerLID, 1)
	out := pt.l.AudioOut()
	pt.say(a, 0.1)
	pt.say(b, 0.2)
	hears(t, "nobody taken", out, 0.3)
	people := pt.connected("both", true, memberLID, peerLID)
	voice := people[0].Take()
	if people[0].Take() != voice {
		t.Error("a second Take gave another source")
	}
	hears(t, "a taken", out, 0.2)
	hears(t, "a's voice", voice, 0.1)
	people[0].Return()
	people[0].Return()
	hears(t, "a returned", out, 0.3)
	// Three reads of each ring, one per 20 ms and voice: never one voice by two pullers.
	if rx, _ := pt.l.Stats(); rx.Fill != 4*meowcaller.FrameSamples-(3+3)*media.FrameSamples {
		t.Errorf("%d samples left", rx.Fill)
	}
}

// A person who left has no voice to return: what their ring still held when they left is
// gone, also if nobody pulled it. Back again, they are heard at once, with sequence
// numbers of their own; so is a person whose packets come although no roster names them.
func TestPeopleReturnAfterLeaving(t *testing.T) {
	pt := newPeopleTest(t)
	a, b := deviceOf(memberLID, 1), deviceOf(peerLID, 1)
	stays := participant(peerLID, peerPN, "connected", 2)
	pt.roster(participant(memberLID, memberPN, "connected", 1), stays)
	pt.seq[a] = 50
	pt.say(a, 0.1)
	gone := pt.connected("both", true, memberLID, peerLID)[0]
	voice := gone.Take()
	pt.roster(stays)
	pt.connected("a left", true, peerLID)
	hears(t, "the voice of a person who left", voice, 0)
	gone.Return()
	hears(t, "returned after leaving", pt.l.AudioOut(), 0)
	// Its samples still count (the watchdog).
	if rx, _ := pt.l.Stats(); rx.In != 2*meowcaller.FrameSamples || rx.Fill != 0 {
		t.Errorf("stats after leaving: %+v", rx)
	}
	if rx, _ := pt.l.Stats(); rx.In != 0 {
		t.Errorf("counted twice: %+v", rx)
	}
	pt.roster(participant(memberLID, memberPN, "connected", 1), stays)
	pt.seq[a] = 0
	pt.say(a, 0.1)
	hears(t, "back again", pt.l.AudioOut(), 0.1)
	drain(pt.l.AudioOut())
	pt.roster(participant(memberLID, memberPN, "connected", 1))
	pt.say(b, 0.2)
	hears(t, "heard without a place in the roster", pt.l.AudioOut(), 0.2)
}

// Stats sums everyone's rings, taken ones too; a muted call counts nothing.
func TestPeopleStats(t *testing.T) {
	pt := newPeopleTest(t)
	pt.say(deviceOf(memberLID, 1), 0.1)
	pt.connected("a", true, memberLID)[0].Take()
	pt.say(deviceOf(memberLID, 1), 0.3)
	pt.say(deviceOf(peerLID, 1), 0.2)
	if rx, _ := pt.l.Stats(); rx.In != 6*meowcaller.FrameSamples || rx.Writes != 6 || rx.Peak != 0.3 {
		t.Errorf("rx %+v", rx)
	}
	if rx, _ := pt.l.Stats(); rx.In != 0 || rx.Writes != 0 {
		t.Errorf("rx again %+v", rx)
	}
}

// A group call takes its audio from the packets. A second callback (wa-test's table) gets every packet besides the people.
func TestGroupLegAudioSource(t *testing.T) {
	pt := newPeopleTest(t)
	n := 0
	pt.l.OnParticipantAudio(func(meowcaller.ParticipantAudioFrame) { n++ })
	pt.say(deviceOf(memberLID, 1), 0.1)
	hears(t, "with a second callback", pt.l.AudioOut(), 0.1)
	if n != 2 {
		t.Errorf("the second callback got %d packets", n)
	}
}

// The 1:1 call to a group's one other member (D51): that person, from the accept to the
// end, with all the call's audio, whatever device or number answers and whoever is added.
func TestPeopleOneMember(t *testing.T) {
	var logs syncBuffer
	l, f := newFakeCallLeg(&fakeCall{}, zerolog.New(&logs))
	l.setMember(memberPN, testLID)
	l.receive()
	checkConnected(t, l, "ringing", false)
	l.markAccepted()
	member := checkConnected(t, l, "accepted", true, memberLID)[0]
	seq := uint16(0)
	say := func(level float32) {
		for range 2 {
			seq++
			f.onVoice(meowcaller.ParticipantAudioFrame{Sender: memberPN, Device: memberPN, SequenceNumber: seq, PCM: level60(level)})
		}
	}
	say(0.1)
	hears(t, "in AudioOut", l.AudioOut(), 0.1)
	voice := member.Take()
	hears(t, "taken", l.AudioOut(), 0)
	hears(t, "the member's voice", voice, 0.1)
	if rx, _ := l.Stats(); rx.In != 2*meowcaller.FrameSamples {
		t.Errorf("rx %+v", rx)
	}
	l.groupState(meowcaller.GroupCallState{TransactionID: 1, Participants: []meowcaller.GroupCallParticipant{
		participant(memberLID, memberPN, "invited"), participant(peerLID, peerPN, "connected", 1)}})
	checkConnected(t, l, "someone was added", false, memberLID)
	member.Return()
	hears(t, "returned", l.AudioOut(), 0.1)
	l.finish("over")
	checkConnected(t, l, "the end", true)
	noLeak(t, logs.Bytes())

	l, _ = newFakeLeg()
	l.setMember(memberLID, testLID)
	l.finish("declined")
	l.markAccepted()
	checkConnected(t, l, "an accept after the end", false)
}

// A DM portal's call has no people, and its audio is the whole call's.
func TestDMLegHasNoPeople(t *testing.T) {
	l, f := newFakeLeg()
	l.receive()
	if l.People() != nil || l.AudioOut() != media.Source(l.rx) {
		t.Fatalf("people %v, AudioOut %T", l.People(), l.AudioOut())
	}
	f.onVoice(meowcaller.ParticipantAudioFrame{Device: memberLID, PCM: level60(0.1)})
	if rx, _ := l.Stats(); rx.In != meowcaller.FrameSamples {
		t.Errorf("rx %+v", rx)
	}
}

// placingDialer is meowcaller's client that places every call, as call.
type placingDialer struct {
	*fakeDialer
	call *meowcaller.Call
}

func (d placingDialer) CallWithOptions(context.Context, string, meowcaller.CallOptions) (*meowcaller.Call, error) {
	return d.call, nil
}

func (d placingDialer) GroupCallWithOptions(context.Context, []string, meowcaller.GroupCallOptions) (*meowcaller.Call, error) {
	return d.call, nil
}

// DialGroup's calls have people, for one member and for more; Dial's has none.
func TestDialPeople(t *testing.T) {
	for n := range 3 { // members; 0: a DM call
		f := newFixture(t, nil)
		d := placingDialer{}
		f.sess.OnIncomingCall(func(o Offer) { d.call = o.Call }) // a real one to place
		f.receive(f.offer(t, "C1", time.Now(), nil))
		f.sess.dial = d
		var l *Leg
		var err error
		if n == 0 {
			l, err = f.sess.Dial(context.Background(), memberLID, false, zerolog.Nop())
		} else {
			l, err = f.sess.DialGroup(context.Background(), newGroup, lids(n), false, zerolog.Nop())
		}
		if err != nil || (l.People() != nil) != (n > 0) || l.group != (n > 1) {
			t.Fatalf("%d members: leg %+v, %v", n, l, err)
		}
		if n == 1 {
			l.markAccepted()
			checkConnected(t, l, "one member", true, lids(1)[0])
		}
		l.finish("over")
	}
}

// Packets, rosters, the pullers and Take and Return at the same time (-race).
func TestPeopleConcurrent(t *testing.T) {
	pt := newPeopleTest(t)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				drain(pt.l.AudioOut())
				pt.l.Stats()
			}
		}
	})
	wg.Go(func() {
		for i := range 300 {
			pt.roster(participant(memberLID, memberPN, "connected", 1), participant(peerLID, peerPN, "connected", -1+i%2*3))
			for _, p := range pt.l.People().Connected() {
				drain(p.Take())
				p.Return()
			}
		}
	})
	for range 300 {
		pt.say(deviceOf(memberLID, 1), 0.1)
		pt.say(deviceOf(peerLID, 1), 0.1)
	}
	close(stop)
	wg.Wait()
	if strings.Contains(pt.logs.String(), "level\":\"error") {
		t.Error("an error was logged")
	}
}

// Each person's camera goes to its own sink with its own orientation, counters and key frame
// requests (m8b-plan 4.2); nobody's to the leg's own sink, and no member's stanza changes any.
func TestPeopleCameras(t *testing.T) {
	pt := newPeopleTest(t)
	clip := mainClip(t)
	own := &videoSink{}
	pt.l.SendVideoTo(own)
	us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 3)
	us.Self = true
	pt.roster(us, participant(peerLID, peerPN, "connected", 1),
		participant(memberLID, memberPN, "connected", 2))
	people := pt.l.People().Connected()
	peer, member := &videoSink{}, &videoSink{}
	people[0].SendVideoTo(peer)
	people[1].SendVideoTo(member)
	people[0].RequestKeyframe() // no frame yet: nobody to ask
	at := time.Unix(1000, 0)
	frame := func(device types.JID, ssrc uint32, turned int, au []byte) {
		pt.l.videoFrame(at, meowcaller.ParticipantVideoFrame{Sender: device.ToNonAD(), Device: device, SSRC: ssrc,
			Orientation: turned, AccessUnit: au})
		at = at.Add(100 * time.Millisecond)
	}
	pt.l.videoState(meowcaller.VideoState{Raw: 0, Orientation: 4}) // nobody knows whose camera is off, landscape right
	phone, desktop := deviceOf(peerLID, 1), deviceOf(peerLID, 5)
	frame(phone, 11, 1, clip[0])
	frame(deviceOf(memberPN, 1), 22, -1, clip[1])
	frame(phone, 11, 0, clip[1])
	if got := peer.got(); !slices.Equal(got, []string{"on", "key frame", "frame"}) || !slices.Equal(peer.turned(), []int{3, 0}) {
		t.Errorf("the first person's sink got %v, turned %v", got, peer.turned())
	}
	if got := member.got(); !slices.Equal(got, []string{"on", "frame"}) || !slices.Equal(member.turned(), []int{-1}) {
		t.Errorf("the second person's sink got %v, turned %v", got, member.turned())
	}
	people[1].RequestKeyframe()
	people[0].RequestKeyframe()
	pt.l.RequestKeyframe() // the call's own tile shows nobody
	if got := pt.f.got(); !slices.Equal(got, []string{"keyframe of 22", "keyframe of 11"}) {
		t.Errorf("asked %v", got)
	}
	rx, _ := pt.l.VideoStats()
	if rx.Frames != 3 || rx.KeyFrames != 1 || rx.KeyframeRequests != 2 || rx.States != 0 || rx.StanzaOrientation != -1 || rx.Orientation != 0 {
		t.Errorf("counted %+v", rx)
	}
	if rx, _ = pt.l.VideoStats(); rx.Frames != 0 || rx.KeyframeRequests != 0 || rx.First.IsZero() {
		t.Errorf("the next take has %+v", rx)
	}

	// A second device of the same person: only once the first has been silent.
	n := len(peer.got())
	frame(desktop, 12, 1, clip[0])
	frame(phone, 11, 1, clip[1])
	at = at.Add(media.CameraIdle)
	frame(desktop, 12, 1, clip[0])
	frame(phone, 11, 1, clip[1])
	if got := peer.got()[n:]; !slices.Equal(got, []string{"frame", "on", "key frame"}) {
		t.Errorf("with two devices: %v, want the phone's P frame, then the other's key frame, shown even if the phone said off", got)
	}
	people[0].RequestKeyframe()
	if got := pt.f.got(); got[len(got)-1] != "keyframe of 12" {
		t.Errorf("asked %v, want the device that is shown", got)
	}

	frame(deviceOf(ownLID.ToNonAD(), 7), 33, 0, clip[0]) // our own phone
	n = len(peer.got())
	people[0].SendVideoTo(nil)
	frame(desktop, 12, 1, clip[1])
	if len(peer.got()) != n || len(own.got()) != 0 {
		t.Errorf("after its tile went %v; the call's own sink %v", peer.got()[n:], own.got())
	}
	pt.l.finish("over")
	frame(phone, 11, 1, clip[0])
	if rx, _ := pt.l.VideoStats(); rx.Frames != 3 {
		t.Errorf("%d frames counted, want 3: not our own account's, none after the end", rx.Frames)
	}
}

// A member's video stanza is about their camera alone (D82): how it is held, also when it
// comes before their first frame, and that it goes off and on, at once. One that names nobody
// changes nobody's, nor does one of our own account, nor another device's than the one shown.
func TestMemberCameraState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pt := newPeopleTest(t)
		clip := mainClip(t)
		us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 3)
		us.Self = true
		pt.roster(us, participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "connected", 2))
		state := func(sender types.JID, raw, orientation int) {
			pt.l.videoState(meowcaller.VideoState{Sender: sender, Raw: raw, Orientation: orientation})
		}
		frame := func(device types.JID, ssrc uint32) {
			pt.l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{Sender: device.ToNonAD(), Device: device, SSRC: ssrc,
				Orientation: -1, AccessUnit: clip[0]})
			time.Sleep(100 * time.Millisecond)
		}
		phone, desktop, member := deviceOf(peerLID, 1), deviceOf(peerLID, 5), deviceOf(memberLID, 1)
		state(phone, 1, 4) // before the first frame, and before their tile
		people := pt.l.People().Connected()
		sinks := []*videoSink{{}, {}}
		for i, who := range people {
			who.SendVideoTo(sinks[i])
		}
		check := func(what string, i int, events []string, turned []int) {
			t.Helper()
			if got := sinks[i].got(); !slices.Equal(got, events) || !slices.Equal(sinks[i].turned(), turned) {
				t.Errorf("%s: person %d's tile got %v, turned %v; want %v, %v", what, people[i].Number(), got, sinks[i].turned(), events, turned)
			}
			*sinks[i] = videoSink{}
		}
		frame(phone, 11)
		frame(member, 22)
		check("landscape right before the first frame", 0, []string{"on", "key frame"}, []int{2})
		check("the other", 1, []string{"on", "key frame"}, []int{-1})

		state(phone, 1, 1)
		frame(phone, 11)
		state(phone, 6, -1)
		check("upright, then off", 0, []string{"on", "key frame", "off"}, []int{3})
		state(phone, 1, -1)
		frame(phone, 11)
		check("on again, still upright", 0, []string{"on", "key frame"}, []int{3})
		state(phone, 0, -1)
		state(phone, 1, 2)
		frame(phone, 11)
		check("a 0, then landscape left", 0, []string{"off", "on", "key frame"}, []int{0})
		state(deviceOf(memberPN, 1), 1, 1) // by number
		frame(member, 22)
		check("the other's own", 1, []string{"on", "key frame"}, []int{3})

		state(types.EmptyJID, 6, 4)
		state(deviceOf(ownLID.ToNonAD(), 7), 6, 4)
		state(desktop, 6, 4) // their second device, which shows nothing
		frame(phone, 11)
		frame(member, 22)
		check("states of nobody, us and another device", 0, []string{"key frame"}, []int{0})
		check("the same", 1, []string{"key frame"}, []int{3})

		// The second device takes over with its own orientation and state, the first's off or not.
		state(phone, 6, -1)
		state(desktop, 1, 1)
		time.Sleep(media.CameraIdle)
		frame(desktop, 12)
		check("the second device", 0, []string{"off", "on", "key frame"}, []int{3})

		// An off of the one that is not shown lasts only until the shown one films again, whose own
		// off holds: the frames under way to us must not switch it on.
		time.Sleep(media.CameraIdle)
		state(phone, 6, -1)
		frame(desktop, 12)
		check("the first one's off in a pause of the second", 0, []string{"off", "on", "key frame"}, []int{3})
		state(desktop, 6, -1)
		time.Sleep(media.CameraIdle)
		frame(desktop, 12)
		check("its own off", 0, []string{"off", "key frame"}, []int{3})

		if got := len(people[0].(*person).said); got != 2 {
			t.Errorf("%d devices of the first person known", got)
		}
		f := &fixture{logs: &pt.logs}
		for _, want := range []map[string]any{{"person": 2.0, "raw": 6.0}, {"person": 3.0, "raw": 1.0, "orientation": 1.0}, {"person": 0.0, "raw": 6.0}} {
			if !infoLine(f.lines(t, "whatsapp peer video state"), want) {
				t.Errorf("no state line with %v:\n%s", want, &pt.logs)
			}
		}
	})
}

// Somebody's second device that says off before their first one's first frame does not keep the
// first one's camera off.
func TestMemberCameraOffOnOtherDevice(t *testing.T) {
	pt := newPeopleTest(t)
	pt.roster(participant(peerLID, peerPN, "connected", 1))
	sink := &videoSink{}
	pt.l.People().Connected()[0].SendVideoTo(sink)
	phone, desktop := deviceOf(peerLID, 1), deviceOf(peerLID, 5)
	pt.l.videoState(meowcaller.VideoState{Sender: phone, Raw: 1, Orientation: 1})
	pt.l.videoState(meowcaller.VideoState{Sender: desktop, Raw: 6, Orientation: -1})
	pt.l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{Sender: phone.ToNonAD(), Device: phone, SSRC: 11,
		Orientation: -1, AccessUnit: mainClip(t)[0]})
	if got := sink.got(); !slices.Equal(got, []string{"on", "off", "on", "key frame"}) || !slices.Equal(sink.turned(), []int{3}) {
		t.Errorf("their tile got %v, turned %v", got, sink.turned())
	}
}

// A member's camera that is on and sends nothing we can show is one line in the log; one that
// shows a picture, goes off again or meets the call's end is none.
func TestMemberCameraMissingIsLogged(t *testing.T) {
	for name, tc := range map[string]struct {
		then func(pt *peopleTest, device types.JID)
		want int
	}{
		"no picture": {func(*peopleTest, types.JID) {}, 1},
		"a picture": {func(pt *peopleTest, device types.JID) {
			pt.l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{Sender: device.ToNonAD(), Device: device, SSRC: 1,
				Orientation: -1, AccessUnit: mainClip(pt.T)[0]})
		}, 0},
		"off again": {func(pt *peopleTest, device types.JID) {
			pt.l.videoState(meowcaller.VideoState{Sender: device, Raw: 6, Orientation: -1})
		}, 0},
		"the end": {func(pt *peopleTest, _ types.JID) { pt.l.finish("over") }, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pt := newPeopleTest(t)
				device := deviceOf(peerLID, 1)
				pt.roster(participant(peerLID, peerPN, "connected", 1))
				pt.l.videoState(meowcaller.VideoState{Sender: device, Raw: 1, Orientation: 1})
				time.Sleep(time.Second)
				tc.then(pt, device)
				time.Sleep(2 * noPicture)
				if n := len((&fixture{logs: &pt.logs}).lines(t, "a camera is on but no picture of it arrives")); n != tc.want {
					t.Errorf("%d lines, want %d:\n%s", n, tc.want, &pt.logs)
				}
			})
		})
	}
}

// Whoever leaves the call loses their picture at once, not when it has stood still for a
// while; back, it shows again with the next key frame, unless they said that it is off. What
// the packets said about the orientation is forgotten: they may be back with the other camera.
func TestMemberLeavesAndIsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pt := newPeopleTest(t)
		device := deviceOf(peerLID, 1)
		with := func(state string) {
			pt.roster(participant(memberLID, memberPN, "connected", 2), participant(peerLID, peerPN, state, 1))
		}
		with("connected")
		sink, other := &videoSink{}, &videoSink{}
		people := pt.l.People().Connected()
		people[0].SendVideoTo(other)
		people[1].SendVideoTo(sink)
		frame := func(rtp int) {
			time.Sleep(time.Second)
			pt.l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{Sender: device.ToNonAD(), Device: device, SSRC: 11,
				Orientation: rtp, AccessUnit: mainClip(t)[0]})
		}
		state := func(raw int) {
			pt.l.videoState(meowcaller.VideoState{Sender: device, Raw: raw, Orientation: 1})
		}
		check := func(what string, turned []int, want ...string) {
			t.Helper()
			if got := sink.got(); !slices.Equal(got, want) || !slices.Equal(sink.turned(), turned) {
				t.Errorf("%s: %v, turned %v; want %v, %v", what, got, sink.turned(), want, turned)
			}
			*sink = videoSink{}
		}
		state(1)
		frame(3)
		check("rear camera", []int{1}, "on", "on", "key frame")

		with("invited")
		check("left", nil, "off")
		with("invited")
		check("the same roster", nil)
		time.Sleep(time.Second)
		with("connected")
		frame(-1)
		check("back without a word", []int{3}, "on", "key frame")

		state(6)
		with("invited")
		with("connected")
		check("back with the camera off", nil, "off", "off")
		state(1)
		with("invited")
		time.Sleep(2 * noPicture)
		if n := len((&fixture{logs: &pt.logs}).lines(t, "a camera is on but no picture of it arrives")); n != 0 {
			t.Errorf("a picture of someone who left is missed")
		}
		if got := other.got(); len(got) != 0 {
			t.Errorf("the other's tile got %v", got)
		}
	})
}
