package wa

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// fakeDialer is meowcaller's client for DialGroup's dispatch: it records each call and
// fails it with errText (a fake meowcaller error that names a number, a LID and a group
// raw), wrapping errDial; a group call outside meowcaller's bound fails as meowcaller's
// does.
type fakeDialer struct {
	calls   []string
	targets []types.JID
}

var errDial = errors.New("dial refused")

// errTooSmall and errTooLarge stand for meowcaller's own refusals of a group call to fewer
// than two or more than MaxGroupCallTargets targets (unexported there).
var (
	errTooSmall = errors.New("meowcaller: group call requires at least two distinct remote targets")
	errTooLarge = errors.New("meowcaller: group call supports at most 31 remote targets")
)

const errText = "usync " + "4917312345678" + ", peer 123456789012345:3@lid, group " + "4917312345678-1600000000@g.us"

func (d *fakeDialer) CallWithOptions(_ context.Context, target string, opts meowcaller.CallOptions) (*meowcaller.Call, error) {
	d.calls = append(d.calls, fmt.Sprintf("1:1 %s video=%v", target, opts.Video))
	return nil, fmt.Errorf("meowcaller: %s: %w", errText, errDial)
}

func (d *fakeDialer) GroupCallWithOptions(_ context.Context, targets []string, opts meowcaller.GroupCallOptions) (*meowcaller.Call, error) {
	d.calls = append(d.calls, fmt.Sprintf("group %d %s video=%v", len(targets), opts.GroupJID, opts.Video))
	switch {
	case len(targets) < 2:
		return nil, errTooSmall
	case len(targets) > meowcaller.MaxGroupCallTargets:
		return nil, errTooLarge
	}
	return nil, fmt.Errorf("meowcaller: %s: %w", errText, errDial)
}

func (d *fakeDialer) JoinGroupCall(context.Context, string, types.JID) (*meowcaller.Call, error) {
	return nil, errDial
}

func (d *fakeDialer) CheckGroupCall(context.Context, string, types.JID) error { return errDial }

func (d *fakeDialer) GroupCallTargets(_ context.Context, groupID string) ([]types.JID, error) {
	d.calls = append(d.calls, "targets "+groupID)
	if d.targets == nil {
		return nil, fmt.Errorf("meowcaller: get group info: %s: %w", errText, errDial)
	}
	return d.targets, nil
}

// lids is n member LIDs.
func lids(n int) []types.JID {
	out := make([]types.JID, n)
	for i := range out {
		out[i] = types.NewJID(fmt.Sprintf("1000000000%05d", i), types.HiddenUserServer)
	}
	return out
}

// DialGroup by size (m8-plan D51): one target is a 1:1 call to it, 2 and 31 one group call
// bound to the group, voice or video as asked (m8b-plan 4.1), 32 meowcaller's bound
// error, 0 nothing; every error masked, errors.Is through it.
func TestDialGroupDispatch(t *testing.T) {
	for _, c := range []struct {
		n    int
		call string
		is   error
	}{
		{0, "", errNoRunningCall},
		{1, "1:1 " + lids(1)[0].String(), errDial},
		{2, "group 2 " + oldGroup.String(), errDial},
		{31, "group 31 " + oldGroup.String(), errDial},
		{32, "group 32 " + oldGroup.String(), errTooLarge},
	} {
		for _, video := range []bool{false, true} {
			d := &fakeDialer{}
			s := &Session{dial: d}
			want := fmt.Sprintf("%s video=%v", c.call, video)
			leg, err := s.DialGroup(context.Background(), oldGroup, lids(c.n), video, zerolog.Nop())
			calls := []string{want}
			if c.n == 0 {
				calls = nil
			}
			if leg != nil || !errors.Is(err, c.is) || !slices.Equal(d.calls, calls) {
				t.Errorf("%d targets: leg %v, err %v, calls %q; want %q and %v", c.n, leg, err, d.calls, want, c.is)
				continue
			}
			noLeak(t, []byte(err.Error()))
		}
		if IsGroupCall(lids(c.n)) != !strings.HasPrefix(c.call, "1:1 ") {
			t.Errorf("%d targets: IsGroupCall %v disagrees with the dial", c.n, IsGroupCall(lids(c.n)))
		}
	}
}

// The masking error (D56): Error names no number or group ID, keeps LIDs, and names a
// group as LogJID does; the original is reachable.
func TestMaskedError(t *testing.T) {
	d := &fakeDialer{}
	s := &Session{dial: d}
	_, err := s.Dial(context.Background(), memberLID, false, zerolog.Nop())
	want := "place call: meowcaller: usync pn-" + logid.Hash(memberPN.User) + ", peer 123456789012345:3@lid, group pn-" +
		logid.Hash(memberPN.User) + "-pn-" + logid.Hash("1600000000") + "@g.us: dial refused"
	if err == nil || err.Error() != want {
		t.Fatalf("Dial: %v\nwant %s", err, want)
	}
	if !errors.Is(err, errDial) || !strings.Contains(errors.Unwrap(err).Error(), memberPN.User) {
		t.Errorf("the original is lost: %v", errors.Unwrap(err))
	}
	if got := d.calls; !slices.Equal(got, []string{"1:1 " + memberLID.String() + " video=false"}) {
		t.Errorf("calls %q", got)
	}
	if _, err := s.GroupCallTargets(context.Background(), newGroup); !errors.Is(err, errDial) ||
		!strings.HasPrefix(err.Error(), "read the group's members: meowcaller: get group info: usync pn-") {
		t.Errorf("GroupCallTargets: %v", err)
	} else {
		noLeak(t, []byte(err.Error()))
	}
	d.targets = lids(2)
	if got, err := s.GroupCallTargets(context.Background(), newGroup); err != nil || !slices.Equal(got, d.targets) ||
		d.calls[len(d.calls)-1] != "targets "+newGroup.String() {
		t.Errorf("GroupCallTargets = %v, %v (calls %q)", got, err, d.calls)
	}
}

// MaskText keeps what LogJID writes (so a formatted meowcaller error reads as its log
// lines, and masking twice changes nothing) and masks what it would.
func TestMaskText(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	hashy := "pn-12345678@s.whatsapp.net" // a pseudonym whose hash is all digits
	for _, c := range []struct{ in, want string }{
		{memberLID.String(), memberLID.String()},
		{"123456789012345:3@lid", "123456789012345:3@lid"},
		{"123456789012345:99@hosted.lid", "123456789012345:99@hosted.lid"},
		{"C1234567890ABCDEF@call", "C1234567890ABCDEF@call"},
		{hashy, hashy},
		{"to " + memberPN.String(), "to pn-" + logid.Hash(memberPN.User) + "@s.whatsapp.net"},
		{"to " + oldGroup.String(), "to " + f.sess.LogJID(ctx, oldGroup)},
		{"to " + newGroup.String(), "to " + f.sess.LogJID(ctx, newGroup)},
		{"+" + memberPN.User, "+pn-" + logid.Hash(memberPN.User)},
		{"server:463", "server:463"},
	} {
		if got := MaskText(c.in); got != c.want {
			t.Errorf("MaskText(%q) = %q, want %q", c.in, got, c.want)
		}
		if got := MaskText(c.want); got != c.want {
			t.Errorf("MaskText(%q) = %q: not a fixed point", c.want, got)
		}
	}
	if MaskError(nil) != nil {
		t.Error("MaskError(nil) is not nil")
	}
}

// Attach hands meowcaller LogJID: its own lines and errors name a phone-number device by
// pseudonym (D56); the masking error then has nothing left to mask.
func TestMeowcallerNamesByLogJID(t *testing.T) {
	f := newFixture(t, nil)
	f.receive(f.offer(t, "C1", time.Now(), nil))
	f.receive(stanza("reject", "C1", types.NewADJID(memberPN.User, 0, 2), nil)) // from a phone-number device
	want := "pn-" + logid.Hash(memberPN.User) + ":2@s.whatsapp.net"
	if !hasLine(f.lines(t, "reject received"), zerolog.InfoLevel, map[string]string{"from": want}) {
		t.Errorf("meowcaller's reject line without %s in:\n%s", want, f.logs)
	}
	_, err := f.sess.Dial(context.Background(), memberPN, false, zerolog.Nop()) // no LID known: usync, offline
	if err == nil || !errors.Is(err, whatsmeow.ErrNotConnected) {
		t.Fatalf("Dial offline: %v", err)
	}
	if inner := errors.Unwrap(err).Error(); inner != err.Error() || !strings.Contains(inner, "pn-"+logid.Hash(memberPN.User)) {
		t.Errorf("meowcaller's error %q, masked %q", inner, err)
	}
	noLeak(t, f.logs.Bytes())
	noLeak(t, []byte(err.Error()))
}

// infoLine reports whether one of lines is at Info with fields (nil: absent); a Leg's
// lines have no call ID of the fixture's.
func infoLine(lines []map[string]any, fields map[string]any) bool {
	for _, l := range lines {
		ok := l["level"] == zerolog.InfoLevel.String()
		for k, v := range fields {
			ok = ok && l[k] == v
		}
		if ok {
			return true
		}
	}
	return false
}

// groupLeg is a Leg on the fake call as DialGroup wires a group call.
func groupLeg(t *testing.T, logs *syncBuffer) *Leg {
	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.New(logs))
	l.setGroup(testLID)
	l.receive()
	t.Cleanup(func() { l.finish("test over") })
	return l
}

// participant is a roster entry in state with one device per pid (-1: none).
func participant(jid, pn types.JID, state string, pids ...int) meowcaller.GroupCallParticipant {
	p := meowcaller.GroupCallParticipant{JID: jid, PN: pn, State: state}
	for i, pid := range pids {
		d := meowcaller.GroupCallDevice{JID: types.JID{User: jid.User, Device: uint16(i + 1), Server: jid.Server}}
		if pid >= 0 {
			d.PID, d.HasPID = uint32(pid), true
		}
		p.Devices = append(p.Devices, d)
	}
	return p
}

func accepted(l *Leg) bool {
	select {
	case <-l.Accepted():
		return true
	default:
		return false
	}
}

// A group call's Accepted (D59, R100): meowcaller's seed of outgoing targets, our own
// connected entry and a member connected without a PID close nothing; a member's
// connected PID-bearing device does. The roster lines carry counts only.
func TestGroupLegAcceptedByRoster(t *testing.T) {
	var logs syncBuffer
	l := groupLeg(t, &logs)
	member := memberLID
	us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 0)
	us.Self = true // meowcaller's mark of our own entry
	steps := []struct {
		st     meowcaller.GroupCallState
		states string
		conn   int
	}{
		{meowcaller.GroupCallState{Participants: []meowcaller.GroupCallParticipant{
			{JID: member, State: "outgoing"}, {JID: peerLID, State: "outgoing"}}}, "outgoing:2", 0},
		{meowcaller.GroupCallState{TransactionID: 4, Participants: []meowcaller.GroupCallParticipant{us,
			participant(member, memberPN, "invited", 1), participant(peerLID, peerPN, "invited")}}, "invited:2", 0},
		{meowcaller.GroupCallState{TransactionID: 5, Participants: []meowcaller.GroupCallParticipant{us,
			participant(member, memberPN, "connected", -1), participant(peerLID, peerPN, "invited")}}, "connected:1,invited:1", 0},
	}
	for i, s := range steps {
		l.groupState(s.st)
		if r := l.Roster(); accepted(l) || r.States != s.states || r.Connected != s.conn || r.Snapshots != i+1 {
			t.Fatalf("step %d: accepted %v, roster %+v", i, accepted(l), r)
		}
	}
	l.groupState(meowcaller.GroupCallState{TransactionID: 6, Participants: []meowcaller.GroupCallParticipant{us,
		participant(member, memberPN, "connected", 1, 2), participant(peerLID, peerPN, "rejected")}})
	if !accepted(l) || l.AcceptedBy() != AcceptedByRoster {
		t.Fatalf("a connected member: accepted %v by %q", accepted(l), l.AcceptedBy())
	}
	if r := l.Roster(); r != (Roster{Snapshots: 4, Transaction: 6, States: "connected:1,rejected:1", Self: "connected", Connected: 2,
		MaxConnected: 2}) {
		t.Errorf("roster %+v", r)
	}
	l.mediaReady(time.Now()) // later signs change nothing
	l.markAccepted()
	if l.AcceptedBy() != AcceptedByRoster {
		t.Errorf("AcceptedBy %q after media and an accept", l.AcceptedBy())
	}
	f := &fixture{logs: &logs}
	if !infoLine(f.lines(t, "whatsapp group roster"), map[string]any{"states": "connected:1,rejected:1", "connected_devices": 2.0}) ||
		!infoLine(f.lines(t, "whatsapp peer accepted the call"), map[string]any{"by": AcceptedByRoster}) {
		t.Errorf("lines:\n%s", &logs)
	}
	if n := len(f.lines(t, "the contact added someone: the WhatsApp call is now a group call")); n != 0 {
		t.Errorf("%d escalation lines in a group call", n)
	}
	noLeak(t, logs.Bytes())
}

// A group call's Accepted also closes on its media (OnReady) or an <accept>, whichever
// comes first; a 1:1 call's only on the accept, and its accept line is unchanged.
func TestGroupLegAcceptedByMediaOrAccept(t *testing.T) {
	var logs syncBuffer
	l := groupLeg(t, &logs)
	l.mediaReady(time.Now())
	if !accepted(l) || l.AcceptedBy() != AcceptedByMedia {
		t.Errorf("media: accepted %v by %q", accepted(l), l.AcceptedBy())
	}
	l = groupLeg(t, &logs)
	l.markAccepted()
	if !accepted(l) || l.AcceptedBy() != AcceptedByAccept {
		t.Errorf("accept: accepted %v by %q", accepted(l), l.AcceptedBy())
	}

	logs.Reset()
	one, _ := newFakeCallLeg(&fakeCall{}, zerolog.New(&logs))
	one.mediaReady(time.Now())
	if accepted(one) {
		t.Fatal("a 1:1 call's media closed Accepted")
	}
	one.markAccepted()
	if !accepted(one) || one.AcceptedBy() != AcceptedByAccept {
		t.Errorf("1:1 accept: accepted %v by %q", accepted(one), one.AcceptedBy())
	}
	f := &fixture{logs: &logs}
	if l := f.lines(t, "whatsapp peer accepted the call"); len(l) != 1 || l[0]["by"] != nil {
		t.Errorf("1:1 accept line %v", l)
	}
}

// A 1:1 video call the contact turns into a group call (D59): one Info line at its first
// roster, then no video either way. The peer's frames stop at the sink after its camera
// off, also for a sink set later; our camera gets a 6 (RefuseVideo alone sends nothing
// mid-call, the first case shows) and no frame more. Audio is not touched.
func TestEscalationVideoOff(t *testing.T) {
	// RefuseVideo mid-call: no stanza, our camera stays announced on.
	st := newSendTest(t, true)
	st.open()
	st.frames(2)
	st.l.RefuseVideo()
	st.settle()
	if got := st.stanzas(); len(got) != 0 {
		t.Fatalf("RefuseVideo mid-call sent %v", got)
	}

	st = newSendTest(t, true)
	sink := &videoSink{}
	st.l.SendVideoTo(sink)
	st.open()
	st.frames(2) // our camera, handed: I P
	aus := mainClip(t)
	peer := func(i int) {
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[i], Orientation: -1})
	}
	peer(0)
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
		participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
	st.settle()
	peer(1)
	st.l.videoState(meowcaller.VideoState{Active: true, Raw: 1})
	later := &videoSink{}
	st.l.SendVideoTo(later)
	peer(2)
	st.frames(3)
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 3}) // a second roster: no second line
	st.settle()

	if got, want := sink.got(), []string{"key frame", "off"}; !slices.Equal(got, want) {
		t.Errorf("the peer's sink got %v, want %v", got, want)
	}
	if got := later.got(); len(got) != 0 {
		t.Errorf("a sink set after the escalation got %v", got)
	}
	if got, want := st.stanzas(), []string{"stop video"}; !slices.Equal(got, want) {
		t.Errorf("our stanzas %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IP" {
		t.Errorf("packetized %s, want IP", got)
	}
	if tx := st.tx(); tx.DroppedVoice != 3 || tx.CameraOff != 1 {
		t.Errorf("tx %+v", tx)
	}
	f := &fixture{logs: st.logs}
	if n := len(f.lines(t, "the contact added someone: the WhatsApp call is now a group call")); n != 1 {
		t.Errorf("%d escalation lines:\n%s", n, st.logs)
	}
	if !infoLine(f.lines(t, "whatsapp group roster"), map[string]any{"states": "connected:1,invited:1", "connected_devices": nil}) {
		t.Errorf("no roster line:\n%s", st.logs)
	}
	if r := st.l.Roster(); r.Snapshots != 2 || r.Connected != 0 {
		t.Errorf("roster %+v", r)
	}
	if isDone(st.l) || accepted(st.l) {
		t.Error("the escalation ended or accepted the call")
	}
	noLeak(t, st.logs.Bytes())

	// A voice call: the line, no stanza.
	st = newSendTest(t, false)
	st.open()
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
		participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
	st.settle()
	if got := st.stanzas(); len(got) != 0 {
		t.Errorf("voice call: stanzas %v", got)
	}
	if n := len((&fixture{logs: st.logs}).lines(t, "the contact added someone: the WhatsApp call is now a group call")); n != 1 {
		t.Errorf("voice call: %d escalation lines", n)
	}
}

// A 1:1 call's roster that names only the contact (and us) is no escalation (D59): it is
// logged, video goes on both ways; the first roster with a second member escalates.
func TestEscalationNeedsASecondMember(t *testing.T) {
	st := newSendTest(t, true)
	sink := &videoSink{}
	st.l.SendVideoTo(sink)
	st.open()
	st.frames(2)
	us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 0)
	us.Self = true
	aus := mainClip(t)
	for i, roster := range [][]meowcaller.GroupCallParticipant{nil, {participant(peerLID, peerPN, "connected", 1)},
		{us, participant(peerLID, peerPN, "connected", 1)}} {
		st.l.groupState(meowcaller.GroupCallState{TransactionID: uint32(i + 2), Participants: roster})
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[i], Orientation: -1})
	}
	st.settle()
	f := &fixture{logs: st.logs}
	escalations := func() int { return len(f.lines(t, "the contact added someone: the WhatsApp call is now a group call")) }
	if n := escalations(); n != 0 || len(st.stanzas()) != 0 || len(sink.got()) != 3 {
		t.Fatalf("the contact alone: %d escalation lines, stanzas %v, sink %v", n, st.stanzas(), sink.got())
	}
	if n := len(f.lines(t, "whatsapp group roster")); n != 3 {
		t.Errorf("%d roster lines, want 3", n)
	}
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 5, Participants: []meowcaller.GroupCallParticipant{us,
		participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
	st.settle()
	if n := escalations(); n != 1 || !slices.Equal(st.stanzas(), []string{"stop video"}) || sink.got()[len(sink.got())-1] != "off" {
		t.Errorf("a second member: %d escalation lines, stanzas %v, sink %v", n, st.stanzas(), sink.got())
	}
	if r := st.l.Roster(); r.Snapshots != 4 || r.States != "connected:1,invited:1" {
		t.Errorf("roster %+v", r)
	}
	noLeak(t, st.logs.Bytes())
}

// The core's watchdog limits (D58): a 1:1 call, also one whose roster names only the
// contact, leaves them to the core; from the roster that names a second member on, also
// once that member left, and for a group call we placed they are the group values.
func TestSilenceLimits(t *testing.T) {
	limits := func(what string, l *Leg, warn, noMedia time.Duration) {
		t.Helper()
		if w, n := l.SilenceLimits(); w != warn || n != noMedia {
			t.Errorf("%s: %s, %s, want %s, %s", what, w, n, warn, noMedia)
		}
	}
	roster := func(p ...meowcaller.GroupCallParticipant) meowcaller.GroupCallState {
		return meowcaller.GroupCallState{Participants: p}
	}
	contact, third := participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")

	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.Nop())
	limits("1:1 call", l, 0, 0)
	l.groupState(roster(contact))
	limits("the contact alone", l, 0, 0)
	l.groupState(roster(contact, third))
	limits("a second member", l, GroupSilenceWarn, GroupNoMediaTimeout)
	l.groupState(roster(contact))
	limits("the second member left", l, GroupSilenceWarn, GroupNoMediaTimeout)

	var logs syncBuffer
	limits("group call", groupLeg(t, &logs), GroupSilenceWarn, GroupNoMediaTimeout)
}

// After the escalation the call never gets our 0 (m8-plan D59: it would turn the
// members' call to voice [I]): an escalation while a video call rings gets our 6 at the
// open instead of nothing or a 0, also when the call was refused (VideoNone); no
// member's video state gets a stanza of ours, also not a switch to video that came just
// before the escalation.
func TestEscalationNeverMutes(t *testing.T) {
	escalate := func(st *sendTest) {
		st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
			participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
		st.f.group = true
		st.settle()
	}
	for _, refused := range []bool{false, true} {
		st := newSendTest(t, true)
		if refused {
			st.l.RefuseVideo()
		}
		escalate(st) // while it rings
		if got := st.stanzas(); len(got) != 0 {
			t.Errorf("refused %v: the escalation before the open sent %v", refused, got)
		}
		st.open()
		st.frames(2)
		if got, want := st.stanzas(), []string{"stop video"}; !slices.Equal(got, want) {
			t.Errorf("refused %v: at the open %v, want %v", refused, got, want)
		}
	}

	st := newSendTest(t, false)
	st.open()
	escalate(st)
	for _, raw := range memberStates {
		st.memberState(raw)
	}
	st.l.acceptUpgrade(st.clk.Now()) // queued before the escalation
	if got := st.stanzas(); len(got) != 0 {
		t.Errorf("after the escalation: %v", got)
	}
	if n := len((&fixture{logs: st.logs}).lines(t, "not accepting a switch to video: the call is a group call")); n != 1 {
		t.Errorf("%d refusal lines:\n%s", n, st.logs)
	}
	if s, _ := st.l.VideoStats(); s.Upgrades != 0 {
		t.Errorf("upgrades %d", s.Upgrades)
	}

	// A switch the Leg accepted before the escalation: no 0 after its AcceptVideo.
	st = newSendTest(t, false)
	st.open()
	st.l.snd.grouped = true // as if escalated between the queueing and the AcceptVideo
	st.l.sendEvent(func(s *sender) step { return s.accepted(st.clk.Now()) })
	st.settle()
	if got := st.stanzas(); len(got) != 0 {
		t.Errorf("accepted after the escalation: %v", got)
	}
}

// Our camera's switch to video (11) is unanswered when the call turns into a group call:
// it gets our 6, and the phone's late 4 or 1 no longer makes the call video, so no frame
// of ours reaches the members (D59 over D31).
func TestEscalationForgetsOurUpgrade(t *testing.T) {
	for _, raw := range []int{4, 1} {
		st := newSendTest(t, false)
		st.open()
		st.frames(3)
		st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
			participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
		st.f.group = true
		st.settle()
		st.memberState(raw)
		st.frames(30)
		if got, want := st.stanzas(), []string{"start video", "stop video"}; !slices.Equal(got, want) {
			t.Errorf("the phone's %d: %v, want %v", raw, got, want)
		}
		if got := st.keys(0); got != "" || st.l.snd.video {
			t.Errorf("the phone's %d: packetized %q, video %v", raw, got, st.l.snd.video)
		}
	}
}

// memberStates are every video state a member's phone sends (mc/signaling/video.go).
var memberStates = []int{0, 1, 3, 4, 5, 6, 8, 11}

// memberState is a member's state raw, through meowcaller.
func (st *sendTest) memberState(raw int) {
	if raw == 4 {
		st.f.peer4()
	} else {
		st.f.peer(raw)
	}
	st.settle()
}

// groupSendTest is a sendTest on a group call we placed, its media started and a member in it.
func groupSendTest(t *testing.T, video bool) (*sendTest, *videoSink) {
	st := newSendTest(t, video)
	st.l.setGroup(testLID)
	st.f.group, st.f.from = true, deviceOf(memberLID, 1)
	sink := &videoSink{}
	st.l.SendVideoTo(sink)
	return st, sink
}

// A group voice call takes no video from its start (D48, D59, R78's fallback), also when
// the bridge refused video (VideoNone): no member's video state gets a stanza of ours, the
// members' frames never reach a sink, and our own camera's ask for no switch to video (11).
func TestGroupLegNoVideo(t *testing.T) {
	for _, refused := range []bool{false, true} {
		st, sink := groupSendTest(t, false)
		if refused {
			st.l.RefuseVideo()
		}
		st.open()
		st.frames(2)
		for _, raw := range memberStates {
			st.memberState(raw)
			st.frames(1)
		}
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: mainClip(t)[0], Orientation: -1})
		if got := st.stanzas(); len(got) != 0 {
			t.Errorf("refused %v: stanzas %v", refused, got)
		}
		if got := sink.got(); len(got) != 0 {
			t.Errorf("refused %v: the sink got %v", refused, got)
		}
		if s, _ := st.l.VideoStats(); s.Upgrades != 0 || s.States != len(memberStates) {
			t.Errorf("refused %v: %d upgrades, %d states", refused, s.Upgrades, s.States)
		}
		if len(st.f.sent()) != 0 {
			t.Errorf("refused %v: our camera's frames packetized: %d", refused, len(st.f.sent()))
		}
	}
}

// A group call dialled as video sends our camera as a 1:1 video call does (m8b-plan 4.1):
// from the first member's answer on, off (6) and on (1) with its source, with an IDR for any
// member's request. No member's video state changes that, on or off: none gets a stanza,
// and every frame of ours goes on. The members' frames never reach the call's own tile.
func TestGroupLegVideo(t *testing.T) {
	st, sink := groupSendTest(t, true)
	st.l.mediaReady(st.clk.Now()) // also the first member's join (D59)
	st.frames(2)
	if got := st.keys(0); got != "IP" {
		t.Fatalf("packetized %s, want IP", got)
	}
	for _, raw := range memberStates {
		n := len(st.f.sent())
		st.memberState(raw)
		st.frames(2)
		if got := st.keys(n); got != "PP" || len(st.stanzas()) != 0 {
			t.Errorf("after a member's %d: packetized %q, stanzas %v; want PP and none", raw, got, st.stanzas())
		}
	}
	n := len(st.f.sent())
	st.f.pli()
	st.frames(2)
	if got := st.keys(n); got != "IP" {
		t.Errorf("after a member's PLI: %s, want IP", got)
	}

	st.cam.sink.SetVideoActive(false)
	st.settle()
	for _, raw := range memberStates { // our camera is off, and stays off
		n := len(st.f.sent())
		st.memberState(raw)
		if got := st.stanzas(); !slices.Equal(got, []string{"stop video"}) || len(st.f.sent()) != n {
			t.Errorf("our camera off, a member's %d: stanzas %v", raw, got)
		}
	}
	st.cam.sink.SetVideoActive(true)
	n = len(st.f.sent())
	st.frames(3)
	if got, want := st.stanzas(), []string{"stop video", "video enabled true"}; !slices.Equal(got, want) || st.keys(n) != "IP" {
		t.Errorf("our camera on again: stanzas %v, packetized %s; want %v and IP", got, st.keys(n), want)
	}

	st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: mainClip(t)[0], Orientation: -1})
	if got := sink.got(); len(got) != 0 {
		t.Errorf("the members' cameras reached the call's own tile: %v", got)
	}
}

// A group video call that takes no video of ours (the setting voice, or group video off)
// says so with a 6 at its open, never with a 0, which turns a call to voice (D84).
func TestGroupLegVideoRefused(t *testing.T) {
	st, _ := groupSendTest(t, true)
	st.l.RefuseVideo()
	st.open()
	st.frames(3)
	for _, raw := range memberStates {
		st.memberState(raw)
	}
	if got := st.stanzas(); !slices.Equal(got, []string{"stop video"}) || len(st.f.sent()) != 0 {
		t.Errorf("stanzas %v and %d of our frames, want one 6 and none", got, len(st.f.sent()))
	}
}

// Our camera is on and does not reach WhatsApp: one line says why, and one more when it is
// for another reason. A wait that a call has anyway gets none.
func TestOurCameraHeldIsLogged(t *testing.T) {
	st, _ := groupSendTest(t, true)
	lines := func() (n int) {
		for line := range strings.Lines(st.logs.String()) {
			if strings.Contains(line, "our camera does not reach WhatsApp") {
				n++
			}
		}
		return n
	}
	st.frames(100) // it rings
	if err := st.l.Answer(); err != nil {
		t.Fatal(err)
	}
	st.frames(40)
	if n := lines(); n != 0 {
		t.Fatalf("%d lines after 2 s without audio:\n%s", n, st.logs)
	}
	st.frames(60)
	if n := lines(); n != 1 || !strings.Contains(st.logs.String(), "no audio of the call has arrived yet") {
		t.Fatalf("%d lines after 5 s without audio, want 1:\n%s", n, st.logs)
	}
	st.l.mediaReady(st.clk.Now())
	st.frames(100)
	if n := lines(); n != 1 || len(st.f.sent()) == 0 {
		t.Errorf("%d lines and %d frames once it runs", n, len(st.f.sent()))
	}
}

// The 1:1 video call to a group's one other member (D51): our camera follows that phone's
// states as in any 1:1 call, and its camera, with those states too, is its person's: it
// never reaches the call's own tile. If the call turns into a group call the camera ends.
func TestGroupLegVideoOneMember(t *testing.T) {
	st := newSendTest(t, true)
	st.l.setMember(memberLID, testLID)
	own, sink := &videoSink{}, &videoSink{}
	st.open()
	st.l.People().(*people).list[0].SendVideoTo(sink)
	st.l.SendVideoTo(own)
	st.frames(2)
	show := func() {
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: mainClip(t)[0], Orientation: -1})
	}
	show()
	st.memberState(0)
	st.frames(2)
	if got := st.keys(0); got != "IP" || st.tx().DroppedVoice != 2 {
		t.Errorf("packetized %s, want IP: the phone's 0 makes a 1:1 call voice", got)
	}
	st.l.videoState(meowcaller.VideoState{Raw: 1, Orientation: 4})
	show()
	st.l.RequestKeyframe()
	st.l.People().(*people).list[0].RequestKeyframe()
	if got := sink.got(); !slices.Equal(got, []string{"key frame", "off", "on", "key frame"}) || !slices.Equal(sink.turned(), []int{-1, 2}) {
		t.Errorf("the member's camera: %v, turned %v", got, sink.turned())
	}
	if got := st.f.got(); strings.Count(strings.Join(got, ","), "keyframe") != 1 || !slices.Contains(got, "keyframe") {
		t.Errorf("asked %v, want the 1:1 request once", got)
	}
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 1, Participants: []meowcaller.GroupCallParticipant{
		participant(memberLID, memberPN, "connected", 2), participant(peerLID, peerPN, "connected", 3)}})
	n := len(sink.got())
	show()
	if got := sink.got()[n-1:]; !slices.Equal(got, []string{"off"}) {
		t.Errorf("after the call turned into a group call: %v, want off and nothing after it", got)
	}
	if got := own.got(); len(got) != 0 {
		t.Errorf("the member's camera reached the call's own tile: %v", got)
	}
}

// The roster's counts come from meowcaller's state, never its numbers: a roster with
// a phone-number member logs no number (the line has none to log).
func TestRosterLineNamesNobody(t *testing.T) {
	var logs syncBuffer
	l := groupLeg(t, &logs)
	l.groupState(meowcaller.GroupCallState{TransactionID: 9, Participants: []meowcaller.GroupCallParticipant{
		participant(memberPN, memberPN, "connected", 3)}})
	noLeak(t, logs.Bytes())
	if !strings.Contains(logs.String(), `"connected_devices":1`) {
		t.Errorf("line %s", &logs)
	}
}

// OnParticipantAudio passes a packet on as meowcaller names it, besides AudioOut.
func TestLegParticipantAudio(t *testing.T) {
	l, f := newFakeLeg()
	defer l.finish("test over")
	var got []meowcaller.ParticipantAudioFrame
	l.OnParticipantAudio(func(f meowcaller.ParticipantAudioFrame) { got = append(got, f) })
	f.onVoice(meowcaller.ParticipantAudioFrame{Device: memberLID, SequenceNumber: 7, PCM: []float32{0.5}})
	if len(got) != 1 || got[0].Device != memberLID || got[0].SequenceNumber != 7 || len(got[0].PCM) != 1 {
		t.Errorf("got %+v", got)
	}
	if rx, _ := l.Stats(); rx.In != 1 {
		t.Errorf("%d samples in AudioOut, want 1", rx.In)
	}
}
