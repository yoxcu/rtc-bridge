package wa

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// A <reminder> comes through the real meowcaller and whatsmeow (D79) and is handed on once,
// with its group or the one of the call's last offer, and is a hint of the running call (D90) if
// it names the creator and is no voice chat's; not if our account is in the call, nor
// a replayed one. Its line shows the stanza's shape, with no number, group or name, and
// nothing is sent.
func TestReminder(t *testing.T) {
	nameless := groupRoster(newGroup)
	delete(nameless.Attrs, "group-jid")
	for _, c := range []struct {
		name    string
		roster  waBinary.Node
		offered bool // the call was offered before
		chat    bool // that offer was a voice chat's
		nobody  bool // it names no creator
		app     bool // DialGroup would not go into the call
		age     time.Duration
		self    string
		ignored string
	}{
		{name: "of a running call", roster: groupRoster(newGroup), self: "outgoing"},
		{name: "without the group, offered before", roster: nameless, offered: true, self: "outgoing"},
		{name: "of a voice chat", roster: groupRoster(newGroup), offered: true, chat: true, self: "outgoing", app: true},
		{name: "without the creator", roster: groupRoster(newGroup), nobody: true, self: "outgoing", app: true},
		{name: "without the creator, offered before", roster: groupRoster(newGroup), offered: true, nobody: true, self: "outgoing"},
		{name: "without the group", roster: nameless, self: "outgoing", ignored: "it names no call of a group"},
		{name: "we are in the call", roster: inviteRoster("4", "connected", ownLID), self: "connected", ignored: "our account is in the call"},
		{name: "replayed", roster: groupRoster(newGroup), age: time.Hour, self: "outgoing", ignored: "stale (replayed after being offline)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, nil)
			var got []string
			f.sess.OnReminder(func(callID string, group types.JID, joinable bool) {
				if group != newGroup {
					t.Errorf("group %v", group)
				}
				if joinable == c.app {
					t.Errorf("joinable %v", joinable)
				}
				got = append(got, callID)
			})
			var attrs waBinary.Attrs
			if c.chat {
				attrs = waBinary.Attrs{"lightweight": "1"}
			}
			if c.offered {
				invited := groupRoster(newGroup)
				invited.Content.([]waBinary.Node)[1].Attrs["state"] = "invited" // us: it does not ring
				f.receive(f.offer(t, "C1", time.Now(), attrs, invited))
			}
			sent := f.recordSends(t)
			n := stanza("reminder", "C1", memberPN, waBinary.Attrs{"kind": "wave", "who": "Zoë", "caller_name": "zoe", "phone": memberPN.User})
			n.Attrs["t"], n.Attrs["notify"] = strconv.FormatInt(time.Now().Add(-c.age).Unix(), 10), "zoe"
			n.Content.([]waBinary.Node)[0].Content = []waBinary.Node{c.roster}
			creator := peerLID
			if c.nobody {
				delete(n.Content.([]waBinary.Node)[0].Attrs, "call-creator")
				creator = types.EmptyJID
			}
			f.receiveRaw(t, n)
			if want := map[bool][]string{true: {"C1"}}[c.ignored == ""]; !slices.Equal(got, want) {
				t.Errorf("handed on %q, want %q", got, want)
			}
			lines := f.lines(t, "whatsapp call reminder")
			if len(lines) != 1 || lines[0]["level"] != "info" || lines[0]["self"] != c.self || lines[0]["ignored"] != c.ignored ||
				lines[0]["creator"] != MaskJID(creator, types.EmptyJID) || lines[0]["users"] != 3.0 {
				t.Fatalf("lines %v", lines)
			}
			shape := lines[0]["stanza"].(string)
			for _, s := range []string{"<call ", " notify ", " who ", " caller_name ", "<reminder ", "kind=wave", "<group_info ", "transaction-id="} {
				if !strings.Contains(shape, s) {
					t.Errorf("the shape %s lacks %q", shape, s)
				}
			}
			if strings.Contains(strings.ToLower(f.logs.String()), "zo") {
				t.Errorf("a name is logged: %s", shape)
			}
			if got := sent.take(); slices.ContainsFunc(got, func(s string) bool { return !strings.HasPrefix(s, "<ack") }) {
				t.Errorf("sent %q", got)
			}
			want := runningCall{"C1", peerLID}
			if c.app || c.ignored != "" {
				want = runningCall{}
			}
			if got := f.sess.runningIn(newGroup); got != want {
				t.Errorf("the running call is %v, want %v", got, want)
			}
			noLeak(t, f.logs.Bytes())
		})
	}
}

// Who a running group call's roster names, by the IDs of its People, and the ring of one of
// them; nobody before the call runs, and in no 1:1 call.
func TestMembers(t *testing.T) {
	pt := newPeopleTest(t)
	st := meowcaller.GroupCallState{TransactionID: 1, Participants: []meowcaller.GroupCallParticipant{
		participant(memberPN, types.EmptyJID, "connected", 2), participant(peerLID, types.EmptyJID, "invited", -1),
		participant(types.NewJID("31", types.HiddenUserServer), types.EmptyJID, "outgoing", -1),
		participant(types.NewJID("32", types.HiddenUserServer), types.EmptyJID, "receipt", -1)}}
	us := participant(ownLID, types.EmptyJID, "connected", 1)
	us.Self = true
	st.Participants = append(st.Participants, us)
	pt.f.roster = st
	pt.l.groupState(st)
	if in, ringing, out := pt.l.Members(); in != nil || ringing != nil || out != nil {
		t.Errorf("before the call runs: %q %q %q", in, ringing, out)
	}
	pt.f.phase = meowcaller.CallPhaseActive
	in, ringing, out := pt.l.Members()
	if !slices.Equal(in, []string{memberLID.String()}) || !slices.Equal(ringing, []string{"31@lid", "32@lid"}) ||
		!slices.Equal(out, []string{peerLID.String()}) {
		t.Errorf("in %q, ringing %q, out %q", in, ringing, out)
	}
	if id := pt.l.People().Connected()[0].ID(); id != in[0] {
		t.Errorf("People names them %q", id)
	}
	if err := pt.l.RingMember(t.Context(), out[0]); err != nil || !slices.Contains(pt.f.got(), "ring "+peerLID.String()) {
		t.Errorf("ring: %v, %q", err, pt.f.got())
	}
	pt.f.ringErr = &leakyError{}
	if err := pt.l.RingMember(t.Context(), out[0]); err == nil || strings.Contains(err.Error(), memberPN.User) {
		t.Errorf("error %v", err)
	}

	one, f := newFakeCallLeg(&fakeCall{roster: st, phase: meowcaller.CallPhaseActive}, pt.l.log)
	defer one.finish("test over")
	if in, ringing, out := one.Members(); in != nil || ringing != nil || out != nil {
		t.Errorf("a 1:1 call: %q %q %q %v", in, ringing, out, f)
	}
}

type leakyError struct{}

func (*leakyError) Error() string { return "no devices for " + memberPN.String() }
