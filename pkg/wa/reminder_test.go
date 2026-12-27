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
// with its group or the one of the call's last offer; not if our account is in the call, nor
// a replayed one. Its line shows the stanza's shape, with no number, group or name, and
// nothing is sent.
func TestReminder(t *testing.T) {
	nameless := groupRoster(newGroup)
	delete(nameless.Attrs, "group-jid")
	for _, c := range []struct {
		name    string
		roster  waBinary.Node
		offered bool // the call was offered before
		age     time.Duration
		self    string
		ignored string
	}{
		{name: "of a running call", roster: groupRoster(newGroup), self: "outgoing"},
		{name: "without the group, offered before", roster: nameless, offered: true, self: "outgoing"},
		{name: "without the group", roster: nameless, self: "outgoing", ignored: "it names no call of a group"},
		{name: "we are in the call", roster: inviteRoster("4", "connected", ownLID), self: "connected", ignored: "our account is in the call"},
		{name: "replayed", roster: groupRoster(newGroup), age: time.Hour, self: "outgoing", ignored: "stale (replayed after being offline)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, nil)
			var got []string
			f.sess.OnReminder(func(callID string, group types.JID) {
				if group != newGroup {
					t.Errorf("group %v", group)
				}
				got = append(got, callID)
			})
			if c.offered {
				invited := groupRoster(newGroup)
				invited.Content.([]waBinary.Node)[1].Attrs["state"] = "invited" // us: it does not ring
				f.receive(f.offer(t, "C1", time.Now(), nil, invited))
			}
			sent := f.recordSends(t)
			n := stanza("reminder", "C1", memberPN, waBinary.Attrs{"kind": "wave", "who": "Zoë", "caller_name": "zoe", "phone": memberPN.User})
			n.Attrs["t"], n.Attrs["notify"] = strconv.FormatInt(time.Now().Add(-c.age).Unix(), 10), "zoe"
			n.Content.([]waBinary.Node)[0].Content = []waBinary.Node{c.roster}
			f.receiveRaw(t, n)
			if want := map[bool][]string{true: {"C1"}}[c.ignored == ""]; !slices.Equal(got, want) {
				t.Errorf("handed on %q, want %q", got, want)
			}
			lines := f.lines(t, "whatsapp call reminder")
			if len(lines) != 1 || lines[0]["level"] != "info" || lines[0]["self"] != c.self || lines[0]["ignored"] != c.ignored ||
				lines[0]["creator"] != peerLID.String() || lines[0]["users"] != 3.0 {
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
			noLeak(t, f.logs.Bytes())
		})
	}
}

// Who a running group call's roster names, by the IDs of its People, and the ring of one of
// them; nobody before the call runs, and in no 1:1 call.
func TestMembers(t *testing.T) {
	pt := newPeopleTest(t)
	st := meowcaller.GroupCallState{TransactionID: 1, Participants: []meowcaller.GroupCallParticipant{
		participant(memberPN, types.EmptyJID, "connected", 2), participant(peerLID, types.EmptyJID, "invited", -1)}}
	us := participant(ownLID, types.EmptyJID, "connected", 1)
	us.Self = true
	st.Participants = append(st.Participants, us)
	pt.f.roster = st
	pt.l.groupState(st)
	if in, out := pt.l.Members(); in != nil || out != nil {
		t.Errorf("before the call runs: %q %q", in, out)
	}
	pt.f.phase = meowcaller.CallPhaseActive
	in, out := pt.l.Members()
	if !slices.Equal(in, []string{memberLID.String()}) || !slices.Equal(out, []string{peerLID.String()}) {
		t.Errorf("in %q, out %q", in, out)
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
	if in, out := one.Members(); in != nil || out != nil {
		t.Errorf("a 1:1 call: %q %q %v", in, out, f)
	}
}

type leakyError struct{}

func (*leakyError) Error() string { return "no devices for " + memberPN.String() }
