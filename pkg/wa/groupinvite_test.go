package wa

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
)

// A group call that others started (D76), through the real whatsmeow and meowcaller.

// inviteRoster is groupRoster at transaction tx with our account's entry in state and one
// device per own, a device's PID 7 if connected.
func inviteRoster(tx, state string, own ...types.JID) waBinary.Node {
	n := groupRoster(newGroup)
	n.Attrs["transaction-id"] = tx
	us := waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": ownLID.ToNonAD(), "state": state}}
	var devices []waBinary.Node
	for _, d := range own {
		attrs := waBinary.Attrs{"jid": d}
		if state == "connected" {
			attrs["pid"] = "7"
		}
		devices = append(devices, waBinary.Node{Tag: "device", Attrs: attrs})
	}
	if devices != nil {
		us.Content = devices
	}
	kids := slices.Clone(n.Content.([]waBinary.Node))
	kids[1] = us
	n.Content = kids
	return n
}

// update delivers a group_update with roster.
func (f *fixture) update(t *testing.T, roster waBinary.Node) {
	t.Helper()
	n := stanza("group_update", "C1", types.NewJID("C1", callServer), nil)
	n.Content.([]waBinary.Node)[0].Content = []waBinary.Node{roster}
	f.receiveRaw(t, n)
}

// A group offer reaches fn with its group, which the stanza names itself or in its roster;
// a 1:1 offer that names a group stays the caller's.
func TestGroupOffer(t *testing.T) {
	nameless := groupRoster(newGroup)
	delete(nameless.Attrs, "group-jid")
	invited := groupRoster(newGroup)
	invited.Content.([]waBinary.Node)[1].Attrs["state"] = "invited" // us
	for _, c := range []struct {
		name  string
		attrs waBinary.Attrs
		extra []waBinary.Node
		group types.JID
		none  bool
	}{
		{name: "named by its roster", extra: []waBinary.Node{groupRoster(newGroup)}, group: newGroup},
		{name: "named by the offer", attrs: waBinary.Attrs{"group-jid": newGroup}, extra: []waBinary.Node{nameless}, group: newGroup},
		{name: "not named", extra: []waBinary.Node{nameless}, none: true},
		{name: "a voice chat", attrs: waBinary.Attrs{"lightweight": "1"}, extra: []waBinary.Node{groupRoster(newGroup)}, none: true},
		{name: "our phone's own call", attrs: waBinary.Attrs{"call-creator": types.JID{User: ownLID.User, Server: ownLID.Server}},
			extra: []waBinary.Node{groupRoster(newGroup)}, none: true},
		{name: "running, not ringing us", extra: []waBinary.Node{invited}, none: true},
		{name: "1:1, naming a group", attrs: waBinary.Attrs{"group-jid": newGroup}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, nil)
			f.recordSends(t)
			var got []Offer
			f.sess.OnIncomingCall(func(o Offer) { got = append(got, o) })
			f.receive(f.offer(t, "C1", time.Now(), c.attrs, c.extra...))
			if c.none {
				if len(got) != 0 {
					t.Fatalf("surfaced for %v", got[0].Group)
				}
				return
			}
			chat := c.group
			if chat.IsEmpty() {
				chat = peerLID
			}
			if len(got) != 1 || got[0].Group != c.group || got[0].Chat() != chat {
				t.Fatalf("offers %+v, want one for %v:\n%s", got, chat, f.logs)
			}
			noLeak(t, f.logs.Bytes())
		})
	}
}

// A group call that nobody bridges, refused by admit or by fn, is dropped without a word to
// WhatsApp, so that the same call offered again comes to fn again; so does one whose leg
// ended locally. A live leg keeps the call, and a 1:1 call stays known.
func TestGroupOfferNotBridged(t *testing.T) {
	for _, c := range []struct {
		name   string
		group  bool
		attrs  waBinary.Attrs
		wire   bool
		end    bool // the leg ends locally before the repeat
		calls  int  // of fn, after two offers
		phase  meowcaller.CallPhase
		repeat bool // the second offer is a repeat for meowcaller: no second preaccept
	}{
		{name: "fn leaves it", group: true, calls: 2, phase: meowcaller.CallPhaseEnded},
		{name: "admit refuses it", group: true, attrs: waBinary.Attrs{"lightweight": "1"}, calls: 0},
		{name: "its leg ended", group: true, wire: true, end: true, calls: 2, phase: meowcaller.CallPhaseEnded},
		{name: "its leg rings", group: true, wire: true, calls: 1, phase: meowcaller.CallPhaseRinging, repeat: true},
		{name: "1:1", calls: 1, phase: meowcaller.CallPhaseRinging, repeat: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, nil)
			sent := f.recordSends(t)
			var calls []*meowcaller.Call
			var legs []*Leg
			f.sess.OnIncomingCall(func(o Offer) {
				calls = append(calls, o.Call)
				if c.wire {
					legs = append(legs, f.sess.NewLeg(o.Call, DefaultRing, zerolog.Nop()))
				}
			})
			ring := func() {
				var extra []waBinary.Node
				if c.group {
					extra = append(extra, groupRoster(newGroup))
				}
				f.receive(f.offer(t, "C1", time.Now(), c.attrs, extra...))
			}
			ring()
			if c.end && !legs[0].EndLocally("ring timeout") {
				t.Fatal("the leg did not end")
			}
			if got := sent.take(); len(got) != 1 || !strings.Contains(got[0], "<preaccept") {
				t.Fatalf("the first offer: sent %q", got)
			}
			if c.phase != 0 && calls[0].State() != c.phase {
				t.Errorf("the call is %s", phaseName(calls[0].State()))
			}
			if c.group {
				ring()
				if got := len(sent.take()); got != map[bool]int{true: 0, false: 1}[c.repeat] {
					t.Errorf("the second offer: %d stanzas sent", got)
				}
			}
			if len(calls) != c.calls {
				t.Errorf("fn got %d calls, want %d", len(calls), c.calls)
			}
			f.sess.mu.Lock()
			defer f.sess.mu.Unlock()
			if live := len(f.sess.calls); live != map[bool]int{true: 1, false: 0}[c.repeat || c.wire] {
				t.Errorf("%d calls tracked", live)
			}
		})
	}
}

// The leg of a group call is a group's from the start; its members being connected, or its
// media, accepts nothing: the call is incoming. Answer sends the accept, leaving one
// terminate, and nothing else is sent (D76).
func TestGroupInviteLeg(t *testing.T) {
	f := newFixture(t, nil)
	sent := f.recordSends(t)
	var l *Leg
	f.sess.OnIncomingCall(func(o Offer) { l = f.sess.NewLeg(o.Call, DefaultRing, f.sess.log) })
	f.receive(f.offer(t, "C1", time.Now(), nil, groupRoster(newGroup)))
	if l == nil || !l.group || l.People() == nil {
		t.Fatalf("leg %+v", l)
	}
	if warn, _ := l.SilenceLimits(); warn != GroupSilenceWarn {
		t.Errorf("silence limit %s", warn)
	}
	if r := l.Roster(); r.Connected != 2 || r.Self != "outgoing" || r.Transaction != 3 {
		t.Errorf("the offer's roster: %+v", r)
	}
	l.mediaReady(time.Now())
	l.markAccepted()
	if accepted(l) || l.AcceptedBy() != "" || len(f.lines(t, "whatsapp peer accepted the call")) != 0 {
		t.Error("an incoming call was accepted by its members")
	}
	sent.take()
	if err := l.Answer(); err != nil {
		t.Fatal(err)
	}
	if got := sent.take(); len(got) != 1 || !strings.Contains(got[0], "<accept") {
		t.Errorf("the answer sent %q", got)
	}
	l.Hangup("max duration reached")
	if got := sent.take(); len(got) != 1 || !strings.Contains(got[0], `to="C1@call"><terminate `) || !isDone(l) || l.EndReason() != "max duration reached" {
		t.Errorf("leaving sent %q, reason %q", got, l.EndReason())
	}
	noLeak(t, f.logs.Bytes())
}

// A group call that rings here ends as answered elsewhere once a roster shows another
// device of our account in it, also the offer's own roster; nothing is sent. Our entry
// without such a device says nothing, and once we answered ours is there too.
func TestGroupCallAnsweredByOwnPhone(t *testing.T) {
	phone := types.JID{User: ownLID.User, Server: types.HiddenUserServer}
	pnPhone := types.NewADJID(ownJID.User, 0, 0)
	for _, c := range []struct {
		name     string
		offer    waBinary.Node
		update   waBinary.Node
		answered bool
		ends     bool
	}{
		{name: "the phone, by LID", update: inviteRoster("4", "connected", phone), ends: true},
		{name: "the phone, by number", update: inviteRoster("4", "connected", pnPhone), ends: true},
		{name: "the phone in the offer", offer: inviteRoster("3", "connected", phone), ends: true},
		{name: "the phone still rings", update: inviteRoster("4", "outgoing", phone)},
		{name: "connected without a device", update: inviteRoster("4", "connected")},
		{name: "this device", update: inviteRoster("4", "connected", ownLID)},
		{name: "the phone after our answer", update: inviteRoster("4", "connected", ownLID, phone), answered: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, nil)
			sent := f.recordSends(t)
			var l *Leg
			f.sess.OnIncomingCall(func(o Offer) { l = f.sess.NewLeg(o.Call, DefaultRing, f.sess.log) })
			first := c.offer
			if first.Tag == "" {
				first = groupRoster(newGroup)
			}
			f.receive(f.offer(t, "C1", time.Now(), nil, first))
			if c.answered {
				if err := l.Answer(); err != nil {
					t.Fatal(err)
				}
			}
			sent.take()
			if c.update.Tag != "" {
				f.update(t, c.update)
			}
			if isDone(l) != c.ends || c.ends && l.EndReason() != bridge.AnsweredElsewhere {
				t.Fatalf("done %v, reason %q:\n%s", isDone(l), l.EndReason(), f.logs)
			}
			if got := sent.take(); len(got) != 0 {
				t.Errorf("sent %q", got)
			}
			f.sess.mu.Lock()
			tracked := len(f.sess.calls)
			f.sess.mu.Unlock()
			if want := map[bool]int{true: 0, false: 1}[c.ends]; tracked != want {
				t.Errorf("%d calls tracked, want %d", tracked, want)
			}
			if lines := f.lines(t, "whatsapp group roster"); lines[len(lines)-1]["self"] != l.Roster().Self || l.Roster().Self == "" {
				t.Errorf("roster line %v", lines[len(lines)-1])
			}
			noLeak(t, f.logs.Bytes())
		})
	}
}

// accepted_elsewhere, in a terminate or, for a group call, in an ended-shaped offer, is
// our own other device's answer.
func TestAcceptedElsewhereReason(t *testing.T) {
	for _, group := range []bool{false, true} {
		for _, tag := range []string{"terminate", "offer"} {
			f := newFixture(t, nil)
			f.recordSends(t)
			var l *Leg
			f.sess.OnIncomingCall(func(o Offer) { l = f.sess.NewLeg(o.Call, DefaultRing, zerolog.Nop()) })
			var extra []waBinary.Node
			from := peerDev
			if group {
				extra, from = append(extra, groupRoster(newGroup)), types.NewJID("C1", callServer)
			}
			f.receive(f.offer(t, "C1", time.Now(), nil, extra...))
			f.receive(stanza(tag, "C1", from, waBinary.Attrs{"reason": "accepted_elsewhere", "terminate_reason": "accepted_elsewhere"}))
			if want := group || tag == "terminate"; isDone(l) != want || want && l.EndReason() != bridge.AnsweredElsewhere {
				t.Errorf("group %v, %s: done %v, reason %q", group, tag, isDone(l), l.EndReason())
			}
			l.finish("over")
		}
	}
}
