package wa

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// Calling a group whose call runs, and calls that WhatsApp's server refuses (D90), through
// the real whatsmeow and meowcaller.

// joiner is the session's real dialer, with the calls to it recorded and, if err is set,
// JoinGroupCall failing with it.
type joiner struct {
	dialer
	got []string
	err error
	// placing runs while a new call is being placed: after its offer, before we have it.
	placing func()
	checks  atomic.Int32
}

func (j *joiner) JoinGroupCall(ctx context.Context, callID string, creator types.JID) (*meowcaller.Call, error) {
	j.got = append(j.got, "join "+callID+" "+creator.String())
	if j.err != nil {
		return nil, j.err
	}
	return j.dialer.JoinGroupCall(ctx, callID, creator)
}

func (j *joiner) GroupCallWithOptions(ctx context.Context, targets []string, opts meowcaller.GroupCallOptions) (*meowcaller.Call, error) {
	j.got = append(j.got, "new")
	call, err := j.dialer.GroupCallWithOptions(ctx, targets, opts)
	if j.placing != nil {
		j.placing()
	}
	return call, err
}

func (j *joiner) CheckGroupCall(ctx context.Context, callID string, creator types.JID) error {
	j.checks.Add(1)
	return j.dialer.CheckGroupCall(ctx, callID, creator)
}

func (j *joiner) take() (got []string) { got, j.got = j.got, nil; return got }

// engine is a field of meowcaller's engine.
func (f *fixture) engine(t *testing.T, field string) reflect.Value {
	return unexported(t, unexported(t, f.sess.Calls, "eng").Interface(), field)
}

// rejoinFixture is a fixture that can place calls to the caller and the member, and whose
// lobby query gets roster as its answer.
func rejoinFixture(t *testing.T, roster func(callID string) waBinary.Node) (*fixture, *joiner, *[]waBinary.Node) {
	f := newFixture(t, nil)
	var sent []waBinary.Node
	f.engine(t, "sendCallNode").Set(reflect.ValueOf(func(_ context.Context, n waBinary.Node) error {
		sent = append(sent, n)
		return nil
	}))
	f.engine(t, "requestCallNode").Set(reflect.ValueOf(func(_ context.Context, n waBinary.Node, _ string) (*waBinary.Node, error) {
		info := roster(n.GetChildren()[0].Attrs["call-id"].(string))
		return &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "type": "lobby"}, Content: []waBinary.Node{info}}, nil
	}))
	cache := unexported(t, f.sess.WA, "userDevicesCache")
	for user, dev := range map[types.JID]types.JID{ownLID.ToNonAD(): ownLID, peerLID: peerDev, memberLID: deviceOf(memberLID, 1)} {
		entry := reflect.New(cache.Type().Elem())
		unexported(t, entry.Interface(), "devices").Set(reflect.ValueOf([]types.JID{dev}))
		cache.SetMapIndex(reflect.ValueOf(user), entry.Elem())
	}
	j := &joiner{dialer: f.sess.dial}
	f.sess.dial = j
	return f, j, &sent
}

// running is a lobby's roster of callID: the caller connected, us invited.
func running(callID string) waBinary.Node {
	n := inviteRoster("4", "invited")
	n.Attrs["call-id"], n.Attrs["call-creator"] = callID, peerLID
	return n
}

func (f *fixture) refuse(t *testing.T, sent waBinary.Node, code string) {
	h := unexported(t, f.sess.WA, "nodeHandlers").MapIndex(reflect.ValueOf("ack"))
	h.Call([]reflect.Value{reflect.ValueOf(context.Background()), reflect.ValueOf(
		&waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "id": sent.Attrs["id"], "error": code}})})
}

func (f *fixture) dialGroup(t *testing.T) (*Leg, error) {
	t.Helper()
	return f.sess.DialGroup(t.Context(), newGroup, []types.JID{peerLID, memberLID}, false, f.sess.log)
}

func tags(sent []waBinary.Node) string {
	var out []string
	for _, n := range sent {
		out = append(out, n.GetChildren()[0].Tag)
	}
	return strings.Join(out, " ")
}

// What we learn of a group's running call, from which DialGroup goes back in: the call we
// placed, every offer with a roster, also one that does not ring here, and a notice; not a
// voice chat, a 1:1 offer that names a group, nor a call that ended.
func TestRunningCall(t *testing.T) {
	invited := inviteRoster("3", "invited")
	ownPhone := types.JID{User: ownLID.User, Server: ownLID.Server}
	notice := func(attrs waBinary.Attrs) *waBinary.Node {
		n := stanza("offer_notice", "C1", peerDev, attrs)
		return n
	}
	for _, c := range []struct {
		name string
		do   func(f *fixture)
		want string // DialGroup's calls
	}{
		{"nothing", func(*fixture) {}, "new"},
		{"it rings", func(f *fixture) { f.receive(f.offer(t, "C1", time.Now(), nil, groupRoster(newGroup))) }, "join C1 " + peerLID.String()},
		{"it only runs", func(f *fixture) { f.receive(f.offer(t, "C1", time.Now(), nil, invited)) }, "join C1 " + peerLID.String()},
		{"our phone's call", func(f *fixture) {
			f.receive(f.offer(t, "C1", time.Now(), waBinary.Attrs{"call-creator": ownPhone}, invited))
		}, "join C1 " + ownPhone.String()},
		{"a notice", func(f *fixture) {
			f.receive(notice(waBinary.Attrs{"group-jid": newGroup, "media": "audio", "type": "group"}))
		},
			"join C1 " + peerLID.String()},
		{"a voice chat", func(f *fixture) {
			f.receive(f.offer(t, "C1", time.Now(), waBinary.Attrs{"lightweight": "1"}, invited))
		}, "new"},
		{"a 1:1 call", func(f *fixture) { f.receive(f.offer(t, "C1", time.Now(), waBinary.Attrs{"group-jid": newGroup})) }, "new"},
		{"another group's", func(f *fixture) { f.receive(f.offer(t, "C1", time.Now(), nil, groupRoster(oldGroup))) }, "new"},
		{"an ended-shaped offer", func(f *fixture) {
			f.receive(f.offer(t, "C1", time.Now(), waBinary.Attrs{"is_call_ended": "1"}, invited))
		}, "new"},
		{"it ended", func(f *fixture) {
			f.receive(f.offer(t, "C1", time.Now(), nil, invited))
			f.receive(stanza("terminate", "C1", types.NewJID("C1", callServer), waBinary.Attrs{"reason": "group_call_ended"}))
		}, "new"},
		{"another call ended", func(f *fixture) {
			f.receive(f.offer(t, "C1", time.Now(), nil, invited))
			f.receive(stanza("terminate", "C0", types.NewJID("C0", callServer), waBinary.Attrs{"reason": "group_call_ended"}))
		}, "join C1 " + peerLID.String()},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, j, _ := rejoinFixture(t, running)
			f.sess.OnIncomingCall(func(Offer) {}) // nobody bridges it: it rings on the phone only
			c.do(f)
			l, err := f.dialGroup(t)
			if err != nil {
				t.Fatalf("%v\n%s", err, f.logs)
			}
			defer l.finish("test over")
			if got := j.take(); !slices.Equal(got, []string{c.want}) {
				t.Errorf("dialled %q, want %q", got, c.want)
			}
			noLeak(t, f.logs.Bytes())
		})
	}
}

// Step 20 of the test of 2026-12-27: we place a group call, leave it while it runs and call
// again. We go into the same call with one accept, and are in it once a roster has us
// connected, not at one of before; leaving again is told.
func TestRejoinOwnCall(t *testing.T) {
	f, j, sent := rejoinFixture(t, running)
	first, err := f.dialGroup(t)
	if err != nil {
		t.Fatal(err)
	}
	id := first.CallID()
	first.Hangup("everyone left")
	if got := tags(*sent); got != "offer terminate" {
		t.Fatalf("the first call sent %q", got)
	}
	*sent, j.got = nil, nil
	l, err := f.dialGroup(t)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := j.take(), "join "+id+" "+ownLID.String(); !slices.Equal(got, []string{want}) || l.CallID() != id {
		t.Errorf("dialled %q for %s, want %q", got, l.CallID(), want)
	}
	if got := tags(*sent); got != "accept" {
		t.Errorf("going back in sent %q", got)
	}
	if !l.group || l.People() == nil || accepted(l) {
		t.Errorf("group %v, accepted %v", l.group, accepted(l))
	}
	update := func(roster waBinary.Node) {
		n := stanza("group_update", id, types.NewJID(id, callServer), nil)
		n.Content.([]waBinary.Node)[0].Content = []waBinary.Node{roster}
		f.receiveRaw(t, n)
	}
	update(inviteRoster("5", "invited"))
	if accepted(l) {
		t.Error("accepted by a roster we are not in")
	}
	update(inviteRoster("6", "connected", ownLID))
	if !accepted(l) || l.AcceptedBy() != AcceptedByRoster || isDone(l) {
		t.Errorf("accepted %v by %q", accepted(l), l.AcceptedBy())
	}
	*sent = nil
	l.Hangup("everyone left")
	if got := tags(*sent); !strings.HasSuffix(got, "terminate") || l.Refused() {
		t.Errorf("leaving sent %q, refused %v", got, l.Refused())
	}
	if len(f.lines(t, "going back into the running group call")) != 1 {
		t.Error("no line about going back in")
	}
	noLeak(t, f.logs.Bytes())
}

// What follows a join that does not work: a call that is over gives way to a new one; after
// any other error nobody is rung, and only WhatsApp's silence makes the next try a new call.
func TestRejoinFails(t *testing.T) {
	for _, c := range []struct {
		name        string
		err         error
		first, next []string
	}{
		{"over", meowcaller.ErrGroupCallOver, []string{"join", "new"}, []string{"join", "new"}},
		{"unknown", fmt.Errorf("%w (no answer)", meowcaller.ErrGroupCallUnknown), []string{"join"}, []string{"new"}},
		{"not sent", errors.New("to " + memberPN.String()), []string{"join"}, []string{"join"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, j, _ := rejoinFixture(t, running)
			f.receive(f.offer(t, "C1", time.Now(), nil, inviteRoster("3", "invited")))
			j.err = c.err
			kinds := func() []string {
				got := j.take()
				for i := range got {
					got[i], _, _ = strings.Cut(got[i], " ")
				}
				return got
			}
			l, err := f.dialGroup(t)
			if (err == nil) != (len(c.first) == 2) || (l == nil) != (err != nil) {
				t.Fatalf("leg %v, error %v", l, err)
			}
			if err != nil {
				noLeak(t, []byte(err.Error()))
				if c.name == "unknown" && !strings.HasSuffix(err.Error(), "Nobody was called; the next try places a new call") {
					t.Errorf("error %v", err)
				}
			} else {
				l.Hangup("over")
			}
			if got := kinds(); !slices.Equal(got, c.first) {
				t.Errorf("dialled %q, want %q", got, c.first)
			}
			if l, _ := f.dialGroup(t); l != nil {
				l.finish("test over")
			}
			if got := kinds(); !slices.Equal(got, c.next) {
				t.Errorf("then dialled %q, want %q", got, c.next)
			}
		})
	}
}

// A refusal whose ack names no call ends the leg at once, as Refused, with a reason for the
// notice: of a group's or a contact's offer, and of the accept of a rejoin.
func TestRefusedByServer(t *testing.T) {
	const hint = "join it in the WhatsApp app"
	for _, c := range []struct {
		name, code, reason string
		dial               func(f *fixture) (*Leg, error)
	}{
		{"group", "411", "refused by the server (411); this group may already have a running call: " + hint,
			func(f *fixture) (*Leg, error) { return f.dialGroup(t) }},
		{"group, another code", "500", "refused by the server (500)", func(f *fixture) (*Leg, error) { return f.dialGroup(t) }},
		{"contact", "411", "refused by the server (411)", func(f *fixture) (*Leg, error) {
			f.sess.OnIncomingCall(func(Offer) {})
			f.receive(f.offer(t, "C0", time.Now(), nil)) // gives us a session with their device
			return f.sess.Dial(t.Context(), peerLID, false, f.sess.log)
		}},
		{"rejoin", "500", "could not go back into the running group call: refused by the server (500); " + hint,
			func(f *fixture) (*Leg, error) {
				f.receive(f.offer(t, "C1", time.Now(), nil, inviteRoster("3", "invited")))
				return f.dialGroup(t)
			}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, _, sent := rejoinFixture(t, running)
			l, err := c.dial(f)
			if err != nil {
				t.Fatalf("%v\n%s", err, f.logs)
			}
			defer l.finish("test over")
			f.refuse(t, (*sent)[len(*sent)-1], c.code)
			if !isDone(l) || !l.Refused() || l.EndReason() != c.reason {
				t.Errorf("done %v, refused %v, reason %q", isDone(l), l.Refused(), l.EndReason())
			}
		})
	}
}

// A new call that the server refused is no hint of a running one, nor does it replace the hint
// of the call that runs, named before our own offer was out or before its refusal. A refused
// rejoin keeps its hint: WhatsApp had just said that the call runs.
func TestRefusedIsNotRunning(t *testing.T) {
	const join = "join C1"
	for _, c := range []struct {
		name string
		do   func(t *testing.T, f *fixture, j *joiner, offer, refuse func()) (*Leg, error)
		ends bool // before DialGroup returns
		next string
	}{
		{"nothing else known", func(t *testing.T, f *fixture, _ *joiner, _, refuse func()) (*Leg, error) {
			l, err := f.dialGroup(t)
			refuse()
			return l, err
		}, false, "new"},
		{"refused at once", func(t *testing.T, f *fixture, j *joiner, _, refuse func()) (*Leg, error) {
			j.placing = refuse
			return f.dialGroup(t)
		}, true, "new"},
		{"another is offered while ours goes out", func(t *testing.T, f *fixture, j *joiner, offer, refuse func()) (*Leg, error) {
			j.placing = offer
			l, err := f.dialGroup(t)
			refuse()
			return l, err
		}, false, join},
		{"another is offered before the refusal", func(t *testing.T, f *fixture, _ *joiner, offer, refuse func()) (*Leg, error) {
			l, err := f.dialGroup(t)
			offer()
			refuse()
			return l, err
		}, false, join},
		{"a rejoin", func(t *testing.T, f *fixture, _ *joiner, offer, refuse func()) (*Leg, error) {
			offer()
			l, err := f.dialGroup(t)
			refuse()
			return l, err
		}, false, join},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, j, sent := rejoinFixture(t, running)
			l, err := c.do(t, f, j,
				func() { f.receive(f.offer(t, "C1", time.Now(), nil, inviteRoster("3", "invited"))) },
				func() { f.refuse(t, (*sent)[len(*sent)-1], "411") })
			if (err != nil) != c.ends || err == nil && !l.Refused() {
				t.Fatalf("leg %v, error %v\n%s", l, err, f.logs)
			}
			j.placing = nil
			j.take()
			if l, err = f.dialGroup(t); err != nil {
				t.Fatal(err)
			}
			defer l.finish("test over")
			if got := j.take(); len(got) != 1 || !strings.HasPrefix(got[0], c.next) {
				t.Errorf("then dialled %q, want %q", got, c.next)
			}
		})
	}
}

// A rejoin counts as failed however it ends before we are in the call, and later when it
// never got media; not when we end it, or once it ran.
func TestRejoinEnds(t *testing.T) {
	for _, c := range []struct {
		reason   string
		accepted bool
		failed   bool
		says     string
	}{
		{"no_media", false, true, "could not go back into the running group call: WhatsApp gave us no key or no relay for it; join it in the WhatsApp app"},
		{"no_media", true, true, "could not go back into the running group call: WhatsApp gave us no key or no relay for it; join it in the WhatsApp app"},
		{"group_call_ended", false, true, "could not go back into the running group call: it has ended"},
		{"group_call_ended", true, false, "group_call_ended"},
		{"media_lost", true, false, "media_lost"},
	} {
		l, _ := newFakeCallLeg(&fakeCall{}, zerolog.Nop())
		l.setGroup(testLID)
		l.rejoins = true
		if c.accepted {
			l.acceptBy(AcceptedByRoster)
		}
		l.remoteEnd(c.reason)
		if l.Refused() != c.failed || l.EndReason() != c.says {
			t.Errorf("%s, accepted %v: refused %v, reason %q", c.reason, c.accepted, l.Refused(), l.EndReason())
		}
	}
	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.Nop())
	l.rejoins, l.localReason = true, "everyone left"
	l.remoteEnd("hangup")
	if l.Refused() || l.EndReason() != "everyone left" {
		t.Errorf("ended here: refused %v, reason %q", l.Refused(), l.EndReason())
	}
}
