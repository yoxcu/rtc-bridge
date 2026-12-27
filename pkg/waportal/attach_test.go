package waportal

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// realSession is a wa.Session with the real whatsmeow and meowcaller, whose stanzas are kept
// instead of sent.
type realSession struct {
	*wa.Session
	own types.JID

	mu   sync.Mutex
	sent []string // the stanzas' tags
}

func newRealSession(t *testing.T) *realSession {
	r := &realSession{own: types.JID{User: "100000001", Device: 1, Server: types.HiddenUserServer}}
	pnDevice := types.NewADJID(number, 0, 1)
	ik, none := keys.NewKeyPair(), &store.NoopStore{}
	cli := whatsmeow.NewClient(&store.Device{NoiseKey: keys.NewKeyPair(), IdentityKey: ik, SignedPreKey: ik.CreateSignedPreKey(1),
		ID: &pnDevice, LID: r.own, Log: waLog.Noop,
		Identities: none, Sessions: none, PreKeys: none, SenderKeys: none, AppStateKeys: none, AppState: none, Contacts: none,
		ChatSettings: none, MsgSecrets: none, PrivacyTokens: none, NCTSalt: none, EventBuffer: none, LIDs: none, Container: none,
	}, waLog.Noop)
	cli.SynchronousAck = true
	s, err := wa.Attach(cli, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	r.Session = s
	send := reflect.ValueOf(s.Calls).Elem().FieldByName("eng").Elem().FieldByName("sendCallNode")
	reflect.NewAt(send.Type(), unsafe.Pointer(send.UnsafeAddr())).Elem().Set(reflect.ValueOf(
		func(_ context.Context, n waBinary.Node) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.sent = append(r.sent, n.GetChildren()[0].Tag)
			return nil
		}))
	return r
}

func (r *realSession) tags() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent)
}

// offered is the stanza of a group call CALL1 that someone else started in group.
func (r *realSession) offered(t *testing.T) {
	caller := types.JID{User: "200000002", Device: 3, Server: types.HiddenUserServer}
	person := func(jid types.JID, state string, devices ...waBinary.Node) waBinary.Node {
		n := waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid.ToNonAD(), "state": state}}
		if devices != nil {
			n.Content = devices
		}
		return n
	}
	r.WA.DangerousInternals().HandleCallEvent(t.Context(), &waBinary.Node{Tag: "call",
		Attrs: waBinary.Attrs{"from": caller, "id": "S1", "t": strconv.FormatInt(time.Now().Unix(), 10)},
		Content: []waBinary.Node{{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "CALL1", "call-creator": caller},
			Content: []waBinary.Node{{Tag: "group_info", Attrs: waBinary.Attrs{"transaction-id": "1", "media": "audio",
				"connected-limit": "32", "joinable": "1", "group-jid": group}, Content: []waBinary.Node{
				person(caller, "connected", waBinary.Node{Tag: "device", Attrs: waBinary.Attrs{"jid": caller, "pid": "1"}}),
				person(r.own, "outgoing"),
				person(types.NewJID("300000003", types.HiddenUserServer), "outgoing")}}}}}})
}

// deps are a hub's bridge: one group portal, an empty bridge DB.
type deps struct {
	mu    sync.Mutex
	peers []string // Inbound's
}

func (d *deps) Inbound(_ context.Context, _ portal.LoginKey, peer string) (*portal.Room, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.peers = append(d.peers, peer)
	return &portal.Room{ID: "!g:hs", Owner: "@alice:hs", Peer: peer, Group: true, Name: "Group"}, nil
}

func (d *deps) asked() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.peers)
}

func (*deps) Outbound(context.Context, id.RoomID, id.UserID) (*portal.Room, portal.LoginKey, error) {
	return nil, "", nil
}
func (*deps) Member(context.Context, portal.LoginKey, id.RoomID, string) (id.UserID, error) {
	return "", portal.ErrNoLogin
}
func (*deps) Get(context.Context, string) (string, error) { return "", nil }
func (*deps) Set(context.Context, string, string) error   { return nil }
func (*deps) Delete(context.Context, string) error        { return nil }

// syncBuffer is the hub's log.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) count(what string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Count(s.b.String(), what)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

// free reports whether h would bridge a call of l now: it offers one whose leg fails, which
// leaves nothing behind.
func free(h *portal.Hub, l *portal.Login) (ok bool) {
	defer func() { ok = recover() != nil }()
	h.Offer(context.Background(), l, portal.Offer{CallID: "PROBE", Peer: group.String(),
		NewLeg: func(zerolog.Logger) bridge.InboundLeg { panic("free") }})
	return false
}

// A group call from its stanza to the hub: it is offered with its group as the peer, and one
// that we stop ringing for (here the homeserver is down, so it never rings) is dropped
// without a word to WhatsApp: offered again, it is a new call (D76, portal.LocalEnder).
func TestGroupOfferThroughAttach(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	defer down.Close()
	d, logs, s := &deps{}, &syncBuffer{}, newRealSession(t)
	h := portal.New(Network, portal.Config{Enabled: true, GroupCalls: portal.GroupCalls{Users: []id.UserID{"@alice:hs"}, Multi: true}},
		portal.Deps{NewClient: func(u id.UserID) *mautrix.Client {
			cli, err := mautrix.NewClient(down.URL, u, "token")
			if err != nil {
				panic(err)
			}
			return cli
		}, Bot: "@bot:hs", Resolver: d, KV: d}, zerolog.New(logs))
	l := attach(h, "k", "login", "@alice:hs", s.Session)
	defer h.Detach("k")
	for n := 1; n <= 2; n++ {
		// The first offer has to wait for the startup sweep, the second for the first's end.
		waitFor(t, "the login to be free", func() bool { return free(h, l) })
		before := len(d.asked())
		s.offered(t)
		if got := d.asked()[before:]; !slices.Equal(got, []string{group.String()}) || !h.Bridged("login", "CALL1") {
			t.Fatalf("offer %d: the hub looked up %q, bridged %v", n, got, h.Bridged("login", "CALL1"))
		}
		waitFor(t, "the call's end", func() bool { return logs.count(`"message":"call over"`) == n })
	}
	if got := s.tags(); slices.Contains(got, "accept") || slices.Contains(got, "terminate") || slices.Contains(got, "reject") {
		t.Errorf("sent %q", got)
	}
}

// A reminder reaches the hub with its group as the peer (D79); it is no call: nothing is bridged.
func TestReminderThroughAttach(t *testing.T) {
	d, logs, s := &deps{}, &syncBuffer{}, newRealSession(t)
	h := portal.New(Network, portal.Config{Enabled: true}, portal.Deps{Bot: "@bot:hs", Resolver: d, KV: d}, zerolog.New(logs))
	attach(h, "k", "login", "@alice:hs", s.Session)
	defer h.Detach("k")
	s.WA.DangerousInternals().HandleCallEvent(t.Context(), &waBinary.Node{Tag: "call",
		Attrs: waBinary.Attrs{"from": types.NewJID("CALL1", "call"), "id": "S1", "t": strconv.FormatInt(time.Now().Unix(), 10)},
		Content: []waBinary.Node{{Tag: "reminder", Attrs: waBinary.Attrs{"call-id": "CALL1"},
			Content: []waBinary.Node{{Tag: "group_info", Attrs: waBinary.Attrs{"group-jid": group}}}}}})
	waitFor(t, "the hub's answer", func() bool { return logs.count("group call reminder: no notice") == 1 }) // nobody is listed
	if got := d.asked(); !slices.Equal(got, []string{group.String()}) || h.Bridged("login", "CALL1") {
		t.Errorf("the hub looked up %q, bridged %v", got, h.Bridged("login", "CALL1"))
	}
}

// The leg of such an offer sends the one accept at the answer, and leaving the one terminate;
// when they come is the hub's (portal's TestGroupOffer).
func TestGroupOfferLeg(t *testing.T) {
	s := newRealSession(t)
	var o portal.Offer
	var leg bridge.InboundLeg
	s.OnIncomingCall(func(in wa.Offer) { o = offer(s.Session, in); leg = o.NewLeg(zerolog.Nop()) })
	s.offered(t)
	if o.CallID != "CALL1" || o.Peer != group.String() || o.Video || time.Since(o.At).Abs() > time.Minute {
		t.Fatalf("offer %+v", o)
	}
	waitFor(t, "the preaccept", func() bool { return len(s.tags()) > 0 })
	if got := s.tags(); !slices.Equal(got, []string{"preaccept"}) {
		t.Errorf("while it rings %q were sent", got)
	}
	if err := leg.Answer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the accept", func() bool { return slices.Contains(s.tags(), "accept") })
	leg.Hangup("everyone left the Matrix call")
	<-leg.Done()
	if got := s.tags(); !slices.Equal(got, []string{"preaccept", "accept", "terminate"}) {
		t.Errorf("sent %q", got)
	}
}
