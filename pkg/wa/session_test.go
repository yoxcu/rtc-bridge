package wa

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

var (
	ownJID   = types.NewADJID("4900000001", 0, 1)
	ownLID   = types.JID{User: "100000001", Device: 1, Server: types.HiddenUserServer}
	peerDev  = types.JID{User: "200000002", Device: 3, Server: types.HiddenUserServer} // the caller's phone
	peerLID  = peerDev.ToNonAD()
	peerPN   = types.NewJID("4917300000", types.DefaultUserServer)
	preKeyID = uint32(7)
)

func TestResolved(t *testing.T) {
	lid := types.NewJID("123456789", types.HiddenUserServer)
	if _, err := resolved("+4917312345", nil); err == nil || errors.Is(err, ErrNotOnWhatsApp) {
		t.Fatalf("empty response: %v", err)
	}
	_, err := resolved("+4917312345", []types.IsOnWhatsAppResponse{{JID: lid}})
	if !errors.Is(err, ErrNotOnWhatsApp) || err.Error() != "+4917312345 is not on WhatsApp" {
		t.Fatalf("not on WhatsApp: %v", err)
	}
	if jid, err := resolved("+4917312345", []types.IsOnWhatsAppResponse{{JID: lid, IsIn: true}}); err != nil || jid != lid {
		t.Fatalf("got %v, %v", jid, err)
	}
}

// memStore is the part of a whatsmeow store the tests need, in memory: Signal sessions,
// identities (all trusted) and prekeys to decrypt an offer, contacts and LID mappings
// for Describe. Everything else is NoopStore's.
type memStore struct {
	store.NoopStore
	mu       sync.Mutex
	sessions map[string][]byte
	preKeys  map[uint32]*keys.PreKey
	contacts map[types.JID]types.ContactInfo
	lidPN    map[types.JID]types.JID
}

func (m *memStore) PutIdentity(context.Context, string, [32]byte) error { return nil }
func (m *memStore) IsTrustedIdentity(context.Context, string, [32]byte) (bool, error) {
	return true, nil
}

func (m *memStore) GetSession(_ context.Context, addr string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[addr], nil
}

func (m *memStore) HasSession(_ context.Context, addr string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[addr] != nil, nil
}

func (m *memStore) PutSession(_ context.Context, addr string, sess []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sessions[addr] = sess
	return nil
}

func (m *memStore) GetPreKey(_ context.Context, id uint32) (*keys.PreKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.preKeys[id], nil
}

func (m *memStore) RemovePreKey(_ context.Context, id uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.preKeys, id)
	return nil
}

func (m *memStore) GetContact(_ context.Context, user types.JID) (types.ContactInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.contacts[user], nil
}

func (m *memStore) PutLIDMapping(_ context.Context, lid, pn types.JID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lidPN[lid] = pn
	return nil
}

func (m *memStore) GetPNForLID(_ context.Context, lid types.JID) (types.JID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lidPN[lid], nil
}

func (m *memStore) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for lid, p := range m.lidPN {
		if p == pn {
			return lid, nil
		}
	}
	return types.EmptyJID, nil
}

// newDevice is a paired device jid with fresh keys and one prekey (preKeyID) on m.
func newDevice(jid types.JID, m *memStore) *store.Device {
	ik := keys.NewKeyPair()
	m.preKeys = map[uint32]*keys.PreKey{preKeyID: keys.NewPreKey(preKeyID)}
	m.sessions = make(map[string][]byte)
	m.contacts = make(map[types.JID]types.ContactInfo)
	m.lidPN = make(map[types.JID]types.JID)
	return &store.Device{
		NoiseKey: keys.NewKeyPair(), IdentityKey: ik, SignedPreKey: ik.CreateSignedPreKey(1), RegistrationID: 4711,
		ID: &jid, Log: waLog.Noop,
		Identities: m, Sessions: m, PreKeys: m, SenderKeys: m, AppStateKeys: m, AppState: m, Contacts: m,
		ChatSettings: m, MsgSecrets: m, PrivacyTokens: m, NCTSalt: m, EventBuffer: m, LIDs: m, Container: m,
	}
}

// fixture is our device with the call layer attached, and a caller who can offer calls.
type fixture struct {
	sess *Session
	mem  *memStore
	peer *whatsmeow.Client
	logs *syncBuffer
}

// newFixture attaches to a fresh unconnected client; before, if set, is registered first.
func newFixture(t *testing.T, before whatsmeow.EventHandlerWithSuccessStatus) *fixture {
	t.Helper()
	f := &fixture{mem: &memStore{}, logs: &syncBuffer{}}
	dev := newDevice(ownJID, f.mem)
	dev.LID = ownLID
	cli := whatsmeow.NewClient(dev, waLog.Noop)
	cli.SynchronousAck = true // as mautrix-whatsapp: no ack goroutine outliving the test
	if before != nil {
		cli.AddEventHandlerWithSuccessStatus(before)
	}
	var err error
	if f.sess, err = Attach(cli, zerolog.New(f.logs)); err != nil {
		t.Fatal(err)
	}
	f.peer = whatsmeow.NewClient(newDevice(peerDev, &memStore{}), waLog.Noop)
	return f
}

// offer is a <call><offer> from the caller's phone as the server delivers it: the call
// key encrypted to our device (a first message: pkmsg), plus extra attributes/children.
func (f *fixture) offer(t *testing.T, callID string, at time.Time, attrs waBinary.Attrs, extra ...waBinary.Node) *waBinary.Node {
	t.Helper()
	own := f.sess.WA.Store
	pk := f.mem.preKeys[preKeyID]
	bundle := prekey.NewBundle(own.RegistrationID, uint32(own.ID.Device), optional.NewOptionalUint32(pk.KeyID),
		own.SignedPreKey.KeyID, ecc.NewDjbECPublicKey(*pk.Pub), ecc.NewDjbECPublicKey(*own.SignedPreKey.Pub),
		*own.SignedPreKey.Signature, identity.NewKey(ecc.NewDjbECPublicKey(*own.IdentityKey.Pub)))
	plain, err := proto.Marshal(&waE2E.Message{Call: &waE2E.Call{CallKey: bytes.Repeat([]byte{1}, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	enc, _, err := f.peer.DangerousInternals().EncryptMessageForDevice(context.Background(), plain, *own.ID, bundle, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	offerAttrs := waBinary.Attrs{"call-id": callID, "call-creator": peerLID, "caller_pn": peerPN}
	for k, v := range attrs {
		offerAttrs[k] = v
	}
	return &waBinary.Node{
		Tag:   "call",
		Attrs: waBinary.Attrs{"from": peerDev, "id": "stanza-" + callID, "t": strconv.FormatInt(at.Unix(), 10)},
		Content: []waBinary.Node{{Tag: "offer", Attrs: offerAttrs,
			Content: append([]waBinary.Node{*enc}, extra...)}},
	}
}

// stanza is a call stanza with no payload from from, e.g. an accept or a reject.
func stanza(tag, callID string, from types.JID, attrs waBinary.Attrs) *waBinary.Node {
	childAttrs := waBinary.Attrs{"call-id": callID, "call-creator": peerLID}
	for k, v := range attrs {
		childAttrs[k] = v
	}
	return &waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{"from": from, "id": "s-" + tag, "t": "1"},
		Content: []waBinary.Node{{Tag: tag, Attrs: childAttrs}}}
}

// receive hands node to whatsmeow's call handler, as its receive loop would.
func (f *fixture) receive(node *waBinary.Node) {
	f.sess.WA.DangerousInternals().HandleCallEvent(context.Background(), node)
}

// receiveRaw hands node to the "call" node handler as whatsmeow's receive loop does: the
// one meowcaller wrapped (Attach), which sees raw stanzas such as <mute_v2> first.
func (f *fixture) receiveRaw(t *testing.T, node *waBinary.Node) {
	t.Helper()
	h := unexported(t, f.sess.WA, "nodeHandlers").MapIndex(reflect.ValueOf("call"))
	if !h.IsValid() {
		t.Fatal(`whatsmeow has no "call" node handler`)
	}
	h.Call([]reflect.Value{reflect.ValueOf(context.Background()), reflect.ValueOf(node)})
}

// lines returns the logged lines with message msg, decoded.
func (f *fixture) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range bytes.Split(bytes.TrimSpace(f.logs.Bytes()), []byte("\n")) {
		if len(l) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(l, &m); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		if m["message"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// Attach must leave the DeviceProps globals to whoever pairs (mautrix-whatsapp sets them
// in Init): a sentinel survives it.
func TestAttachLeavesDeviceProps(t *testing.T) {
	saved := proto.Clone(store.DeviceProps).(*waCompanionReg.DeviceProps)
	t.Cleanup(func() { store.DeviceProps = saved })
	store.DeviceProps = &waCompanionReg.DeviceProps{Os: proto.String("sentinel"),
		PlatformType: waCompanionReg.DeviceProps_IPAD.Enum()}
	want := proto.Clone(store.DeviceProps)
	newFixture(t, nil)
	if !proto.Equal(store.DeviceProps, want) {
		t.Fatalf("DeviceProps changed: %v", store.DeviceProps)
	}
}

// Attaching to a connected client would race meowcaller's node-handler hook with the
// receive loop, so Attach refuses. Connecting needs WhatsApp's servers; the test sets
// the socket fields IsConnected reads instead.
func TestAttachRefusesConnectedClient(t *testing.T) {
	cli := whatsmeow.NewClient(newDevice(ownJID, &memStore{}), waLog.Noop)
	fs := socket.NewFrameSocket(waLog.Noop, nil)
	conn := unexported(t, fs, "conn") // atomic.Pointer[websocket.Conn]
	conn.Addr().MethodByName("Store").Call([]reflect.Value{reflect.New(conn.Addr().MethodByName("Load").Type().Out(0).Elem())})
	ns := &socket.NoiseSocket{}
	unexported(t, ns, "fs").Set(reflect.ValueOf(fs))
	unexported(t, cli, "socket").Set(reflect.ValueOf(ns))
	if !cli.IsConnected() {
		t.Fatal("the fake socket does not look connected; whatsmeow's IsConnected changed")
	}
	before := nodeHandlers(t, cli)
	if s, err := Attach(cli, zerolog.Nop()); err == nil || s != nil {
		t.Fatalf("attached to a connected client: %v", err)
	}
	if after := nodeHandlers(t, cli); !reflect.DeepEqual(after, before) {
		t.Fatal("node handlers changed although Attach refused")
	}
}

// R6 probe (m5-plan §7): meowcaller reaches into whatsmeow's unexported nodeHandlers to
// add an "ack" handler and wrap "call"; on a layout change it only logs and calls break
// while messages keep working. Re-run on every whatsmeow bump.
func TestNodeHandlersHooked(t *testing.T) {
	cli := whatsmeow.NewClient(newDevice(ownJID, &memStore{}), waLog.Noop)
	before := nodeHandlers(t, cli)
	if before["call"] == 0 {
		t.Fatal(`whatsmeow has no "call" node handler`)
	}
	var logs bytes.Buffer
	if _, err := Attach(cli, zerolog.New(&logs)); err != nil {
		t.Fatal(err)
	}
	after := nodeHandlers(t, cli)
	if after["ack"] == 0 || after["ack"] == before["ack"] {
		t.Errorf(`no "ack" handler of meowcaller's (before %#x, after %#x)`, before["ack"], after["ack"])
	}
	if after["call"] == before["call"] {
		t.Error(`"call" handler not wrapped by meowcaller`)
	}
	if bytes.Contains(logs.Bytes(), []byte("raw call adapter is unavailable")) {
		t.Errorf("meowcaller's hook failed: %s", logs.Bytes())
	}
}

// nodeHandlers is whatsmeow's node tag → handler code pointer.
func nodeHandlers(t *testing.T, cli *whatsmeow.Client) map[string]uintptr {
	t.Helper()
	m := reflect.ValueOf(cli).Elem().FieldByName("nodeHandlers")
	if m.Kind() != reflect.Map {
		t.Fatal("whatsmeow.Client.nodeHandlers changed")
	}
	out := make(map[string]uintptr)
	for _, k := range m.MapKeys() {
		out[k.String()] = m.MapIndex(k).Pointer()
	}
	return out
}

// unexported is the named field of the struct ptr points to, settable.
func unexported(t *testing.T, ptr any, name string) reflect.Value {
	t.Helper()
	f := reflect.ValueOf(ptr).Elem().FieldByName(name)
	if !f.IsValid() {
		t.Fatalf("%T has no field %s any more", ptr, name)
	}
	return reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem()
}

// An offer goes through whatsmeow, meowcaller (decrypt, preaccept) and the filter. A
// handler that returns false (as mautrix-whatsapp's may, on a failed call notice) stops
// whatsmeow's dispatch, so it must come after Attach (R5).
func TestIncomingOffer(t *testing.T) {
	mawLike := func(evt any) bool { _, offer := evt.(*events.CallOffer); return !offer }
	for _, c := range []struct {
		name     string
		age      time.Duration
		video    bool
		mawFirst bool // the maw-like handler is registered before Attach
		want     bool // reaches OnIncomingCall's fn
	}{
		{name: "fresh", want: true},
		{name: "video reported", video: true, want: true},
		{name: "stale", age: MaxOfferAge + 15*time.Second},
		{name: "maw-like handler first", mawFirst: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var before whatsmeow.EventHandlerWithSuccessStatus
			if c.mawFirst {
				before = mawLike
			}
			f := newFixture(t, before)
			if !c.mawFirst {
				f.sess.WA.AddEventHandlerWithSuccessStatus(mawLike)
			}
			type got struct {
				id, peer string
				video    bool
				at       time.Time
			}
			var calls []got
			f.sess.OnIncomingCall(func(o Offer) {
				if o.Chat() != o.Call.Peer() {
					t.Errorf("a 1:1 call rings in %v", o.Chat())
				}
				calls = append(calls, got{o.Call.ID(), o.Call.Peer().String(), o.Call.IsVideo(), o.At})
			})
			at := time.Now().Add(-c.age).Truncate(time.Second)
			var extra []waBinary.Node
			if c.video {
				extra = append(extra, waBinary.Node{Tag: "video"})
			}
			f.receive(f.offer(t, "C1", at, nil, extra...))

			switch {
			case !c.want && len(calls) != 0:
				t.Fatalf("offer surfaced: %+v", calls)
			case c.want && (len(calls) != 1 || calls[0] != got{"C1", peerLID.String(), c.video, at}):
				t.Fatalf("calls %+v, want C1 from %s offered at %s, video %v", calls, peerLID, at, c.video)
			}
			if c.age > 0 && len(f.lines(t, "ignoring stale call offer (replayed after being offline)")) != 1 {
				t.Errorf("no stale line in %s", f.logs)
			}
			// The caller's number, known from the offer only, is kept for Describe.
			if pn, _ := f.mem.GetPNForLID(context.Background(), peerLID); !c.mawFirst && pn != peerPN {
				t.Errorf("LID→PN mapping %v, want %v", pn, peerPN)
			}
		})
	}
}

// A stale offer is refused, and a group call that has no group's room to ring in: one
// without a group ID, a voice chat, one our own account started. None of that refuses a 1:1
// call, nor makes it a group's. An offer the pre-handler never saw counts as fresh.
func TestAdmit(t *testing.T) {
	f := newFixture(t, nil)
	now := time.Now()
	all := offered{at: now, group: newGroup, lightweight: true, own: true}
	f.sess.offers = map[string]offered{"fresh": {at: now}, "stale": {at: now.Add(-time.Minute)}, "1:1 with all": all,
		"group": {at: now, group: newGroup}, "stale group": {at: now.Add(-time.Minute), group: newGroup}, "nameless": {at: now},
		"voice chat": {at: now, group: newGroup, lightweight: true}, "own": {at: now, group: newGroup, own: true}}
	for _, c := range []struct {
		id    string
		group bool
		want  bool
		msg   string
		why   string
	}{
		{"fresh", false, true, "", ""},
		{"stale", false, false, "ignoring stale call offer (replayed after being offline)", ""},
		{"1:1 with all", false, true, "", ""},
		{"unknown", false, true, "offer timestamp unknown; treating call as fresh", ""},
		{"group", true, true, "", ""},
		{"stale group", true, false, "ignoring stale call offer (replayed after being offline)", ""},
		{"nameless", true, false, "ignoring group call offer", "it names no group"},
		{"unknown group", true, false, "ignoring group call offer", "it names no group"},
		{"voice chat", true, false, "ignoring group call offer", "a voice chat (lightweight), which rings nobody"},
		{"own", true, false, "ignoring group call offer", "your own account started it on another device"},
	} {
		f.logs.Reset()
		o, ok := f.sess.admit(c.id, peerLID.String(), c.group)
		if ok != c.want {
			t.Errorf("%s: admitted %v, want %v", c.id, ok, c.want)
		}
		if want := (c.group && c.want); (o.Group == newGroup) != want || !want && !o.Group.IsEmpty() {
			t.Errorf("%s: group %v", c.id, o.Group)
		}
		if ok && c.msg == "" && !o.At.Equal(now) {
			t.Errorf("%s: offered at %v", c.id, o.At)
		}
		if l := f.lines(t, c.msg); c.msg != "" && (len(l) != 1 || c.why != "" && l[0]["why"] != c.why) {
			t.Errorf("%s: no %q line with %q:\n%s", c.id, c.msg, c.why, f.logs)
		}
		noLeak(t, f.logs.Bytes())
	}
	if len(f.sess.offers) != 0 {
		t.Errorf("offers not consumed: %v", f.sess.offers)
	}
}

// S1 diagnostics (m5-plan §4.2): every offer and accept with the sending device, an
// offer's ended-shaped attributes, rejects and terminates with their reasons; Debug
// unless raised. An ended-shaped offer still reaches meowcaller past a maw-like handler.
func TestSignallingDiagnostics(t *testing.T) {
	ownPhone := types.NewADJID(ownJID.User, 0, 0)
	ownPhoneLID := types.JID{User: ownLID.User, Server: types.HiddenUserServer} // as logged
	for _, level := range []zerolog.Level{zerolog.DebugLevel, zerolog.InfoLevel} {
		t.Run(level.String(), func(t *testing.T) {
			f := newFixture(t, nil)
			f.mem.lidPN[ownLID.ToNonAD()] = ownJID.ToNonAD() // whatsmeow stores it at connect
			f.sess.WA.AddEventHandlerWithSuccessStatus(func(any) bool { return false })
			if level != zerolog.DebugLevel {
				f.sess.SetSignallingLevel(level)
			}
			f.receive(f.offer(t, "C1", time.Now(), nil))
			f.receive(stanza("offer", "C1", ownPhone, waBinary.Attrs{"is_call_ended": "1", "terminate_reason": "accepted_elsewhere"}))
			f.receive(stanza("accept", "C1", ownPhone, nil))
			f.receive(stanza("reject", "C1", peerDev, waBinary.Attrs{"reason": "busy"}))
			f.receive(stanza("terminate", "C1", peerDev, waBinary.Attrs{"reason": "timeout"}))

			for _, w := range []struct {
				msg    string
				level  zerolog.Level
				fields map[string]string
			}{
				{"whatsapp call offer", level, map[string]string{"from": peerDev.String(), "is_call_ended": "", "terminate_reason": ""}},
				{"whatsapp call offer", level, map[string]string{"from": ownPhoneLID.String(), "is_call_ended": "1", "terminate_reason": "accepted_elsewhere"}},
				{"whatsapp call accepted by a device", level, map[string]string{"from": ownPhoneLID.String()}},
				{"whatsapp call rejected by a peer device", zerolog.InfoLevel, map[string]string{"from": peerDev.String(), "reason": "busy"}},
				{"whatsapp call terminated by a peer device", zerolog.InfoLevel, map[string]string{"from": peerDev.String(), "reason": "timeout"}},
			} {
				if !hasLine(f.lines(t, w.msg), w.level, w.fields) {
					t.Errorf("no %s line %q with %v in:\n%s", w.level, w.msg, w.fields, f.logs)
				}
			}
			if len(f.lines(t, "ignoring already-ended offer; not a live call")) != 1 {
				t.Errorf("the ended-shaped offer did not reach meowcaller:\n%s", f.logs)
			}
		})
	}
}

// hasLine reports whether one of lines has level and every field, call_id C1 included.
func hasLine(lines []map[string]any, level zerolog.Level, fields map[string]string) bool {
	for _, l := range lines {
		ok := l["level"] == level.String() && l["call_id"] == "C1"
		for k, v := range fields {
			ok = ok && l[k] == v
		}
		if ok {
			return true
		}
	}
	return false
}

// sends records what our whatsmeow client sends: whatsmeow logs every node to its
// "Send" logger before it writes the frame, and the fixture's client gets a socket that
// takes the frame and drops it (no connection), so nothing escapes and nothing is missed.
type sends struct {
	waLog.Logger
	mu    sync.Mutex
	nodes []string
}

func (r *sends) Debugf(msg string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes = append(r.nodes, fmt.Sprintf(msg, args...))
}

// take returns the <call> stanzas sent since the last take (not the transport <ack>s
// whatsmeow sends for every stanza received) and forgets them.
func (r *sends) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, n := range r.nodes {
		if strings.HasPrefix(n, "<call") {
			out = append(out, n)
		}
	}
	r.nodes = nil
	return out
}

// recordSends gives the fixture's (attached, unconnected) client the recording socket.
func (f *fixture) recordSends(t *testing.T) *sends {
	t.Helper()
	r := &sends{Logger: waLog.Noop}
	cli := f.sess.WA
	unexported(t, cli, "sendLog").Set(reflect.ValueOf(waLog.Logger(r)))
	block, err := aes.NewCipher(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	ns := &socket.NoiseSocket{}
	unexported(t, ns, "fs").Set(reflect.ValueOf(socket.NewFrameSocket(waLog.Noop, nil))) // no conn: frames dropped
	unexported(t, ns, "writeKey").Set(reflect.ValueOf(gcm))
	unexported(t, cli, "socket").Set(reflect.ValueOf(ns))
	// meowcaller surfaces a group offer only once its preaccept went out; here the dropped
	// frame is an error (the socket is closed), so its sender reports none.
	send := unexported(t, unexported(t, f.sess.Calls, "eng").Interface(), "sendCallNode")
	sent := send.Interface().(func(context.Context, waBinary.Node) error)
	send.Set(reflect.ValueOf(func(ctx context.Context, n waBinary.Node) error {
		_ = sent(ctx, n)
		return nil
	}))
	return r
}

// m5-plan R1, seen on the test server (2026-11-04): your phone's answer of a call ringing here
// reaches this companion as an accept from your account's device 0, and nothing else
// follows. The ringing leg ends as answered elsewhere and nothing at all is sent for the
// call, then or after (the call is gone in meowcaller too), also when we answered but
// our <accept> still waited for the caller's <mute_v2> (AE-SF1). A call nobody bridged
// is dropped in meowcaller the same way (AE-SF2; a group call nobody bridged is gone at
// once, TestGroupOfferNotBridged). An accept from the caller, from this
// device, or after our <accept> went out changes nothing.
func TestAcceptedElsewhere(t *testing.T) {
	ownPhoneLID := types.JID{User: ownLID.User, Server: types.HiddenUserServer}
	ownPhonePN := types.NewADJID(ownJID.User, 0, 0)
	const endedLine = "whatsapp call answered on another device of this account: ended here, nothing sent"
	const keptLine = "whatsapp call accepted on another device of this account after our accept: kept"
	for _, c := range []struct {
		name     string
		from     types.JID
		unwired  bool // OnIncomingCall's fn does not bridge the call
		group    bool // a group call's full offer
		answer   bool // we answer before the accept
		muteV2   bool // then the caller's mute_v2: meowcaller sends our accept
		ends     bool
		keptLine bool
	}{
		{name: "your phone, by LID", from: ownPhoneLID, ends: true},
		{name: "your phone, by phone number", from: ownPhonePN, ends: true},
		{name: "another companion of yours", from: types.JID{User: ownLID.User, Device: 7, Server: types.HiddenUserServer}, ends: true},
		{name: "the caller", from: peerDev},
		{name: "this device", from: ownLID},
		{name: "your phone after our answer, before our accept", from: ownPhoneLID, answer: true, ends: true},
		{name: "your phone after our accept", from: ownPhoneLID, answer: true, muteV2: true, keptLine: true},
		{name: "your phone, a call not bridged", from: ownPhoneLID, unwired: true, ends: true},
		{name: "the caller, a call not bridged", from: peerDev, unwired: true},
		{name: "your phone, a group call", from: ownPhoneLID, group: true, ends: true},
		{name: "a member, a group call", from: peerDev, group: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, nil)
			sent := f.recordSends(t)
			var leg *Leg
			f.sess.OnIncomingCall(func(o Offer) {
				if !c.unwired {
					leg = f.sess.NewLeg(o.Call, DefaultRing, zerolog.Nop())
				}
			})
			var extra []waBinary.Node
			if c.group {
				extra = append(extra, groupRoster(newGroup))
			}
			f.receive(f.offer(t, "C1", time.Now(), nil, extra...))
			f.sess.mu.Lock()
			in := f.sess.calls["C1"]
			f.sess.mu.Unlock()
			if in == nil {
				t.Fatalf("offer not surfaced:\n%s", f.logs)
			}
			call := in.call
			if _, got := call.GroupState(); got != c.group {
				t.Fatalf("a group call: %v, want %v", got, c.group)
			}
			// The recorder sees what is sent: meowcaller's eager preaccept.
			if got := sent.take(); len(got) != 1 || !strings.Contains(got[0], "<preaccept") {
				t.Fatalf("sent at the offer %q, want the preaccept", got)
			}
			if c.answer {
				if err := leg.Answer(); err != nil {
					t.Fatal(err)
				}
			}
			if c.muteV2 {
				f.receiveRaw(t, stanza("mute_v2", "C1", peerDev, waBinary.Attrs{"mute-state": "0"}))
				if got := sent.take(); len(got) != 1 || !strings.Contains(got[0], "<accept") {
					t.Fatalf("sent at the mute_v2 %q, want our accept", got)
				}
			}
			done := func() bool { return leg != nil && isDone(leg) }
			f.receive(stanza("accept", "C1", c.from, nil))
			ended := len(f.lines(t, endedLine)) == 1
			if kept := len(f.lines(t, keptLine)) == 1; kept != c.keptLine {
				t.Errorf("logged %q: %v, want %v", keptLine, kept, c.keptLine)
			}
			if !c.ends {
				if done() || ended || call.State() == meowcaller.CallPhaseEnded {
					t.Fatalf("ended (done %v, phase %d)", done(), call.State())
				}
				if got := sent.take(); len(got) != 0 {
					t.Errorf("sent %q", got)
				}
				return
			}
			if !ended || !hasLine(f.lines(t, endedLine), zerolog.InfoLevel, nil) {
				t.Fatalf("no Info line %q:\n%s", endedLine, f.logs)
			}
			if bytes.Contains(f.logs.Bytes(), []byte(ownJID.User)) {
				t.Errorf("our number in the logs:\n%s", f.logs)
			}
			if call.State() != meowcaller.CallPhaseEnded {
				t.Errorf("meowcaller's call is %s, want ended", phaseName(call.State()))
			}
			if leg != nil {
				if !isDone(leg) || leg.EndReason() != bridge.AnsweredElsewhere {
					t.Fatalf("done %v, reason %q:\n%s", isDone(leg), leg.EndReason(), f.logs)
				}
				// What the bridge may still do to the leg sends nothing either.
				if err := leg.Answer(); !errors.Is(err, ErrEnded) {
					t.Errorf("Answer: %v", err)
				}
				_ = leg.Reject()
				leg.Hangup("teardown")
			}
			// The caller's first mute_v2 (an Answer's deferred accept), a repeat.
			f.receiveRaw(t, stanza("mute_v2", "C1", peerDev, waBinary.Attrs{"mute-state": "0"}))
			f.receive(stanza("accept", "C1", c.from, nil))
			if got := sent.take(); len(got) != 0 {
				t.Errorf("sent %q for a call your phone took, want nothing", got)
			}
			f.sess.mu.Lock()
			tracked := len(f.sess.calls)
			f.sess.mu.Unlock()
			if tracked != 0 {
				t.Errorf("%d calls still tracked after the end", tracked)
			}
		})
	}
}

// The label prefers the store's name and number; the number as dialled stands in for an
// unknown one (a LID without a known phone number), in run and wa-test -dial alike.
func TestLabel(t *testing.T) {
	f := newFixture(t, nil)
	alice := types.JID{User: "300000003", Server: types.HiddenUserServer}
	alicePN := types.NewJID("4917311111", types.DefaultUserServer)
	f.mem.lidPN[alice] = alicePN
	f.mem.contacts[alicePN] = types.ContactInfo{Found: true, FullName: "Alice", PushName: "ali"}
	bob := types.JID{User: "300000004", Server: types.HiddenUserServer}
	f.mem.contacts[bob] = types.ContactInfo{Found: true, PushName: "Bob"}
	unknown := types.NewJID("123456789", types.HiddenUserServer)
	for _, c := range []struct {
		name    string
		jid     types.JID
		dialled string
		want    string
	}{
		{"unknown LID, dialled", unknown, "+491731234567", "+491731234567"},
		{"unknown LID, incoming", unknown, "", "an unknown caller"},
		{"phone-number JID", types.NewJID("4917300000", types.DefaultUserServer), "+491731234567", "+4917300000"},
		{"contact via LID", alice, "", "Alice (+4917311111)"},
		{"contact via its device", types.JID{User: alice.User, Device: 2, Server: alice.Server}, "", "Alice (+4917311111)"},
		{"push name only", bob, "", "Bob"},
	} {
		if got := f.sess.Label(context.Background(), c.jid, c.dialled); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

// The logs name a peer by its LID, never by its number: a phone-number JID becomes its
// stored LID, or nothing.
func TestLID(t *testing.T) {
	f := newFixture(t, nil)
	alicePN := types.NewJID("4917311111", types.DefaultUserServer)
	f.mem.lidPN[peerLID] = alicePN
	for _, c := range []struct {
		name      string
		jid, want types.JID
	}{
		{"LID", peerLID, peerLID},
		{"LID device", peerDev, peerLID},
		{"phone-number JID with a LID", alicePN, peerLID},
		{"phone-number JID device", types.JID{User: alicePN.User, Device: 2, Server: alicePN.Server}, peerLID},
		{"phone-number JID without a LID", peerPN, types.EmptyJID},
		{"hosted device", types.JID{User: alicePN.User, Device: 99, Server: types.HostedServer}, peerLID},
		{"hosted device without a LID", types.JID{User: peerPN.User, Device: 99, Server: types.HostedServer}, types.EmptyJID},
	} {
		if got := f.sess.LID(context.Background(), c.jid); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// LogJID keeps the device, and never shows a number: a phone-number JID without a stored
// LID becomes its pseudonym.
func TestLogJID(t *testing.T) {
	f := newFixture(t, nil)
	alicePN := types.NewJID("4917311111", types.DefaultUserServer)
	f.mem.lidPN[peerLID] = alicePN
	for _, c := range []struct {
		name, want string
		jid        types.JID
	}{
		{"LID device", "200000002:3@lid", peerDev},
		{"LID", "200000002@lid", peerLID},
		{"phone-number JID device", "200000002:2@lid", types.JID{User: alicePN.User, Device: 2, Server: alicePN.Server}},
		{"phone-number JID", "200000002@lid", alicePN},
		{"phone-number JID without a LID", "pn-" + logid.Hash(peerPN.User) + ":4@s.whatsapp.net",
			types.JID{User: peerPN.User, Device: 4, Server: peerPN.Server}},
		{"hosted device", "200000002:99@lid", types.JID{User: alicePN.User, Device: 99, Server: types.HostedServer}},
		{"hosted device without a LID", "pn-" + logid.Hash(peerPN.User) + ":99@hosted",
			types.JID{User: peerPN.User, Device: 99, Server: types.HostedServer}},
	} {
		if got := f.sess.LogJID(context.Background(), c.jid); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

func TestLabelText(t *testing.T) {
	for _, c := range []struct{ name, number, want string }{
		{"Alice", "+4912345", "Alice (+4912345)"},
		{"Alice", "", "Alice"},
		{"", "+4912345", "+4912345"},
		{"", "", "an unknown caller"},
	} {
		if got := label(c.name, c.number); got != c.want {
			t.Errorf("%q %q: got %q, want %q", c.name, c.number, got, c.want)
		}
	}
}

// Group call fixtures (m8-plan §5.1): 15-digit LIDs, which must survive, and a fake
// number and group IDs, which must never be logged; checked as exact strings.
var (
	memberLID  = types.JID{User: "123456789012345", Server: types.HiddenUserServer}
	memberPN   = types.NewJID("4917312345678", types.DefaultUserServer)
	oldGroup   = types.NewJID(memberPN.User+"-1600000000", types.GroupServer) // creator's number - creation time
	newGroup   = types.NewJID("120363000000000001", types.GroupServer)
	leakedText = []string{memberPN.User, "1600000000", newGroup.User}
)

// groupRoster is a <group_info> as a group offer or update carries it: us invited, the
// creator connected with two devices, one member by phone number with its user_pn.
func groupRoster(group types.JID) waBinary.Node {
	dev := func(jid types.JID, pid string) waBinary.Node {
		attrs := waBinary.Attrs{"jid": jid}
		if pid != "" { // an invited device has none, and meowcaller refuses an empty one
			attrs["pid"] = pid
		}
		return waBinary.Node{Tag: "device", Attrs: attrs}
	}
	return waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"transaction-id": "3", "media": "audio",
		"connected-limit": "32", "joinable": "1", "group-jid": group}, Content: []waBinary.Node{
		{Tag: "user", Attrs: waBinary.Attrs{"jid": peerLID, "state": "connected"},
			Content: []waBinary.Node{dev(peerDev, "1"), dev(types.JID{User: peerLID.User, Device: 4, Server: peerLID.Server}, "2")}},
		{Tag: "user", Attrs: waBinary.Attrs{"jid": ownLID.ToNonAD(), "state": "outgoing"}},
		{Tag: "user", Attrs: waBinary.Attrs{"jid": memberPN, "user_pn": memberPN, "state": "invited"},
			Content: []waBinary.Node{dev(types.NewADJID(memberPN.User, 0, 2), "")}},
	}}
}

// noLeak fails if logs carry a fixture number or group ID.
func noLeak(t *testing.T, logs []byte) {
	t.Helper()
	for _, s := range leakedText {
		if bytes.Contains(logs, []byte(s)) {
			t.Errorf("%q logged:\n%s", s, logs)
		}
	}
}

// LogJID masks a group's ID as logid.Mask masks it in a text; LID keeps a group as it
// is (LID compares accounts, it names nothing in a log).
func TestGroupLogJID(t *testing.T) {
	f := newFixture(t, nil)
	for _, c := range []struct {
		name string
		jid  types.JID
		want string
	}{
		{"new-style group", newGroup, "pn-" + logid.Hash(newGroup.User) + "@g.us"},
		{"old-style group", oldGroup, "pn-" + logid.Hash(memberPN.User) + "-pn-" + logid.Hash("1600000000") + "@g.us"},
	} {
		if got := f.sess.LogJID(context.Background(), c.jid); got != c.want {
			t.Errorf("%s: LogJID %q, want %q", c.name, got, c.want)
		}
		if got := f.sess.LID(context.Background(), c.jid); got != c.jid {
			t.Errorf("%s: LID %v, want the group as it is", c.name, got)
		}
		if got := logid.Mask("call to " + c.jid.String()); got != "call to "+c.want {
			t.Errorf("%s: Mask %q differs from LogJID %q", c.name, got, c.want)
		}
		noLeak(t, []byte(f.sess.LogJID(context.Background(), c.jid)))
	}
	// The servers LogJID keeps (LIDs, a call's own JID) and one it does not know, which
	// is masked as a text: one rule for every JID, -watch's call-log records included.
	for _, c := range []struct {
		name string
		jid  types.JID
		want string
	}{
		{"15-digit LID", memberLID, memberLID.String()},
		{"hosted LID", types.JID{User: memberLID.User, Device: 99, Server: types.HostedLIDServer}, memberLID.User + ":99@hosted.lid"},
		{"call", types.NewJID("C1234567890ABCDEF", callServer), "C1234567890ABCDEF@call"},
		{"legacy number", types.NewJID(memberPN.User, types.LegacyUserServer), "pn-" + logid.Hash(memberPN.User) + "@c.us"},
		{"empty", types.EmptyJID, ""},
	} {
		if got := f.sess.LogJID(context.Background(), c.jid); got != c.want {
			t.Errorf("%s: LogJID %q, want %q", c.name, got, c.want)
		}
		if got := MaskJID(c.jid, types.EmptyJID); got != c.want {
			t.Errorf("%s: MaskJID %q, want LogJID's %q", c.name, got, c.want)
		}
	}
	// MaskJID is the rule without the store: a known LID replaces a number, with its device.
	device := types.NewADJID(memberPN.User, 0, 7)
	if got, want := MaskJID(device, memberLID), memberLID.User+":7@lid"; got != want {
		t.Errorf("MaskJID with a LID %q, want %q", got, want)
	}
	if got, want := MaskJID(device, types.EmptyJID), "pn-"+logid.Hash(memberPN.User)+":7@s.whatsapp.net"; got != want {
		t.Errorf("MaskJID without a LID %q, want %q", got, want)
	}
}

// A group call's offer_notice gets an Info line in the bridge (m8-plan D56), the group
// masked, the creator by LID, never the caller_pn; a full group offer's line counts its
// roster. 1:1 lines keep their fields.
func TestGroupCallLines(t *testing.T) {
	f := newFixture(t, nil)
	f.mem.lidPN[peerLID] = peerPN
	f.receive(stanza("offer_notice", "C1", peerDev, waBinary.Attrs{"group-jid": oldGroup, "media": "video",
		"type": "group", "reason": "427", "caller_pn": memberPN}))
	f.receive(f.offer(t, "C2", time.Now(), waBinary.Attrs{"joinable": "1", "lightweight": "1"}, groupRoster(newGroup)))
	f.receive(f.offer(t, "C3", time.Now(), nil, waBinary.Node{Tag: "video"})) // a 1:1 video call
	masked := func(g types.JID) string { return f.sess.LogJID(context.Background(), g) }

	if !hasLine(f.lines(t, "whatsapp call notice"), zerolog.InfoLevel, map[string]string{"from": peerDev.String(),
		"creator": peerLID.String(), "group": masked(oldGroup), "media": "video", "type": "group", "reason": "427"}) {
		t.Errorf("no notice line in:\n%s", f.logs)
	}
	offers := map[any]map[string]any{}
	for _, l := range f.lines(t, "whatsapp call offer") {
		offers[l["call_id"]] = l
	}
	for id, want := range map[string]map[string]any{
		"C2": {"level": "debug", "from": peerDev.String(), "creator": peerLID.String(), "group": masked(newGroup),
			"group_info": true, "enc": true, "relay": false, "video": false, "media": "audio", "users": 3.0,
			"devices": 3.0, "states": "connected:1,invited:1,outgoing:1", "joinable": true, "lightweight": "1"},
		"C3": {"level": "debug", "group_info": false, "lightweight": "", "enc": true, "video": true},
	} {
		for k, v := range want {
			if offers[id][k] != v {
				t.Errorf("offer %s line %s = %v, want %v (line %v)", id, k, offers[id][k], v, offers[id])
			}
		}
	}
	noLeak(t, f.logs.Bytes())
}

// Observe attaches no meowcaller client (no node handler hooked, Calls nil) and logs
// every call stanza at Info: the ones meowcaller would swallow (group_update) by kind,
// with their roster's counts. Nothing names a number or a group's ID.
func TestObserve(t *testing.T) {
	m := &memStore{}
	cli := whatsmeow.NewClient(newDevice(ownJID, m), waLog.Noop)
	cli.SynchronousAck = true
	before := nodeHandlers(t, cli)
	var logs syncBuffer
	sess := Observe(cli, zerolog.New(&logs))
	if after := nodeHandlers(t, cli); !reflect.DeepEqual(after, before) || sess.Calls != nil {
		t.Fatalf("Observe hooked meowcaller: handlers changed %v, calls %v", !reflect.DeepEqual(after, before), sess.Calls)
	}
	f := &fixture{sess: sess, mem: m, logs: &logs}
	update := stanza("group_update", "C1", types.NewJID("C1", "call"), waBinary.Attrs{"rekey": "1"})
	update.Content = []waBinary.Node{{Tag: "group_update", Attrs: update.GetChildren()[0].Attrs,
		Content: []waBinary.Node{groupRoster(oldGroup)}}}
	f.receive(stanza("offer_notice", "C1", memberPN, waBinary.Attrs{"group-jid": oldGroup, "media": "audio", "type": "group"}))
	f.receive(stanza("preaccept", "C1", peerDev, nil))
	f.receive(update)
	f.receive(stanza("enc_rekey", "C1", peerDev, nil))
	f.receive(stanza("terminate", "C1", peerDev, waBinary.Attrs{"group-jid": oldGroup, "reason": "group_call_ended"}))

	group := sess.LogJID(context.Background(), oldGroup)
	for _, w := range []struct {
		msg    string
		fields map[string]string
	}{
		{"whatsapp call notice", map[string]string{"from": "pn-" + logid.Hash(memberPN.User) + "@s.whatsapp.net", "group": group, "media": "audio"}},
		{"whatsapp call stanza", map[string]string{"kind": "preaccept", "from": peerDev.String()}},
		{"whatsapp call stanza", map[string]string{"kind": "group_update", "from": "C1@call", "group": group, "media": "audio", "states": "connected:1,invited:1,outgoing:1"}},
		{"whatsapp call stanza", map[string]string{"kind": "enc_rekey", "creator": peerLID.String()}},
		{"whatsapp call terminated by a peer device", map[string]string{"group": group, "reason": "group_call_ended"}},
	} {
		if !hasLine(f.lines(t, w.msg), zerolog.InfoLevel, w.fields) {
			t.Errorf("no Info line %q with %v in:\n%s", w.msg, w.fields, &logs)
		}
	}
	noLeak(t, logs.Bytes())
}
