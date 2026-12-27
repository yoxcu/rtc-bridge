package main

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/internal/mxbot"
	"github.com/yoxcu/rtc-bridge/internal/mxbot/mxbottest"
	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

const (
	testRoom = mxbottest.Room
	testBot  = mxbottest.Bot
)

// routerOut is what a test router hands out: commands and notices.
type routerOut struct {
	commands chan dialCommand
	notices  chan string
	gate     *bridge.Gate
}

// testRouter is a router for testRoom, as testBot, whose output goes to f. It is
// ready: WhatsApp counts as connected. No test sends a legacy invite (mxbot tests
// their rejection).
func testRouter(t *testing.T) (r *router, f routerOut) {
	f = routerOut{commands: make(chan dialCommand, 1), notices: make(chan string, 4), gate: &bridge.Gate{}}
	r = (&router{self: testBot, gate: f.gate, commands: f.commands, log: zerolog.Nop(),
		notice: func(text string) { f.notices <- text }}).
		route(testRoom, func(*event.Event) { t.Error("unexpected legacy call invite") })
	r.ready.Store(true)
	return r, f
}

func roomEvent(room id.RoomID, typ event.Type, stateKey *string) *event.Event {
	return mxbottest.RoomEvent(room, typ, stateKey)
}

// syncCommands is mxbottest.Initial's next sync with messages only: bob's "hi", the
// bot's own !call, bob's !call, an edit of it, then a decline, which marks the end.
const syncCommands = `{"next_batch":"s2","rooms":{"join":{"!call:hs":{"timeline":{"events":[
    {"type":"m.room.message","sender":"@bob:hs","event_id":"$msg","origin_server_ts":3,"content":{"msgtype":"m.text","body":"hi"}},
    {"type":"m.room.message","sender":"@bot:hs","event_id":"$own","origin_server_ts":3,"content":{"msgtype":"m.text","body":"!call +49 173 7654321"}},
    {"type":"m.room.message","sender":"@bob:hs","event_id":"$call","origin_server_ts":3,
     "content":{"msgtype":"m.text","body":"!call +49 173 1234567"}},
    {"type":"m.room.message","sender":"@bob:hs","event_id":"$edit","origin_server_ts":3,"content":{"msgtype":"m.text",
     "body":"!call +49 173 7654321","m.new_content":{"msgtype":"m.text","body":"!call +49 173 7654321"},
     "m.relates_to":{"rel_type":"m.replace","event_id":"$call"}}},
    {"type":"org.matrix.msc4310.rtc.decline","sender":"@bob:hs","event_id":"$decline","origin_server_ts":5,
     "content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$ring"}}}]}}}}}`

// The composed router over /sync: the !call half of mxbot's TestSyncRoutesRoomEvents.
func TestSyncRoutesCommands(t *testing.T) {
	hs := &mxbottest.FakeSyncHS{T: t, Initial: mxbottest.Initial, Next: syncCommands}
	cli := mxbottest.Client(t, hs)
	r, f := testRouter(t)
	ch := make(chan *event.Event, 8)
	r.SetActive(ch)
	ctx, cancel := context.WithCancel(context.Background())
	fatal := make(chan error, 1)
	if err := mxbot.StartSync(ctx, cli, r.Router, func(err error) { fatal <- err }); err != nil {
		t.Fatal(err)
	}
	select { // the decline comes after every message
	case evt := <-ch:
		if evt.ID != "$decline" {
			t.Fatalf("forwarded %s", evt.ID)
		}
	case err := <-fatal:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("no decline")
	}

	cancel()
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-fatal:
		t.Fatalf("shutdown reported as fatal: %v", err)
	default:
	}
	// bob's !call is a command; the bot's own and an edit are not, "hi" is no command.
	select {
	case cmd := <-f.commands:
		if cmd.number != "+491731234567" || cmd.event != "$call" {
			t.Fatalf("command %+v", cmd)
		}
	default:
		t.Fatal("!call not taken")
	}
	select {
	case n := <-f.notices:
		t.Fatalf("notice %q", n)
	case cmd := <-f.commands:
		t.Fatalf("second command %+v", cmd)
	default:
	}
}

// busy reports whether g is closed, leaving it as it was.
func busy(g *bridge.Gate) bool {
	ok, _ := g.Admit()
	if ok {
		g.Release()
	}
	return !ok
}

// testSession is a WhatsApp session with an empty store, paired as far as the store
// goes (Describe needs that) but not connected: every lookup fails.
func testSession(t *testing.T) *wa.Session {
	t.Helper()
	sess, err := openSession(context.Background(), filepath.Join(t.TempDir(), "wa.db"), zerolog.Nop(), zerolog.Disabled)
	if err != nil {
		t.Fatal(err)
	}
	dev, own := sess.WA.Store, types.NewADJID("4900000001", 0, 1)
	dev.ID = &own
	dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)} // the columns' constraints
	if err := dev.Save(context.Background()); err != nil {
		t.Fatal(err)
	}
	return sess
}

// A failed lookup is reported as failed, but one cut short by a shutdown as cancelled.
func TestDialLookupFails(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, c := range []struct {
		name   string
		ctx    context.Context
		notice string
	}{
		{"failed", context.Background(), "Call to +491731234567 failed: look up +491731234567: "},
		{"interrupted", cancelled, "Call to +491731234567 cancelled"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var notices []string
			cfg := callConfig{sess: testSession(t), log: zerolog.Nop(), notice: func(text string) { notices = append(notices, text) }}
			cfg.dial(c.ctx, dialCommand{number: "+491731234567", received: time.Now(), event: "$m"})
			if len(notices) != 1 || !strings.HasPrefix(notices[0], c.notice) {
				t.Fatalf("notices %q, want one starting with %q", notices, c.notice)
			}
		})
	}
}

// message is an m.room.message as the syncer dispatches it: content parsed.
func message(sender id.UserID, msgType event.MessageType, body string, rel *event.RelatesTo) *event.Event {
	evt := roomEvent(testRoom, event.EventMessage, nil)
	evt.Sender, evt.ID = sender, "$m"
	evt.Content = event.Content{Parsed: &event.MessageEventContent{MsgType: msgType, Body: body, RelatesTo: rel}}
	return evt
}

func TestRouterCommands(t *testing.T) {
	r, f := testRouter(t)
	ignored := []*event.Event{
		message("@alice:hs", event.MsgText, "hi", nil),
		message("@alice:hs", event.MsgText, "!callme +49 173 1234567", nil),
		message(testBot, event.MsgText, "!call +49 173 1234567", nil),       // our own
		message("@alice:hs", event.MsgNotice, "!call +49 173 1234567", nil), // another bot
		message("@alice:hs", event.MsgEmote, "!call +49 173 1234567", nil),  // /me
		message("@alice:hs", event.MsgText, "!call +49 173 1234567", &event.RelatesTo{ // an edit
			Type: event.RelReplace, EventID: "$orig"}),
		roomEvent(testRoom, event.EventMessage, nil), // no content
	}
	for _, evt := range ignored {
		r.Handle(context.Background(), evt)
	}
	time.Sleep(20 * time.Millisecond) // notices go out on their own goroutine
	if len(f.commands) != 0 || len(f.notices) != 0 || busy(f.gate) {
		t.Fatalf("ignored messages acted on: %d commands, %d notices", len(f.commands), len(f.notices))
	}

	r.Handle(context.Background(), message("@alice:hs", event.MsgText, "!call 0173 1234567", nil))
	if n := <-f.notices; n != callUsage {
		t.Fatalf("notice %q", n)
	}
	r.Handle(context.Background(), message("@alice:hs", event.MsgText, "!call", nil))
	if n := <-f.notices; n != callUsage {
		t.Fatalf("notice %q", n)
	}
	if len(f.commands) != 0 || busy(f.gate) {
		t.Fatal("an invalid !call was taken")
	}

	// A reply is a command too.
	reply := message("@alice:hs", event.MsgText, "!call +49 173 1234567", &event.RelatesTo{
		InReplyTo: &event.InReplyTo{EventID: "$x"}})
	r.Handle(context.Background(), reply)
	select {
	case cmd := <-f.commands:
		if cmd.number != "+491731234567" || cmd.event != "$m" || cmd.received.IsZero() {
			t.Fatalf("command %+v", cmd)
		}
	default:
		t.Fatal("!call not taken")
	}
	if !busy(f.gate) {
		t.Fatal("the gate is open during the command")
	}
	// The gate is closed until the main loop releases it: busy.
	r.Handle(context.Background(), message("@alice:hs", event.MsgText, "!call +49 173 7654321", nil))
	if n := <-f.notices; n != "A call is already active" {
		t.Fatalf("notice %q", n)
	}
	if len(f.commands) != 0 {
		t.Fatal("a second command was queued")
	}
}

// A !call before WhatsApp is connected (the QR scan can take minutes) is refused, not
// queued for a much later dial, and leaves the gate open.
func TestRouterCommandNotReady(t *testing.T) {
	r, f := testRouter(t)
	r.ready.Store(false)
	r.Handle(context.Background(), message("@alice:hs", event.MsgText, "!call +49 173 1234567", nil))
	if n := <-f.notices; n != "Not connected to WhatsApp yet: try again in a moment" {
		t.Fatalf("notice %q", n)
	}
	if len(f.commands) != 0 || busy(f.gate) {
		t.Fatal("a !call was taken before WhatsApp was connected")
	}
}

// A !call between an offer's admission and its call becoming active is busy, not queued.
func TestRouterCommandDuringOffer(t *testing.T) {
	r, f := testRouter(t)
	if ok, _ := f.gate.Admit(); !ok { // the offer callback
		t.Fatal("gate closed")
	}
	r.Handle(context.Background(), message("@alice:hs", event.MsgText, "!call +49 173 1234567", nil))
	if n := <-f.notices; n != "A call is already active" {
		t.Fatalf("notice %q", n)
	}
	if len(f.commands) != 0 {
		t.Fatal("command queued behind an offer")
	}
}

// joinRoom is a MatrixRoom whose JoinCall records its mode and fails.
type joinRoom struct{ modes []bridge.VideoMode }

func (r *joinRoom) Notice(context.Context, string) error { return nil }
func (r *joinRoom) JoinCall(_ context.Context, video bridge.VideoMode) (bridge.MatrixCall, error) {
	r.modes = append(r.modes, video)
	return nil, errors.New("no homeserver")
}

// The call's mode reaches JoinCall: a !call's is the zero value (a voice call, m6-plan D13),
// an offer's what the offer callback set (bridge.IncomingVideo, D12).
// fakeOffer is an offered call for admitOffer.
type fakeOffer struct{ video bool }

func (fakeOffer) ID() string      { return "CALL1" }
func (fakeOffer) Peer() types.JID { return types.NewJID("491731234567", types.DefaultUserServer) }
func (o fakeOffer) IsVideo() bool { return o.video }

// The offer callback's admission: D12's mirror of the offer, the leg wired, nothing
// while the gate is closed.
func TestAdmitOffer(t *testing.T) {
	var gate bridge.Gate
	legs := 0
	newLeg := func(zerolog.Logger) *wa.Leg { legs++; return nil }
	for _, tc := range []struct {
		video bool
		want  bridge.VideoMode
	}{{false, bridge.VideoBridged}, {true, bridge.VideoCall}} {
		a, ok := admitOffer(&gate, fakeOffer{tc.video}, time.Now(), newLeg, zerolog.Nop())
		if !ok || a.video != tc.want || a.peer != (fakeOffer{}).Peer() {
			t.Errorf("video offer %v: admitted %v with %v, want %v", tc.video, ok, a.video, tc.want)
		}
		gate.Release()
	}
	gate.Admit()
	if _, ok := admitOffer(&gate, fakeOffer{true}, time.Now(), newLeg, zerolog.Nop()); ok || legs != 2 {
		t.Errorf("a closed gate admitted the offer (%v), or %d legs were wired, want 2", ok, legs)
	}
}

func TestRunVideoMode(t *testing.T) {
	r, _ := testRouter(t)
	room := &joinRoom{}
	c := callConfig{sess: testSession(t), room: room, router: r.Router, notice: func(string) {}, log: zerolog.Nop()}
	peer := types.NewJID("491731234567", types.DefaultUserServer)
	c.run(context.Background(), admitted{peer: peer, number: "+491731234567", received: time.Now(), log: zerolog.Nop()})
	c.run(context.Background(), admitted{peer: peer, number: "+491731234567", video: bridge.VideoCall,
		received: time.Now(), log: zerolog.Nop()})
	if want := []bridge.VideoMode{bridge.VideoBridged, bridge.VideoCall}; !slices.Equal(room.modes, want) {
		t.Errorf("JoinCall modes %v, want %v", room.modes, want)
	}
}
