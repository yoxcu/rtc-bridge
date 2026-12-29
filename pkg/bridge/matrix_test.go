package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/rotate"
)

// order records the teardown steps of fakeMembership and fakeLK in sequence.
type order struct {
	mu    sync.Mutex
	steps []string
}

func (o *order) add(s string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.steps = append(o.steps, s)
}

func (o *order) get() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.steps)
}

type fakeMembership struct{ o *order }

func (m fakeMembership) EventID() id.EventID { return "$member" }
func (m fakeMembership) Leave(context.Context) error {
	m.o.add("leave")
	return nil
}
func (m fakeMembership) Abandon(context.Context) error {
	m.o.add("abandon")
	return nil
}
func (m fakeMembership) Take() rtc.MembershipStats { return rtc.MembershipStats{Restarts: 2} }

// fakeLK is an lk.Room; closeDisconnects makes Close report a disconnect as well, as
// the SDK does when a reconnect was in progress.
type fakeLK struct {
	o                *order
	done             chan struct{}
	once             sync.Once
	reason           string
	superseded       bool
	closeDisconnects bool

	mu   sync.Mutex
	outs map[string]func(media.VideoFrame)
}

func newFakeLK(o *order) *fakeLK { return &fakeLK{o: o, done: make(chan struct{})} }

func (l *fakeLK) disconnect(reason string, superseded bool) {
	l.once.Do(func() { l.reason, l.superseded = reason, superseded; close(l.done) })
}
func (l *fakeLK) Bound() <-chan struct{} { return nil }
func (l *fakeLK) Heard() <-chan struct{} { return nil }
func (l *fakeLK) Done() <-chan struct{}  { return l.done }

// HungUp and Lost name an identity, so that a test sees matrixCall pass it on.
func (l *fakeLK) HungUp(identity string) bool { return identity == "@gone:hs:DEV" }
func (l *fakeLK) Lost(identity string) bool   { return identity == "@lost:hs:DEV" }
func (l *fakeLK) Changes() <-chan struct{}    { return l.done }
func (l *fakeLK) Reason() string              { <-l.done; return l.reason }
func (l *fakeLK) Superseded() bool {
	select {
	case <-l.done:
		return l.superseded
	default:
		return false
	}
}
func (l *fakeLK) Take() lk.Stats { return lk.Stats{TxFrames: 50} }

// The camera calls are recorded in o as "subscribe SID", "low SID" or "medium SID"
// (SetCameraLow), "pause SID" and "keyframe SID";
// out is the last SubscribeCamera's of each camera.
func (l *fakeLK) SubscribeCamera(sid string, out func(media.VideoFrame)) {
	l.mu.Lock()
	if l.outs == nil {
		l.outs = map[string]func(media.VideoFrame){}
	}
	l.outs[sid] = out
	l.mu.Unlock()
	l.o.add("subscribe " + sid)
}
func (l *fakeLK) SetCameraLow(sid string, low bool) {
	if low {
		l.o.add("low " + sid)
	} else {
		l.o.add("medium " + sid)
	}
}
func (l *fakeLK) PauseCamera(sid string)    { l.o.add("pause " + sid) }
func (l *fakeLK) CameraKeyframe(sid string) { l.o.add("keyframe " + sid) }

// frame hands f to the camera sid's out, as its reader would.
func (l *fakeLK) frame(sid string, f media.VideoFrame) {
	l.mu.Lock()
	out := l.outs[sid]
	l.mu.Unlock()
	out(f)
}
func (l *fakeLK) Close() {
	l.o.add("close")
	if l.closeDisconnects {
		l.disconnect("SIGNAL_CLOSE", false)
	}
}

// fakeStage is the camera's rotate stage: it records its Close.
type fakeStage struct {
	frames
	o *order
}

func (s *fakeStage) Take() rotate.Stats { return rotate.Stats{Frames: 3, Starts: 1} }
func (s *fakeStage) Close()             { s.o.add("rotate close") }

func newTestCall(t *testing.T, cli *mautrix.Client, members []id.UserID) (*matrixCall, *fakeLK, *order) {
	t.Helper()
	if cli == nil {
		cli = &mautrix.Client{UserID: self}
	}
	o := &order{}
	c := newMatrixCall(cli, "!room:hs", &rtc.RoomInfo{Members: members}, fakeMembership{o}, VideoBridged, zerolog.Nop())
	c.own.join = func(context.Context) (membership, error) { o.add("join"); return fakeMembership{o}, nil }
	l := newFakeLK(o)
	c.lk = l
	go c.watch()
	return c, l, o
}

func waitDone(t *testing.T, c *matrixCall) {
	t.Helper()
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Done not closed")
	}
}

// Leave like a real client: the membership first (Element stops showing and ringing),
// then the stages (the camera's rotate stage, the VP8 one), then LiveKit; once only.
func TestMatrixHangupOrder(t *testing.T) {
	c, _, o := newTestCall(t, nil, nil)
	c.rot = &fakeStage{o: o}
	c.setVP8(&fakeVP8{o: o})
	if s := c.Stats(); s.Rotate != (rotate.Stats{Frames: 3, Starts: 1}) {
		t.Errorf("Stats.Rotate = %+v", s.Rotate)
	}
	c.Hangup("missed")
	c.Hangup("again")
	waitDone(t, c)
	if got := o.get(); !slices.Equal(got, []string{"leave", "rotate close", "transcode close", "close"}) {
		t.Errorf("teardown = %q, want leave, rotate close, transcode close, close", got)
	}
	if c.EndReason() != "missed" {
		t.Errorf("EndReason = %q", c.EndReason())
	}
}

// LiveKit disconnecting by itself only closes Done; Hangup still tears down, and the
// first reason stays.
func TestMatrixLiveKitDisconnectFirst(t *testing.T) {
	c, l, o := newTestCall(t, nil, nil)
	l.disconnect("server leave (ROOM_CLOSED)", false)
	waitDone(t, c)
	if len(o.get()) != 0 {
		t.Errorf("watcher tore down: %q", o.get())
	}
	c.Hangup("failed")
	if got := o.get(); !slices.Equal(got, []string{"leave", "close"}) {
		t.Errorf("teardown = %q", got)
	}
	if want := "livekit: server leave (ROOM_CLOSED)"; c.EndReason() != want {
		t.Errorf("EndReason = %q, want %q", c.EndReason(), want)
	}
}

// Kicked by another instance on our device: abandon the membership it shares.
func TestMatrixSupersededAbandons(t *testing.T) {
	c, l, o := newTestCall(t, nil, nil)
	l.disconnect("duplicate identity", true)
	waitDone(t, c)
	c.Hangup("failed")
	if got := o.get(); !slices.Equal(got, []string{"abandon", "close"}) {
		t.Errorf("teardown = %q, want abandon, close", got)
	}
}

// Handed over to our next call in the room: the membership stays, also if our own tile would
// come or go afterwards, and the hangup ends only the rest. A hidden tile has nothing to hand over.
func TestMatrixHandOver(t *testing.T) {
	for _, hidden := range []bool{false, true} {
		c, _, o := newTestCall(t, nil, nil)
		want := []string{"abandon", "close"}
		if hidden {
			c.own.hide()
			want = []string{"leave", "close"}
		}
		c.HandOver()
		c.own.hide()
		if err := c.own.show(); err != nil {
			t.Error(err)
		}
		c.Hangup("over")
		waitDone(t, c)
		if got := o.get(); !slices.Equal(got, want) {
			t.Errorf("hidden %v: %q, want %q", hidden, got, want)
		}
	}
}

// failingMembership is a membership whose leave and abandon get no answer: the error holds
// the request's URL, and so a ghost's phone number.
type failingMembership struct{ fakeMembership }

const leaveURL = "/state/org.matrix.msc3401.call.member/_@whatsapp_4917300000001:hs_WAVOICE_m.call"

func (failingMembership) Leave(context.Context) error   { return errors.New("Put " + leaveURL) }
func (failingMembership) Abandon(context.Context) error { return errors.New("Post " + leaveURL) }

func TestMatrixLeaveErrorMasked(t *testing.T) {
	for _, superseded := range []bool{false, true} {
		c, l, o := newTestCall(t, nil, nil)
		var log bytes.Buffer
		c.log = zerolog.New(&log)
		c.own = newOwnTile(failingMembership{fakeMembership{o}}, c.log)
		if superseded {
			l.disconnect("DUPLICATE_IDENTITY", true)
			waitDone(t, c)
		}
		c.Hangup("hung up")
		if s := log.String(); !strings.Contains(s, `"level":"error"`) || strings.Contains(s, "4917300000001") {
			t.Errorf("superseded %v: the log %s, want an error without the number", superseded, s)
		}
	}
}

// A disconnect LiveKit reports during our own Close does not replace our reason.
func TestMatrixHangupReasonWins(t *testing.T) {
	c, l, _ := newTestCall(t, nil, nil)
	l.closeDisconnects = true
	c.Hangup("everyone left the Matrix call")
	waitDone(t, c)
	if c.EndReason() != "everyone left the Matrix call" {
		t.Errorf("EndReason = %q", c.EndReason())
	}
}

// Setup failures before LiveKit is joined leave only the membership.
func TestMatrixHangupWithoutLiveKit(t *testing.T) {
	o := &order{}
	c := newMatrixCall(&mautrix.Client{UserID: self}, "!room:hs", &rtc.RoomInfo{}, fakeMembership{o}, VideoBridged, zerolog.Nop())
	c.Hangup("setup failed")
	waitDone(t, c)
	if got := o.get(); !slices.Equal(got, []string{"leave"}) {
		t.Errorf("teardown = %q, want leave", got)
	}
}

// Every remote track start adds a ring to the mixer; an end removes the oldest ring of
// that track, so a resubscribe whose new reader starts first keeps the new one.
func TestMatrixParticipantRings(t *testing.T) {
	c, _, _ := newTestCall(t, nil, nil)
	defer c.Hangup("done")
	tr := lk.RemoteTrack{Identity: "@alice:hs:DEV", TrackSID: "TR_1"}
	fill := func(s media.Sink, v float32) {
		buf := make([]float32, media.Samples(media.RingPrefill))
		for i := range buf {
			buf[i] = v
		}
		s.WritePCM(buf)
	}
	read := func() (float32, bool) {
		buf := make([]float32, media.FrameSamples)
		ok := c.AudioOut().ReadPCM(buf)
		return buf[0], ok
	}

	old := c.onAudio(tr)
	fill(old, 0.25)
	if v, ok := read(); !ok || v != 0.25 {
		t.Fatalf("one participant: %v %v, want 0.25", v, ok)
	}
	renewed := c.onAudio(tr) // SDK restart: the new reader starts before the old one ends
	fill(old, 0.25)
	fill(renewed, 0.5)
	if v, _ := read(); v != 0.75 {
		t.Fatalf("both rings: %v, want 0.75", v)
	}
	c.onAudioEnd(tr) // the old reader's EOF
	fill(old, 0.25)
	fill(renewed, 0.5)
	if v, _ := read(); v != 0.5 {
		t.Fatalf("after the old ring ended: %v, want 0.5", v)
	}
	s := c.Stats()
	if len(s.Rings) != 1 || s.Rings[tr].Out == 0 || s.LK.TxFrames != 50 || s.Membership.Restarts != 2 {
		t.Errorf("stats = %+v", s)
	}
	c.onAudioEnd(tr)
	c.onAudioEnd(tr) // more ends than starts: ignored
	if _, ok := read(); ok {
		t.Error("mixer still has audio without participants")
	}
	if s := c.Stats(); len(s.Rings) != 0 {
		t.Errorf("rings left: %+v", s.Rings)
	}
}

func TestMatrixPlayPublishes(t *testing.T) {
	c, _, _ := newTestCall(t, nil, nil)
	defer c.Hangup("done")
	buf := make([]float32, media.FrameSamples)
	if c.tx.ReadPCM(buf) {
		t.Error("track has audio before Play")
	}
	c.Play(media.NewClip([]float32{0.5}, true))
	if !c.tx.ReadPCM(buf) || buf[0] != 0.5 {
		t.Error("Play did not reach the published Switch")
	}
	if at := c.Stats().FirstSound; time.Since(at) > time.Minute {
		t.Errorf("FirstSound = %v after a loud frame", at)
	}
	c.Play(media.NewClip([]float32{0.001}, true))
	if !c.tx.ReadPCM(buf) || !c.Stats().FirstSound.IsZero() {
		t.Error("FirstSound after a new Play and silence")
	}
}

// Ring mentions the members Prepare found and relates to our membership; with none it
// sends nothing. Present reports every call.member state event, ours included.
func TestMatrixRingAndPresent(t *testing.T) {
	var mu sync.Mutex
	var sent map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path,
			"/_matrix/client/v3/rooms/!room:hs/send/"+rtc.NotificationType+"/"):
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			_ = json.Unmarshal(body, &sent)
			mu.Unlock()
			io.WriteString(w, `{"event_id":"$ring"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/_matrix/client/v3/rooms/!room:hs/state":
			now := time.Now().UnixMilli()
			member := func(sender, key string) map[string]any {
				return map[string]any{"type": rtc.CallMemberType, "state_key": key, "sender": sender,
					"event_id": "$" + key, "origin_server_ts": now, "room_id": "!room:hs",
					"content": map[string]any{"application": "m.call", "call_id": "", "expires": 14400000}}
			}
			joined := func(user id.UserID) map[string]any {
				return map[string]any{"type": "m.room.member", "state_key": user, "sender": user, "event_id": "$j" + user,
					"origin_server_ts": 1, "room_id": "!room:hs", "content": map[string]any{"membership": "join"}}
			}
			json.NewEncoder(w).Encode([]any{member(string(self), "_@bot:hs_BOT_m.call"),
				member(string(alice), key1), joined(self), joined(alice), joined("@bob:hs"),
				map[string]any{"type": rtc.CallMemberType, "state_key": "_@bob:hs_DEV_m.call", "sender": "@bob:hs",
					"event_id": "$left", "origin_server_ts": now, "room_id": "!room:hs", "content": map[string]any{}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	cli, err := mautrix.NewClient(srv.URL, self, "token")
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	empty, _, _ := newTestCall(t, cli, nil)
	defer empty.Hangup("done")
	if evt, err := empty.Ring(ctx, time.Minute); evt != "" || err != nil {
		t.Errorf("Ring without members = %q, %v", evt, err)
	}
	mu.Lock()
	if sent != nil {
		t.Error("rang without members")
	}
	mu.Unlock()

	c, _, _ := newTestCall(t, cli, []id.UserID{alice})
	defer c.Hangup("done")
	evt, err := c.Ring(ctx, 90*time.Second)
	if err != nil || evt != "$ring" {
		t.Fatalf("Ring = %q, %v", evt, err)
	}
	mu.Lock()
	rel, _ := sent["m.relates_to"].(map[string]any)
	mentions, _ := sent["m.mentions"].(map[string]any)
	mu.Unlock()
	if rel["event_id"] != "$member" || len(mentions["user_ids"].([]any)) != 1 || sent["lifetime"] != 90000.0 ||
		sent["m.call.intent"] != "audio" {
		t.Errorf("ring content = %v", sent)
	}
	// A video call rings as one: the intent is the call's (m6-plan D12).
	c.mode = VideoCall
	if _, err := c.Ring(ctx, 90*time.Second); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if sent["m.call.intent"] != "video" {
		t.Errorf("video call's ring = %v", sent)
	}
	mu.Unlock()

	present, err := c.Present(ctx)
	if err != nil {
		t.Fatal(err)
	}
	active := map[string]id.UserID{}
	for key, m := range present {
		if m.Active {
			active[key] = m.Sender
		}
	}
	if want := map[string]id.UserID{"_@bot:hs_BOT_m.call": self, key1: alice}; len(present) != 3 || !maps.Equal(active, want) {
		t.Errorf("Present = %v, want 3 keys, active %v", present, want)
	}
}

// OpenMatrix sends nothing; each JoinCall checks the room (rtc.Prepare) and finds the
// LiveKit service before it sends a membership.
func TestOpenMatrixJoinCallPrepares(t *testing.T) {
	var mu sync.Mutex
	var requests []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch {
		case r.URL.Path == "/_matrix/client/versions":
			io.WriteString(w, `{"versions":["v1.11"],"unstable_features":{"org.matrix.msc4140":true,"org.matrix.msc4143":true}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/_matrix/client/v3/rooms/!room:hs/state":
			state := func(typ, key string, content map[string]any) map[string]any {
				return map[string]any{"type": typ, "state_key": key, "sender": self, "event_id": "$" + typ + key,
					"origin_server_ts": 1, "room_id": "!room:hs", "content": content}
			}
			json.NewEncoder(w).Encode([]any{
				state("m.room.create", "", map[string]any{"room_version": "10"}),
				state("m.room.power_levels", "", map[string]any{"users": map[string]any{string(self): 100}}),
				state("m.room.member", string(self), map[string]any{"membership": "join"}),
				state("io.element.functional_members", "", map[string]any{"service_members": []string{"@whatsappbot:hs"}})})
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"errcode":"M_UNRECOGNIZED","error":"no"}`)
		}
	}))
	defer srv.Close()
	cli, err := mautrix.NewClient(srv.URL, self, "token")
	if err != nil {
		t.Fatal(err)
	}
	cli.Log = zerolog.Nop()

	m := OpenMatrix(cli, "!room:hs", &http.Client{}, zerolog.Nop())
	mu.Lock()
	if len(requests) != 0 {
		t.Errorf("OpenMatrix sent %q", requests)
	}
	mu.Unlock()
	for range 2 {
		if _, err := m.JoinCall(context.Background(), VideoBridged); err == nil || !strings.Contains(err.Error(), "rtc transports") {
			t.Fatalf("JoinCall = %v, want the rtc/transports error", err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	var states, puts int
	for _, r := range requests {
		switch {
		case r == "GET /_matrix/client/v3/rooms/!room:hs/state":
			states++
		case strings.HasPrefix(r, "PUT "):
			puts++
		}
	}
	if states != 2 || puts != 0 {
		t.Errorf("requests %q: want one state read per JoinCall and no membership", requests)
	}
}

// For answers from the RoomInfo at JoinCall: never Self or a service member (what
// IsService answered), every other user without callers.
func TestMatrixFor(t *testing.T) {
	c := newMatrixCall(&mautrix.Client{UserID: self}, "!room:hs",
		&rtc.RoomInfo{Members: []id.UserID{alice}, Service: []id.UserID{"@whatsappbot:hs"}}, fakeMembership{&order{}}, VideoBridged, zerolog.Nop())
	c.setCallers(nil)
	if c.For("@whatsappbot:hs") || !c.For(alice) || c.For(self) || !c.For("@bob:hs") {
		t.Error("For does not match RoomInfo.Service and Self")
	}
	if !slices.Equal(c.members, []id.UserID{alice}) {
		t.Errorf("ring members %v", c.members)
	}
}

// With callers (m8-plan D46) the call is for them only: another human is not rung (the
// ring's members) and For refuses them; Self and the service members stay refused.
func TestMatrixForCallers(t *testing.T) {
	const bob = id.UserID("@bob:hs")
	info := &rtc.RoomInfo{Members: []id.UserID{alice, bob}, Service: []id.UserID{"@whatsappbot:hs"}}
	c := newMatrixCall(&mautrix.Client{UserID: self}, "!room:hs", info, fakeMembership{&order{}}, VideoBridged, zerolog.Nop())
	c.setCallers(func(u id.UserID) bool { return u == bob || u == "@whatsappbot:hs" || u == self })
	if !c.For(bob) || c.For(alice) || c.For("@whatsappbot:hs") || c.For(self) {
		t.Error("For does not follow the callers")
	}
	if !slices.Equal(c.members, []id.UserID{bob}) || !slices.Equal(info.Members, []id.UserID{alice, bob}) {
		t.Errorf("ring members %v, room info %v", c.members, info.Members)
	}
	m := OpenMatrix(&mautrix.Client{UserID: self}, "!room:hs", &http.Client{}, zerolog.Nop())
	if w := m.WithCallers(func(id.UserID) bool { return true }); w == m || w.callers == nil || m.callers != nil ||
		w.room != m.room {
		t.Error("WithCallers changed its receiver or lost the room")
	}
	if m.WithCallers(nil).callers != nil {
		t.Error("WithCallers(nil)")
	}

	// The ring mentions whom For takes, also if the room's members named the bot or us.
	info = &rtc.RoomInfo{Members: []id.UserID{bob, "@whatsappbot:hs", self}, Service: []id.UserID{"@whatsappbot:hs"}}
	for _, callers := range []func(id.UserID) bool{nil, func(id.UserID) bool { return true }} {
		c = newMatrixCall(&mautrix.Client{UserID: self}, "!room:hs", info, fakeMembership{&order{}}, VideoBridged, zerolog.Nop())
		c.setCallers(callers)
		if !slices.Equal(c.members, []id.UserID{bob}) {
			t.Errorf("callers %v: ring members %v", callers != nil, c.members)
		}
	}
}

// With callers only their devices are heard and seen (m8b-plan D68): no ghost, no
// hand-invited human, not the bot; a call for nobody hears nobody. An identity that names
// no Matrix user is nobody's, with one warning, its number masked. Without callers (DM
// portals) LiveKit is asked for everyone, as before.
func TestMatrixHears(t *testing.T) {
	const owner = id.UserID("@owner:hs:8448")
	info := &rtc.RoomInfo{Service: []id.UserID{"@whatsappbot:hs"}}
	join := func(callers func(id.UserID) bool) (*matrixCall, *bytes.Buffer) {
		logs := &bytes.Buffer{}
		c := newMatrixCall(&mautrix.Client{UserID: self}, "!room:hs", info, fakeMembership{&order{}}, VideoNone, zerolog.New(logs))
		c.setCallers(callers)
		return c, logs
	}
	c, _ := join(nil)
	if c.lkOptions("", "").Hears != nil {
		t.Error("a call without callers asks whom to hear")
	}

	c, logs := join(func(u id.UserID) bool { return u == owner || u == "@whatsappbot:hs" || u == self }) // as For
	hears := c.lkOptions("", "").Hears
	for identity, want := range map[string]bool{
		"@owner:hs:8448:ABCDEF":             true,
		"@owner:hs:8448:other_device":       true,
		"@owner:hs:ABCDEF":                  false, // another server's owner
		"@carol:hs:ABCDEF":                  false,
		"@whatsapp_4917312345678:hs:WAG123": false,
		"@whatsappbot:hs:WABOT":             false,
		string(self) + ":WABOT":             false,
	} {
		if got := hears(identity); got != want {
			t.Errorf("%s: heard %v, want %v", identity, got, want)
		}
	}
	if logs.Len() != 0 {
		t.Errorf("readable identities warned:\n%s", logs)
	}
	for _, identity := range []string{"kq3/unreadable4917312345678=", "", "@owner:hs", "owner:hs:ABCDEF", ":", "a:b"} {
		if hears(identity) {
			t.Errorf("%q: heard", identity)
		}
	}
	if n := strings.Count(logs.String(), `"level":"warn"`); n != 1 || strings.Contains(logs.String(), "4917312345678") {
		t.Errorf("%d warnings, want one without the number:\n%s", n, logs)
	}

	c, _ = join(func(id.UserID) bool { return false }) // a tile
	if c.lkOptions("", "").Hears("@owner:hs:8448:ABCDEF") {
		t.Error("a call for nobody hears someone")
	}
}

// Notice marks its body sensitive: mautrix logs request bodies, and a notice names the
// contact (m5-plan §10).
func TestMatrixNoticeNotLogged(t *testing.T) {
	const text = "WhatsApp call from Alice (+491) ended after 0:42"
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || !strings.HasPrefix(r.URL.Path, "/_matrix/client/v3/rooms/!room:hs/send/m.room.message/") {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"errcode":"M_UNRECOGNIZED","error":"no"}`)
			return
		}
		json.NewDecoder(r.Body).Decode(&got)
		io.WriteString(w, `{"event_id":"$notice"}`)
	}))
	defer srv.Close()
	cli, err := mautrix.NewClient(srv.URL, self, "token")
	if err != nil {
		t.Fatal(err)
	}
	var logs strings.Builder
	cli.Log = zerolog.New(&logs).Level(zerolog.TraceLevel)

	if err := OpenMatrix(cli, "!room:hs", &http.Client{}, zerolog.Nop()).Notice(context.Background(), text+"\xff"); err != nil {
		t.Fatal(err)
	}
	if got["msgtype"] != "m.notice" || got["body"] != text+"\uFFFD" { // a name that is no valid UTF-8 costs no notice
		t.Errorf("sent %v", got)
	}
	if strings.Contains(logs.String(), "Alice") || !strings.Contains(logs.String(), "<sensitive content omitted>") {
		t.Errorf("the notice text reached mautrix's log:\n%s", logs.String())
	}
}

// HungUp, Lost and Changes are LiveKit's, and nobody's before ConnectMedia joined it.
func TestMatrixHungUp(t *testing.T) {
	c := &matrixCall{}
	if c.HungUp("@gone:hs:DEV") || c.Lost("@lost:hs:DEV") || c.Changes() != nil {
		t.Error("someone hung up or was lost before LiveKit was joined")
	}
	l := newFakeLK(&order{})
	c.lk = l
	if !c.HungUp("@gone:hs:DEV") || c.HungUp("@here:hs:DEV") || !c.Lost("@lost:hs:DEV") || c.Lost("@here:hs:DEV") || c.Changes() != l.Changes() {
		t.Error("not what LiveKit says")
	}
}
