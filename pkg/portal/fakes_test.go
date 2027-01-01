package portal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	bot    = id.UserID("@bot:hs")
	owner  = id.UserID("@alice:hs")
	carol  = id.UserID("@carol:hs")
	ghostA = id.UserID("@whatsapp_4917300000001:hs") // a phone-number ghost, as mautrix-whatsapp's
	ghostB = id.UserID("@whatsapp_4917300000002:hs")
	roomA  = id.RoomID("!a:hs")
	roomB  = id.RoomID("!b:hs")
	roomX  = id.RoomID("!x:hs") // not a portal
	roomG  = id.RoomID("!g:hs") // a group portal (newGroupEnv)
	loginA = LoginKey("4900000001")
	label  = "Alice (+491)"
	// groupID is groupG without its server.
	groupID = "4917300000009-1600000000"
)

var (
	peerA = "111@lid"
	peerB = "222@lid"
	// groupG is roomG's group, old-style: its ID carries a (fake) creator's number, which
	// must reach no log line (m8-plan D56).
	groupG = groupID + "@g.us"
	// membersG are groupG's other members as GroupCallTargets reads them: LIDs.
	membersG = []string{"333@lid", "444@lid", "555@lid"}
)

// waNet is WhatsApp (waportal.Network, which this package may not import; that package's
// test pins the values), sigNet a network
// without group calls.
var (
	waNet = Network{Network: bridge.Network{Name: "WhatsApp", Codec: media.H264}, GhostDevice: "WAVOICE", BotDevice: "WABOT",
		KVPrefix: "wa_rtc_calls", Groups: true}
	sigNet = Network{Network: bridge.Network{Name: "Signal", Codec: media.VP8}, GhostDevice: "SIGVOICE", BotDevice: "SIGBOT",
		KVPrefix: "signal_rtc_calls"}
)

// waNet's devices and texts, as most tests expect them; TestTexts has the texts' wording.
const (
	GhostDevice id.DeviceID = "WAVOICE"
	BotDevice   id.DeviceID = "WABOT"
)

var (
	noticeBusy              = waNet.noticeBusy()
	noticeNotConnected      = waNet.noticeNotConnected()
	noticeSweeping          = waNet.noticeSweeping()
	noticeCallEnded         = waNet.noticeCallEnded()
	noticeSettingUnreadable = waNet.noticeSettingUnreadable()
	noticeCallsOff          = waNet.noticeCallsOff
	groupLeaveHint          = waNet.groupLeaveHint()
	noticeRejoined          = waNet.noticeRejoined
	noticeGroupCallEnded    = waNet.noticeGroupCallEnded
	replyInElementCall      = waNet.replyInElementCall
	replyNotOwner           = waNet.replyNotOwner()
	replyInCall             = waNet.replyInCall()
	replyNoMembers          = waNet.replyNoMembers()
	replyRoster             = waNet.replyRoster()
	replyGroupRing          = waNet.replyGroupRing()
	replyGroupVideoRing     = waNet.replyGroupVideoRing()
)

// hsReq is one request the fake homeserver answered.
type hsReq struct {
	Method, Path string // the decoded path below /_matrix/client/
	User         id.UserID
	Device       id.DeviceID
	Body         map[string]any
	Raw          string    // the body as sent
	At, Done     time.Time // received, answered
}

// stateEvt is one state event of the fake homeserver.
type stateEvt struct {
	sender  id.UserID
	content map[string]any
	ts      int64
}

// fakeHS is a homeserver with room state, devices and MSC4140 delayed events, acting
// for appservice users (user_id / device_id query parameters). A request as a device
// that does not exist gets M_UNKNOWN_DEVICE, as on Synapse.
type fakeHS struct {
	t *testing.T

	mu      sync.Mutex
	reqs    []hsReq
	state   map[id.RoomID]map[string]map[string]stateEvt // room → type → state key → event
	devices map[id.UserID]map[id.DeviceID]bool
	delayed map[string][4]string // delay_id → room, type, state key, sender
	n       int
	// hold, if set, runs before a request is answered (it may block).
	hold func(r hsReq)
	// deliver, if set, gets the ring notifications sent, as the appservice does.
	deliver func(context.Context, *event.Event)
}

func newFakeHS(t *testing.T) *fakeHS {
	f := &fakeHS{t: t, state: map[id.RoomID]map[string]map[string]stateEvt{},
		devices: map[id.UserID]map[id.DeviceID]bool{}, delayed: map[string][4]string{}}
	return f
}

// fakeHSURL is where every fakeHS answers, through its RoundTrip.
const fakeHSURL = "http://hs.test"

// RoundTrip answers without a socket, so a test may run in a synctest bubble. A request to
// any other host is refused, and a hold that panics with http.ErrAbortHandler breaks the
// connection, as in net/http.
func (f *fakeHS) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme+"://"+r.URL.Host != fakeHSURL {
		return nil, errors.New("connection refused")
	}
	if r.Body == nil {
		r.Body = http.NoBody
	}
	defer r.Body.Close()
	answered := make(chan *http.Response, 1)
	aborted := make(chan struct{})
	go func() {
		defer func() {
			switch p := recover(); p {
			case nil:
			case http.ErrAbortHandler:
				close(aborted)
			default:
				panic(p)
			}
		}()
		w := httptest.NewRecorder()
		f.serve(w, r)
		answered <- w.Result()
	}()
	select {
	case resp := <-answered:
		return resp, nil
	case <-aborted:
		return nil, io.ErrUnexpectedEOF
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
}

// portal sets up a DM portal: v10, the bot at 9001 and the only service member, owner
// and ghost joined at 0; migrated portals have callLevels.
func (f *fakeHS) portal(room id.RoomID, ghost id.UserID, migrated bool) {
	events := map[string]any{"m.room.name": float64(0), "m.room.tombstone": float64(100)}
	if migrated {
		for t, l := range callLevels {
			events[t.Type] = float64(l)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setState(room, "m.room.create", "", bot, map[string]any{"room_version": "10", "creator": string(bot)})
	f.setState(room, "m.room.power_levels", "", bot,
		map[string]any{"users": map[string]any{string(bot): float64(9001)}, "events": events})
	f.setState(room, "io.element.functional_members", "", bot, map[string]any{"service_members": []any{string(bot)}})
	for _, u := range []id.UserID{owner, ghost, bot} {
		f.setState(room, "m.room.member", string(u), u, map[string]any{"membership": "join"})
	}
}

func (f *fakeHS) serve(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	req := hsReq{Method: r.Method, Path: strings.TrimPrefix(r.URL.Path, "/_matrix/client/"),
		User: id.UserID(r.URL.Query().Get("user_id")), Device: id.DeviceID(r.URL.Query().Get("device_id")), At: time.Now()}
	_ = json.Unmarshal(raw, &req.Body)
	req.Raw = string(raw)
	f.mu.Lock()
	hold := f.hold
	f.mu.Unlock()
	if hold != nil {
		hold(req)
	}
	f.mu.Lock()
	status, resp := f.answer(req)
	if ring := f.ringSent(req, resp); ring != nil && f.deliver != nil {
		// Synapse hands the appservice a room's events in order, so the ring comes before any
		// answer to it; its request's response may come after both.
		f.mu.Unlock()
		f.deliver(context.Background(), ring)
		f.mu.Lock()
	}
	req.Done = time.Now()
	f.reqs = append(f.reqs, req)
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// ringSent is the ring notification that req sent, resp being its answer, or nil.
func (f *fakeHS) ringSent(req hsReq, resp any) *event.Event {
	p := strings.Split(req.Path, "/")
	if len(p) != 6 || p[3] != "send" || p[4] != rtc.NotificationType {
		return nil
	}
	sent, _ := resp.(map[string]any)["event_id"].(string)
	return &event.Event{Type: rtc.NotificationEventType, Sender: req.User, RoomID: id.RoomID(p[2]), ID: id.EventID(sent),
		Content: event.Content{Raw: req.Body}}
}

func errResp(code string) map[string]any { return map[string]any{"errcode": code, "error": code} }

// answer answers req; f.mu is held.
func (f *fakeHS) answer(req hsReq) (int, any) {
	p := strings.Split(req.Path, "/")
	if req.Path == "versions" {
		return 200, map[string]any{"versions": []string{"v1.11"},
			"unstable_features": map[string]bool{"org.matrix.msc4140": true, "org.matrix.msc4143": true}}
	}
	if len(p) == 3 && p[1] == "devices" && req.Method == http.MethodPut {
		if f.devices[req.User] == nil {
			f.devices[req.User] = map[id.DeviceID]bool{}
		}
		f.devices[req.User][id.DeviceID(p[2])] = true
		return 200, map[string]any{}
	}
	if req.Device != "" && !f.devices[req.User][req.Device] {
		return 400, errResp("M_UNKNOWN_DEVICE")
	}
	f.n++
	switch {
	case len(p) == 4 && p[1] == "rooms" && p[3] == "state" && req.Method == http.MethodGet:
		var evts []map[string]any
		for typ, keys := range f.state[id.RoomID(p[2])] {
			for key, se := range keys {
				evts = append(evts, map[string]any{"type": typ, "state_key": key, "content": se.content,
					"sender": string(se.sender), "event_id": "$state", "origin_server_ts": se.ts, "room_id": p[2]})
			}
		}
		return 200, evts
	case len(p) == 6 && p[1] == "rooms" && p[3] == "state" && req.Method == http.MethodGet:
		se, ok := f.state[id.RoomID(p[2])][p[4]][p[5]]
		if !ok {
			return 404, errResp("M_NOT_FOUND")
		}
		return 200, se.content
	case len(p) == 6 && p[1] == "rooms" && p[3] == "state" && req.Method == http.MethodPut:
		f.setState(id.RoomID(p[2]), p[4], p[5], req.User, req.Body)
		return 200, map[string]any{"event_id": fmt.Sprintf("$s%d", f.n)}
	case len(p) == 6 && p[1] == "rooms" && p[3] == "send":
		return 200, map[string]any{"event_id": fmt.Sprintf("$e%d", f.n)}
	case req.Path == "unstable/org.matrix.msc4143/rtc/transports":
		return 200, map[string]any{"rtc_transports": []any{
			map[string]any{"type": "livekit", "livekit_service_url": "https://lk.hs"}}}
	case req.Path == "unstable/org.matrix.msc4140/delayed_events":
		return 200, map[string]any{"delayed_events": []any{}}
	case len(p) == 7 && p[2] == "rooms" && p[4] == "delayed_event":
		key, _ := req.Body["state_key"].(string)
		d := fmt.Sprintf("d%d", f.n)
		f.delayed[d] = [4]string{p[3], p[5], key, string(req.User)}
		return 200, map[string]any{"delay_id": d}
	case len(p) == 5 && p[2] == "delayed_events" && req.Method == http.MethodPost:
		d, ok := f.delayed[p[3]]
		if !ok {
			return 404, errResp("M_NOT_FOUND")
		}
		if p[4] == "send" {
			f.setState(id.RoomID(d[0]), d[1], d[2], id.UserID(d[3]), map[string]any{})
		}
		if p[4] != "restart" {
			delete(f.delayed, p[3])
		}
		return 200, map[string]any{}
	}
	return 404, errResp("M_UNRECOGNIZED")
}

// setState stores a state event; f.mu must be held.
func (f *fakeHS) setState(room id.RoomID, typ, key string, sender id.UserID, content map[string]any) {
	if content == nil {
		content = map[string]any{}
	}
	if f.state[room] == nil {
		f.state[room] = map[string]map[string]stateEvt{}
	}
	if f.state[room][typ] == nil {
		f.state[room][typ] = map[string]stateEvt{}
	}
	f.state[room][typ][key] = stateEvt{sender: sender, content: content, ts: time.Now().UnixMilli()}
}

// content is a state event's content (nil = none).
func (f *fakeHS) content(room id.RoomID, typ, key string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state[room][typ][key].content
}

func (f *fakeHS) setHold(hold func(r hsReq)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold = hold
}

func (f *fakeHS) dropDevice(user id.UserID, device id.DeviceID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.devices[user], device)
}

// requests are the answered requests matching keep, in order.
func (f *fakeHS) requests(keep func(r hsReq) bool) []hsReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(f.reqs), func(r hsReq) bool { return !keep(r) })
}

// sent are the timeline events of type typ sent in room.
func (f *fakeHS) sent(room id.RoomID, typ string) []hsReq {
	prefix := "v3/rooms/" + string(room) + "/send/" + typ + "/"
	return f.requests(func(r hsReq) bool { return r.Method == http.MethodPut && strings.HasPrefix(r.Path, prefix) })
}

// stateSent are the state events of type typ sent in room.
func (f *fakeHS) stateSent(room id.RoomID, typ string) []hsReq {
	prefix := "v3/rooms/" + string(room) + "/state/" + typ + "/"
	return f.requests(func(r hsReq) bool { return r.Method == http.MethodPut && strings.HasPrefix(r.Path, prefix) })
}

// devicePuts are the device creations for user.
func (f *fakeHS) devicePuts(user id.UserID) int {
	return len(f.requests(func(r hsReq) bool {
		return r.Method == http.MethodPut && strings.HasPrefix(r.Path, "v3/devices/") && r.User == user
	}))
}

// notices are the m.notice bodies user sent in room.
func (f *fakeHS) notices(room id.RoomID, user id.UserID) []string {
	var out []string
	for _, r := range f.sent(room, "m.room.message") {
		if r.User == user {
			body, _ := r.Body["body"].(string)
			out = append(out, body)
		}
	}
	return out
}

// declines are the users who declined notification in room, in order.
func (f *fakeHS) declines(room id.RoomID, notification id.EventID) []id.UserID {
	var out []id.UserID
	for _, r := range f.sent(room, rtc.DeclineType) {
		rel, _ := r.Body["m.relates_to"].(map[string]any)
		if rel["event_id"] == string(notification) && rel["rel_type"] == "m.reference" {
			out = append(out, r.User)
		}
	}
	return out
}

// groupPortal sets up a group portal as mautrix-whatsapp's: v10, the bot at 9001 and the
// only service member, state_default 99 and no call entries (m8-plan facts), events_default
// 50 in an announcement group; owner, carol and two ghosts joined.
func (f *fakeHS) groupPortal(room id.RoomID, announce bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setState(room, "m.room.create", "", bot, map[string]any{"room_version": "10", "creator": string(bot)})
	eventsDefault := 0.0
	if announce {
		eventsDefault = 50
	}
	f.setState(room, "m.room.power_levels", "", bot, map[string]any{"users": map[string]any{string(bot): float64(9001)},
		"state_default": float64(99), "events_default": eventsDefault, "events": map[string]any{"m.room.name": float64(50)}})
	f.setState(room, "io.element.functional_members", "", bot, map[string]any{"service_members": []any{string(bot)}})
	for _, u := range []id.UserID{owner, carol, ghostA, ghostB, bot} {
		f.setState(room, "m.room.member", string(u), u, map[string]any{"membership": "join"})
	}
}

// fakeResolver knows the portals of login.
type fakeResolver struct {
	mu         sync.Mutex
	login      LoginKey
	rooms      map[id.RoomID]Room
	err        error
	groupErr   error                // Outbound's error for a group portal, if set (ErrSharedPortal, ErrNoLogin)
	inbound    func()               // runs at the start of Inbound, if set
	inboundErr error                // Inbound's error, if set
	members    map[string]id.UserID // Member's: who has a ghost in every group portal
}

func (r *fakeResolver) Inbound(_ context.Context, login LoginKey, peer string) (*Room, error) {
	if r.inbound != nil {
		r.inbound()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.err != nil:
		return nil, r.err
	case r.inboundErr != nil:
		return nil, r.inboundErr
	}
	for _, room := range r.rooms {
		if room.Peer == peer && login == r.login {
			return &room, nil
		}
	}
	return nil, ErrNoPortal
}

func (r *fakeResolver) Outbound(_ context.Context, roomID id.RoomID, _ id.UserID) (*Room, LoginKey, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return nil, "", r.err
	}
	room, ok := r.rooms[roomID]
	if !ok {
		return nil, "", nil
	}
	if room.Group && r.groupErr != nil {
		return nil, "", r.groupErr
	}
	return &room, r.login, nil
}

func (r *fakeResolver) Member(ctx context.Context, login LoginKey, _ id.RoomID, person string) (id.UserID, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ghost := r.members[person]
	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case r.err != nil:
		return "", r.err
	case ghost == "" || login != r.login:
		return "", bridge.ErrNoGhost
	}
	return ghost, nil
}

// isGroup reports whether room is a group portal.
func (r *fakeResolver) isGroup(room id.RoomID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rooms[room].Group
}

// fakeKV is an in-memory kv_store. Like bridgev2's KVQuery it fails on a done context, so
// a read on a cancelled one fails here too; err, if set, fails every request.
type fakeKV struct {
	mu     sync.Mutex
	m      map[string]string
	err    error
	onRead func(key string) // runs in Get once it has its answer, if set (may block: the answer is late)
}

func (k *fakeKV) Get(ctx context.Context, key string) (string, error) {
	k.mu.Lock()
	onRead, v, err := k.onRead, k.m[key], k.fail(ctx)
	k.mu.Unlock()
	if onRead != nil {
		onRead(key)
	}
	if err != nil {
		return "", err
	}
	return v, nil
}

func (k *fakeKV) Set(ctx context.Context, key, value string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := k.fail(ctx); err != nil {
		return err
	}
	k.m[key] = value
	return nil
}

func (k *fakeKV) Delete(ctx context.Context, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := k.fail(ctx); err != nil {
		return err
	}
	delete(k.m, key)
	return nil
}

// fail is the request's error: ctx's, or err. k.mu must be held.
func (k *fakeKV) fail(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return k.err
}

// change sets the fake's own fields while something may be reading.
func (k *fakeKV) change(f func()) {
	k.mu.Lock()
	defer k.mu.Unlock()
	f()
}

// set stores key directly (a test's setup).
func (k *fakeKV) set(key, value string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.m[key] = value
}

func (k *fakeKV) markers(t *testing.T) []marker {
	t.Helper()
	k.mu.Lock()
	raw := k.m[waNet.markersKey(loginA)]
	k.mu.Unlock()
	if raw == "" {
		return nil
	}
	var ms []marker
	if err := json.Unmarshal([]byte(raw), &ms); err != nil {
		t.Fatal(err)
	}
	return ms
}

func (k *fakeKV) setMarkers(t *testing.T, ms ...marker) {
	t.Helper()
	raw, err := json.Marshal(ms)
	if err != nil {
		t.Fatal(err)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.m[waNet.markersKey(loginA)] = string(raw)
}

// fakeSession is a connected WhatsApp session whose Dial and DialGroup hand out fakeLegs;
// every group has the members targets (or fails with targetsErr).
type fakeSession struct {
	disconnected atomic.Bool
	dials        atomic.Int32 // Dial's and DialGroup's
	dialErr      error
	legs         chan *fakeLeg // every dialled leg
	targets      []string
	targetsErr   error
	rosterReads  atomic.Int32
	offering     func(offering func(callID string)) // runs in Dial, if set
	over         chan struct{}                      // GroupCallOver's
}

func newFakeSession() *fakeSession { return &fakeSession{legs: make(chan *fakeLeg, 8)} }

func (s *fakeSession) Connected() bool { return !s.disconnected.Load() }

func (s *fakeSession) Dial(_ context.Context, _ string, video bool, offering func(string), _ zerolog.Logger) (
	bridge.OutboundLeg, error) {
	s.dials.Add(1)
	if s.offering != nil {
		s.offering(offering)
	}
	if s.dialErr != nil {
		return nil, s.dialErr
	}
	leg := newFakeLeg()
	leg.video = video
	s.legs <- leg
	return leg, nil
}

func (s *fakeSession) GroupCallTargets(context.Context, string) ([]string, error) {
	s.rosterReads.Add(1)
	return slices.Clone(s.targets), s.targetsErr
}

func (s *fakeSession) DialGroup(_ context.Context, group string, targets []string, video bool,
	_ zerolog.Logger) (bridge.OutboundLeg, error) {
	s.dials.Add(1)
	if s.dialErr != nil {
		return nil, s.dialErr
	}
	leg := newFakeLeg()
	leg.group, leg.targets, leg.video = group, targets, video
	s.legs <- leg
	return leg, nil
}

func (s *fakeSession) GroupCallOver(context.Context, string) <-chan struct{} { return s.over }

func (s *fakeSession) IsGroupCall(targets []string) bool { return len(targets) != 1 }

func (s *fakeSession) MaxGroupTargets() int { return 31 }

func (s *fakeSession) Label(context.Context, string) string { return label }

// LogPeer masks peer, so the tests tell that a peer reaches the log only through it
// (pkg/waportal tests WhatsApp's own rule).
func (s *fakeSession) LogPeer(_ context.Context, peer string) string {
	return logid.Mask(peer)
}

// fakeLeg is a WhatsApp leg in both directions that records what is done to it.
type fakeLeg struct {
	ready, accepted, done chan struct{}
	out                   media.Source
	video                 bool     // outbound: dialled as a WhatsApp video call
	group                 string   // DialGroup's group (empty: Dial's leg)
	targets               []string // DialGroup's targets

	mu                sync.Mutex
	log               []string // "answer", "reject", "drop", "hangup <reason>"
	hungUpAt          time.Time
	reason            string
	in, ringing, away []string         // Members'
	ringErr           map[string]error // RingMember's, by person
}

func newFakeLeg() *fakeLeg {
	return &fakeLeg{ready: make(chan struct{}), accepted: make(chan struct{}), done: make(chan struct{}),
		out: media.NewRing(0, 1)}
}

func (l *fakeLeg) record(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log = append(l.log, s)
}

func (l *fakeLeg) calls() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.log)
}

// end ends the leg as WhatsApp would.
func (l *fakeLeg) end(reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.done:
	default:
		l.reason = reason
		close(l.done)
	}
}

func (l *fakeLeg) accept() { close(l.accepted) }

func (l *fakeLeg) PauseMedia(paused bool) {
	if paused {
		l.record("pause")
	} else {
		l.record("resume")
	}
}

func (l *fakeLeg) Members() (in, ringing, out []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.in, l.ringing, l.away
}

func (l *fakeLeg) RingMember(_ context.Context, person string) error {
	l.record("ring " + person)
	return l.ringErr[person]
}

func (l *fakeLeg) Play(media.Source)         {}
func (l *fakeLeg) AudioOut() media.Source    { return l.out }
func (l *fakeLeg) Done() <-chan struct{}     { return l.done }
func (l *fakeLeg) Ready() <-chan struct{}    { return l.ready }
func (l *fakeLeg) Accepted() <-chan struct{} { return l.accepted }
func (l *fakeLeg) Refused() bool             { return false }
func (l *fakeLeg) Stats() (rx, tx media.RingStats) {
	return media.RingStats{In: media.SampleRate}, media.RingStats{}
}
func (l *fakeLeg) EndReason() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reason
}
func (l *fakeLeg) Hangup(reason string) {
	l.mu.Lock()
	l.hungUpAt = time.Now()
	l.mu.Unlock()
	l.record("hangup " + reason)
	l.end(reason)
}
func (l *fakeLeg) Answer() error { l.record("answer"); return nil }
func (l *fakeLeg) EndLocally(reason string) bool {
	if l.EndReason() != "" { // as wa.Leg: over already
		return false
	}
	l.record("drop")
	l.end(reason)
	return true
}
func (l *fakeLeg) Reject() error { l.record("reject"); l.end("rejected"); return nil }

// fakeCall is the ghost's MatrixCall without LiveKit: its membership, ring and reads go
// to the fake homeserver as the ghost's call device.
type fakeCall struct {
	joinOptions
	cli    *mautrix.Client
	room   id.RoomID
	key    string
	out    media.Source
	hangup func() // runs at the start of Hangup, if set (may block)
	env    *env   // its lost, silent and changed

	handedOver atomic.Bool

	done     chan struct{}
	once     sync.Once
	mu       sync.Mutex
	reason   string
	hungUpAt time.Time
	ring     id.EventID
}

func (c *fakeCall) Play(media.Source)      {}
func (c *fakeCall) AudioOut() media.Source { return c.out }
func (c *fakeCall) Done() <-chan struct{}  { return c.done }
func (c *fakeCall) Self() id.UserID        { return c.cli.UserID }
func (c *fakeCall) For(u id.UserID) bool {
	return u != c.cli.UserID && u != bot && (c.callers == nil || c.callers(u))
}
func (c *fakeCall) ConnectMedia(context.Context, media.VideoCodec) error {
	return nil
}
func (c *fakeCall) Bound() <-chan struct{}    { return nil }
func (c *fakeCall) Heard() <-chan struct{}    { return nil }
func (c *fakeCall) HungUp(string) bool        { return !c.env.lost.Load() }
func (c *fakeCall) Lost(string) bool          { return c.env.silent.Load() }
func (c *fakeCall) Changes() <-chan struct{}  { return c.env.changed }
func (c *fakeCall) Stats() bridge.MatrixStats { return bridge.MatrixStats{} }
func (c *fakeCall) Ring(ctx context.Context, lifetime time.Duration) (id.EventID, error) {
	ring, err := rtc.Ring(ctx, c.cli, c.room, "$ghostmember", []id.UserID{owner}, lifetime, rtc.IntentAudio)
	c.mu.Lock()
	c.ring = ring
	c.mu.Unlock()
	return ring, err
}
func (c *fakeCall) Present(ctx context.Context) (map[string]rtc.CallMember, error) {
	return rtc.CallMembers(ctx, c.cli, c.room, time.Now())
}
func (c *fakeCall) EndReason() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reason
}
func (c *fakeCall) HandOver() { c.handedOver.Store(true) }
func (c *fakeCall) Hangup(reason string) {
	c.mu.Lock()
	c.hungUpAt = time.Now()
	hangup := c.hangup
	c.mu.Unlock()
	if hangup != nil {
		hangup()
	}
	c.once.Do(func() {
		if !c.handedOver.Load() {
			_, _ = c.cli.SendStateEvent(context.Background(), c.room, rtc.CallMemberEventType, c.key, map[string]any{})
		}
		c.mu.Lock()
		c.reason = reason
		c.mu.Unlock()
		close(c.done)
	})
}

// env is a hub on the fakes with loginA attached.
type env struct {
	t     *testing.T
	hs    *fakeHS
	res   *fakeResolver
	kv    *fakeKV
	sess  *fakeSession
	h     *Hub
	l     *login
	logs  *syncBuffer
	calls chan *fakeCall // every ghost join, a person's tile too, and the bot's as a group portal's identity
	// botModes are the modes of the bot's joins (the pulse), in order.
	botModes chan bridge.VideoMode
	// realGroup, if set, gets the bot's group-portal calls, which then join through New's
	// own join (the real bridge.Matrix) instead of ghostJoin.
	realGroup chan bridge.MatrixCall
	// beforeJoin, if set, runs in the ghost's join before its membership is sent.
	beforeJoin func()
	hangup     func() // becomes every ghost call's hangup hook
	// lost: whoever leaves a call lost the connection; false: they hang up.
	lost atomic.Bool
	// silent: whoever is in a call was sending and sends no more; changed tells the call.
	silent  atomic.Bool
	changed chan struct{}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// lines are the JSON log lines with message msg, oldest first.
func (s *syncBuffer) lines(msg string) []map[string]any {
	var out []map[string]any
	for _, l := range strings.Split(s.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["message"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// line is the latest line with message msg, or nil.
func (s *syncBuffer) line(msg string) map[string]any {
	if ls := s.lines(msg); len(ls) > 0 {
		return ls[len(ls)-1]
	}
	return nil
}

// newEnv makes a WhatsApp hub with cfg (Enabled is set) on the fakes; set e.h.t before attach.
func newEnv(t *testing.T, cfg Config) *env { return newEnvOn(t, waNet, cfg) }

// newEnvOn is newEnv with a hub of net.
func newEnvOn(t *testing.T, net Network, cfg Config) *env {
	cfg.Enabled = true
	e := &env{t: t, hs: newFakeHS(t), kv: &fakeKV{m: map[string]string{}}, sess: newFakeSession(), changed: make(chan struct{}, 1),
		logs: &syncBuffer{}, calls: make(chan *fakeCall, 8), botModes: make(chan bridge.VideoMode, 8),
		res: &fakeResolver{login: loginA, rooms: map[id.RoomID]Room{
			roomA: {ID: roomA, Ghost: ghostA, Owner: owner, Peer: peerA},
			roomB: {ID: roomB, Ghost: ghostB, Owner: owner, Peer: peerB}}}}
	e.hs.portal(roomA, ghostA, true)
	e.hs.portal(roomB, ghostB, true)
	e.h = New(net, cfg, Deps{NewClient: e.client, Bot: bot, Resolver: e.res, KV: e.kv, CommandPrefix: "!wa"},
		zerolog.New(e.logs).With().Str("component", "calls").Logger())
	e.hs.deliver = e.h.OnEvent
	real := e.h.join
	e.h.join = func(ctx context.Context, cli *mautrix.Client, room id.RoomID, o joinOptions, log zerolog.Logger) (
		bridge.MatrixCall, error) {
		switch group := e.res.isGroup(room); {
		case cli.UserID == bot && !group:
			e.botModes <- o.mode
			return real(ctx, cli, room, o, log)
		case cli.UserID == bot && e.realGroup != nil:
			call, err := real(ctx, cli, room, o, log)
			if err == nil {
				e.realGroup <- call
			}
			return call, err
		}
		return e.ghostJoin(ctx, cli, room, o)
	}
	t.Cleanup(func() {
		if e.l != nil {
			e.h.Detach(e.l.key)
		}
		if t.Failed() {
			t.Logf("hub log:\n%s", e.logs.String())
		}
	})
	return e
}

// noNumbers fails t if a call-layer line (component=calls) holds the login's or a
// ghost's phone number, or names the login otherwise than by its hash (m5-plan §10).
func (e *env) noNumbers(t *testing.T) {
	t.Helper()
	numbers := []string{string(loginA), strings.TrimPrefix(ghostA.Localpart(), "whatsapp_"),
		strings.TrimPrefix(ghostB.Localpart(), "whatsapp_")}
	lines := 0
	for _, l := range strings.Split(strings.TrimSpace(e.logs.String()), "\n") {
		var f struct {
			Component string  `json:"component"`
			Login     *string `json:"login"`
		}
		if err := json.Unmarshal([]byte(l), &f); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		if f.Component != "calls" {
			continue
		}
		lines++
		for _, n := range numbers {
			if strings.Contains(l, n) {
				t.Errorf("a log line holds the number %s: %s", n, l)
			}
		}
		if f.Login != nil && *f.Login != logid.Hash(string(loginA)) {
			t.Errorf("login %q, want %q", *f.Login, logid.Hash(string(loginA)))
		}
	}
	if lines == 0 {
		t.Error("no call-layer log lines")
	}
}

func (e *env) client(user id.UserID) *mautrix.Client {
	cli, err := mautrix.NewClient(fakeHSURL, user, "as-token")
	if err != nil {
		e.t.Fatal(err)
	}
	cli.Client = &http.Client{Transport: e.hs}
	cli.SetAppServiceUserID = true
	cli.DefaultHTTPRetries = 0
	cli.Log = zerolog.New(e.logs).With().Str("mod", "mautrix").Logger() // logs request bodies at debug
	return cli
}

func (e *env) ghostJoin(ctx context.Context, cli *mautrix.Client, room id.RoomID, o joinOptions) (
	bridge.MatrixCall, error) {
	if e.beforeJoin != nil {
		e.beforeJoin()
	}
	key := rtc.StateKey(cli.UserID, cli.DeviceID, "10")
	if _, err := cli.SendStateEvent(ctx, room, rtc.CallMemberEventType, key,
		rtc.MemberContent(cli.UserID, cli.DeviceID, "https://lk.hs", room, rtc.IntentAudio)); err != nil {
		return nil, err
	}
	c := &fakeCall{joinOptions: o, cli: cli, room: room, key: key, out: media.NewMixer(), hangup: e.hangup, env: e,
		done: make(chan struct{})}
	e.calls <- c
	return c, nil
}

// attach attaches loginA and waits for its sweep.
func (e *env) attach() *login {
	e.t.Helper()
	e.l = e.h.Attach("gen1", loginA, owner, e.sess)
	e.waitSwept(e.l)
	return e.l
}

func (e *env) waitSwept(l *login) {
	e.t.Helper()
	waitFor(e.t, "the sweep", func() bool {
		e.h.mu.Lock()
		defer e.h.mu.Unlock()
		return !l.sweeping
	})
}

// idle reports whether room has neither a call nor a pending decline.
func (e *env) idle(room id.RoomID) bool {
	e.h.mu.Lock()
	defer e.h.mu.Unlock()
	return e.h.rooms[room] == nil
}

func (e *env) inCall(room id.RoomID) bool {
	e.h.mu.Lock()
	defer e.h.mu.Unlock()
	rs := e.h.rooms[room]
	return rs != nil && rs.call != nil
}

// waitCallOver waits until room's call is over (the gate is free again).
func (e *env) waitCallOver(room id.RoomID) {
	e.t.Helper()
	waitFor(e.t, "the call to end", func() bool { return !e.inCall(room) })
}

func (e *env) ghostJoined(t *testing.T) *fakeCall {
	t.Helper()
	select {
	case c := <-e.calls:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("the ghost never joined")
		return nil
	}
}

func (e *env) dialled(t *testing.T) *fakeLeg {
	t.Helper()
	select {
	case l := <-e.sess.legs:
		return l
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was dialled")
		return nil
	}
}

// ghostState is the ghost's current call.member content in room.
func (e *env) ghostState(room id.RoomID, ghost id.UserID) map[string]any {
	return e.hs.content(room, rtc.CallMemberType, rtc.StateKey(ghost, GhostDevice, "10"))
}

// incoming offers an incoming call from peer (or in it, a group) on l and returns its leg.
func (e *env) incoming(l *login, callID string, peer string, video bool) *fakeLeg {
	leg := newFakeLeg()
	e.h.Offer(context.Background(), l, Offer{CallID: callID, Peer: peer, Video: video, At: time.Now(),
		NewLeg: func(zerolog.Logger) bridge.InboundLeg { return leg }})
	return leg
}

var evtN atomic.Int32

// member is a call.member from sender in room on its device, active or a leave, sent ago.
func member(room id.RoomID, sender id.UserID, device id.DeviceID, active bool, ago time.Duration) *event.Event {
	key := rtc.StateKey(sender, device, "10")
	content := map[string]any{}
	if active {
		content = rtc.MemberContent(sender, device, "https://lk.hs", room, rtc.IntentAudio)
	}
	return &event.Event{Type: rtc.CallMemberEventType, StateKey: &key, Sender: sender, RoomID: room,
		ID: id.EventID(fmt.Sprintf("$m%d", evtN.Add(1))), Timestamp: time.Now().Add(-ago).UnixMilli(),
		Content: event.Content{Raw: content}}
}

// notification is a ring notification from sender relating to the call.member member,
// in Element Call's shape.
func notification(room id.RoomID, sender id.UserID, member id.EventID) *event.Event {
	return &event.Event{Type: rtc.NotificationEventType, Sender: sender, RoomID: room,
		ID: id.EventID(fmt.Sprintf("$n%d", evtN.Add(1))), Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Raw: map[string]any{"notification_type": "ring",
			"m.mentions":   map[string]any{"user_ids": []any{}, "room": true},
			"m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": string(member)}}}}
}

// owner joins (the trigger) as the owner's device DEV, with the "audio" intent.
func (e *env) ownerJoins(room id.RoomID) *event.Event { return e.ownerCalls(room, rtc.IntentAudio) }

// ownerCalls is ownerJoins with intent as the membership's m.call.intent ("" = none).
func (e *env) ownerCalls(room id.RoomID, intent rtc.Intent) *event.Event {
	evt := member(room, owner, "DEV", true, 0)
	if intent == "" {
		delete(evt.Content.Raw, "m.call.intent")
	} else {
		evt.Content.Raw["m.call.intent"] = string(intent)
	}
	e.hs.mu.Lock()
	e.hs.setState(room, rtc.CallMemberType, *evt.StateKey, owner, evt.Content.Raw)
	e.hs.mu.Unlock()
	e.h.OnEvent(context.Background(), evt)
	return evt
}

// ownerPresses is Element's call button as the owner: ownerCalls and its ring notification.
func (e *env) ownerPresses(room id.RoomID, intent rtc.Intent) {
	evt := e.ownerCalls(room, intent)
	e.h.OnEvent(context.Background(), notification(room, owner, evt.ID))
}

// ownerLeaves sends the owner's leave for DEV.
func (e *env) ownerLeaves(room id.RoomID) {
	evt := member(room, owner, "DEV", false, 0)
	e.hs.mu.Lock()
	e.hs.setState(room, rtc.CallMemberType, *evt.StateKey, owner, map[string]any{})
	e.hs.mu.Unlock()
	e.h.OnEvent(context.Background(), evt)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}
