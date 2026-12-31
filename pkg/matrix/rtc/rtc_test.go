package rtc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"
)

const (
	bot    = id.UserID("@wa-rtc:hs")
	device = id.DeviceID("WARTCBRIDGE")
	room   = id.RoomID("!room:hs")
	svc    = "https://matrix-rtc.hs/livekit/jwt"
	key    = "_@wa-rtc:hs_WARTCBRIDGE_m.call"
	member = "/_matrix/client/v3/rooms/!room:hs/state/org.matrix.msc3401.call.member/" + key
	delays = "/_matrix/client/unstable/org.matrix.msc4140/delayed_events/"
	list   = "GET /_matrix/client/unstable/org.matrix.msc4140/delayed_events"
	// sched is the delayed_event endpoint for call.member, any txn ID (keys collapses it).
	sched    = "PUT /_matrix/client/unstable/org.matrix.msc4140/rooms/!room:hs/delayed_event/org.matrix.msc3401.call.member/*"
	joinReq  = "POST /_matrix/client/v3/rooms/!room:hs/join"
	stateReq = "GET /_matrix/client/v3/rooms/!room:hs/state"
)

// goldenSchedule is the delayed_event body (Synapse 1.164 DelayedEventBodyModel).
const goldenSchedule = `{"delay_ms":18000,"content":{},"state_key":"_@wa-rtc:hs_WARTCBRIDGE_m.call"}`

// Copied from design §4.1 (the PUT body), with the placeholders filled in.
const goldenMember = `{ "application":"m.call", "call_id":"", "scope":"m.room", "device_id":"WARTCBRIDGE",
  "membershipID":"@wa-rtc:hs:WARTCBRIDGE", "expires":14400000, "m.call.intent":"audio",
  "focus_active":{"type":"livekit","focus_selection":"multi_sfu"},
  "foci_preferred":[{"type":"livekit","livekit_service_url":"https://matrix-rtc.hs/livekit/jwt","livekit_alias":"!room:hs"}] }`

func TestStateKey(t *testing.T) {
	for _, tc := range []struct{ version, want string }{
		{"10", "_@wa-rtc:hs_WARTCBRIDGE_m.call"}, // design §4.1
		{"12", "_@wa-rtc:hs_WARTCBRIDGE_m.call"},
		{"", "_@wa-rtc:hs_WARTCBRIDGE_m.call"},
		{"org.matrix.msc3757.10", "@wa-rtc:hs_WARTCBRIDGE_m.call"},
		{"org.matrix.msc3779", "@wa-rtc:hs_WARTCBRIDGE_m.call"},
		{"org.matrix.msc37571", "_@wa-rtc:hs_WARTCBRIDGE_m.call"}, // js-sdk's \b
		{"x.org.matrix.msc3757", "_@wa-rtc:hs_WARTCBRIDGE_m.call"},
	} {
		if got := StateKey(bot, device, tc.version); got != tc.want {
			t.Errorf("StateKey(%q) = %q, want %q", tc.version, got, tc.want)
		}
	}
}

// goldenVideoMember is goldenMember for a video call: only the intent differs.
var goldenVideoMember = strings.Replace(goldenMember, `"m.call.intent":"audio"`, `"m.call.intent":"video"`, 1)

func TestMemberContent(t *testing.T) {
	for intent, want := range map[Intent]string{IntentAudio: goldenMember, IntentVideo: goldenVideoMember} {
		got, err := json.Marshal(MemberContent(bot, device, svc, room, intent))
		if err != nil {
			t.Fatal(err)
		}
		assertJSON(t, string(got), want)
	}
}

// assertJSON compares two JSON documents whatever their keys' order (mautrix sends a map's at
// random), and their numbers as written: Matrix events take integers only, no 1.44e7.
func assertJSON(t *testing.T, got, want string) {
	t.Helper()
	parse := func(which, s string) (v any) {
		d := json.NewDecoder(strings.NewReader(s))
		d.UseNumber()
		if err := d.Decode(&v); err != nil {
			t.Fatalf("%s: invalid JSON %q: %v", which, s, err)
		}
		return v
	}
	g, w := parse("got", got), parse("want", want)
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("JSON mismatch\n got: %s\nwant: %s", got, want)
	}
}

// fakeHS is a homeserver that answers fixed routes ("METHOD /decoded/path", or with a
// last segment "*" for any, e.g. a transaction ID) and records every request; unknown
// routes get 404 M_UNRECOGNIZED like Synapse.
type fakeHS struct {
	t   *testing.T
	srv *httptest.Server

	mu     sync.Mutex
	routes map[string]func(r fakeReq) (int, any)
	reqs   []fakeReq

	// The call.member state of callHS.
	delays  int               // delayed events scheduled
	joins   int               // join contents sent
	content string            // the membership's content; "" = no event
	pending map[string]string // delay_id → state key of our pending delayed leaves
	txns    map[string]string // delayed_event txn ID → the delay_id it got
}

type fakeReq struct {
	Method, Path, Auth, Body string
	Query                    url.Values
}

func (r fakeReq) key() string { return r.Method + " " + r.Path }

func newFakeHS(t *testing.T) *fakeHS {
	f := &fakeHS{t: t, routes: map[string]func(fakeReq) (int, any){}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := fakeReq{Method: r.Method, Path: r.URL.Path, Auth: r.Header.Get("Authorization"), Body: string(body), Query: r.URL.Query()}
		f.mu.Lock()
		f.reqs = append(f.reqs, req)
		h := f.routes[req.key()]
		if h == nil {
			h = f.routes[req.Method+" "+path.Dir(req.Path)+"/*"]
		}
		f.mu.Unlock()
		status, resp := http.StatusNotFound, any(errBody("M_UNRECOGNIZED"))
		if h != nil {
			status, resp = h(req)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func errBody(code string) map[string]string {
	return map[string]string{"errcode": code, "error": "fake"}
}

func (f *fakeHS) on(key string, h func(fakeReq) (int, any)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[key] = h
}

func (f *fakeHS) reply(key string, status int, body any) {
	f.on(key, func(fakeReq) (int, any) { return status, body })
}

// since returns the requests after the first n.
func (f *fakeHS) since(n int) []fakeReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeReq(nil), f.reqs[n:]...)
}

func (f *fakeHS) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func (f *fakeHS) client() *mautrix.Client {
	cli, err := mautrix.NewClient(f.srv.URL, bot, "matrix-secret")
	if err != nil {
		f.t.Fatal(err)
	}
	cli.DeviceID = device
	return cli
}

func (f *fakeHS) versions(features ...string) {
	uf := map[string]bool{}
	for _, ft := range features {
		uf[ft] = true
	}
	f.reply("GET /_matrix/client/versions", 200, map[string]any{"versions": []string{"v1.11"}, "unstable_features": uf})
}

// keys lists the requests' keys, with any delayed_event txn ID as sched's "*".
func keys(reqs []fakeReq) []string {
	var out []string
	for _, r := range reqs {
		k := r.key()
		if strings.HasPrefix(k, strings.TrimSuffix(sched, "*")) {
			k = sched
		}
		out = append(out, k)
	}
	return out
}

// txn is the txn ID of a delayed_event request.
func txn(r fakeReq) string { return path.Base(r.Path) }

func TestServiceURL(t *testing.T) {
	const path = "GET /_matrix/client/unstable/org.matrix.msc4143/rtc/transports"
	for _, tc := range []struct {
		name       string
		features   []string
		transports any
		want       string // "" = error
	}{
		{"first usable livekit, verbatim", []string{"org.matrix.msc4143"}, map[string]any{"rtc_transports": []any{
			map[string]any{"type": "other", "livekit_service_url": "https://wrong"},
			map[string]any{"type": "livekit"},
			map[string]any{"type": "livekit", "livekit_service_url": "https://rtc.hs/jwt/"},
			map[string]any{"type": "livekit", "livekit_service_url": "https://second"},
		}}, "https://rtc.hs/jwt/"},
		{"empty list (Synapse sends {})", []string{"org.matrix.msc4143"}, map[string]any{}, ""},
		{"msc4143 not advertised", nil, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeHS(t)
			f.versions(tc.features...)
			if tc.transports != nil {
				f.reply(path, 200, tc.transports)
			}
			got, err := ServiceURL(context.Background(), f.client())
			if tc.want == "" {
				if err == nil {
					t.Fatalf("got %q, want error", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

// ServiceURL reuses the /versions Prepare fetched.
func TestServiceURLReusesVersions(t *testing.T) {
	f := newFakeHS(t)
	f.versions("org.matrix.msc4143")
	f.reply("GET /_matrix/client/unstable/org.matrix.msc4143/rtc/transports", 200, map[string]any{"rtc_transports": []any{
		map[string]any{"type": "livekit", "livekit_service_url": svc}}})
	cli := f.client()
	if _, err := cli.Versions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, err := ServiceURL(context.Background(), cli); err != nil || got != svc {
		t.Fatalf("got %q, %v", got, err)
	}
	if k := keys(f.since(1)); len(k) != 1 {
		t.Fatalf("requests %v", k)
	}
}

func stateEvent(typ, key string, sender id.UserID, content map[string]any) map[string]any {
	return map[string]any{"type": typ, "state_key": key, "sender": sender, "event_id": "$" + typ + key,
		"room_id": room, "origin_server_ts": 1, "content": content}
}

// roomState builds a /state answer with us joined; pl nil omits the power levels event.
func roomState(version string, creator id.UserID, encrypted bool, pl map[string]any, joined ...id.UserID) []any {
	st := []any{stateEvent("m.room.create", "", creator, map[string]any{"room_version": version})}
	if pl != nil {
		st = append(st, stateEvent("m.room.power_levels", "", creator, pl))
	}
	if encrypted {
		st = append(st, stateEvent("m.room.encryption", "", creator, map[string]any{"algorithm": "m.megolm.v1.aes-sha2"}))
	}
	for _, u := range append([]id.UserID{bot}, joined...) {
		st = append(st, stateEvent("m.room.member", string(u), u, map[string]any{"membership": "join"}))
	}
	st = append(st, stateEvent("m.room.member", "@gone:hs", "@gone:hs", map[string]any{"membership": "leave"}))
	return st
}

// withEvent returns st with the state event typ/key replaced by, or extended with, one
// with that content; nil content removes it.
func withEvent(st []any, typ, key string, content map[string]any) []any {
	var out []any
	if content != nil {
		out = append(out, stateEvent(typ, key, "@admin:hs", content))
	}
	for _, e := range st {
		if m := e.(map[string]any); m["type"] != typ || m["state_key"] != key {
			out = append(out, e)
		}
	}
	return out
}

func callPL(level int, users map[string]int) map[string]any {
	return map[string]any{"users": users, "users_default": 0, "state_default": 50,
		"events": map[string]int{CallMemberType: level}}
}

func TestPrepare(t *testing.T) {
	service := func(users ...id.UserID) map[string]any { return map[string]any{"service_members": users} }
	for _, tc := range []struct {
		name     string
		features []string
		state    []any
		err      string // substring; "" = success
		version  string
		blocked  []id.UserID
		members  []id.UserID
		service  []id.UserID
		problem  Problem // of the error
	}{
		{"default level", []string{"org.matrix.msc4140"},
			roomState("10", "@admin:hs", false, callPL(0, map[string]int{"@admin:hs": 100}), "@alice:hs"),
			"", "10", nil, []id.UserID{"@alice:hs"}, nil, 0},
		{"v12 creator outranks any level", []string{"org.matrix.msc4140"},
			roomState("12", bot, false, callPL(100, nil), "@bob:hs", "@alice:hs"),
			"", "12", []id.UserID{"@alice:hs", "@bob:hs"}, []id.UserID{"@alice:hs", "@bob:hs"}, nil, 0},
		{"members sorted, blocked a subset", []string{"org.matrix.msc4140"},
			roomState("10", "@admin:hs", false, callPL(10, map[string]int{"@admin:hs": 100, "@wa-rtc:hs": 10, "@carol:hs": 10}),
				"@carol:hs", "@admin:hs", "@bob:hs"),
			"", "10", []id.UserID{"@bob:hs"}, []id.UserID{"@admin:hs", "@bob:hs", "@carol:hs"}, nil, 0},
		// A portal: the bridge bot is a service member (and blocked, here); we, the
		// ghost, are not. Service lists absent ones too, and never us.
		{"service members are neither rung nor blocked", []string{"org.matrix.msc4140"},
			withEvent(roomState("10", "@admin:hs", false, callPL(10, map[string]int{"@wa-rtc:hs": 10}), "@waBot:hs", "@bob:hs"),
				"io.element.functional_members", "", service("@waBot:hs", "@absent:hs", bot, "@waBot:hs")),
			"", "10", []id.UserID{"@bob:hs"}, []id.UserID{"@bob:hs"}, []id.UserID{"@absent:hs", "@waBot:hs"}, 0},
		{"no room version means 1", []string{"org.matrix.msc4140"},
			roomState("", "@admin:hs", false, callPL(0, nil)), "", "1", nil, nil, nil, 0},
		{"msc4140 missing", nil, nil, "max_event_delay_duration", "", nil, nil, nil, ProblemNoDelayedEvents},
		{"encrypted", []string{"org.matrix.msc4140"},
			roomState("10", "@admin:hs", true, callPL(0, nil)), "encrypted", "", nil, nil, nil, ProblemEncrypted},
		{"level too low", []string{"org.matrix.msc4140"},
			roomState("10", "@admin:hs", false, callPL(50, map[string]int{"@admin:hs": 100})), "Join Element Call calls", "",
			nil, nil, nil, ProblemPowerLevel},
		{"call.member missing falls to state_default 50", []string{"org.matrix.msc4140"},
			roomState("10", "@admin:hs", false, map[string]any{"users": map[string]int{"@admin:hs": 100},
				"events_default": 0, "state_default": 50, "events": map[string]int{}}),
			"needs 50", "", nil, nil, nil, ProblemPowerLevel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeHS(t)
			f.versions(tc.features...)
			f.reply(joinReq, 200, map[string]any{"room_id": room})
			f.reply(stateReq, 200, tc.state)
			var logs bytes.Buffer
			info, err := Prepare(context.Background(), f.client(), room, zerolog.New(&logs))
			if tc.err != "" {
				var pe *PrepareError
				if err == nil || !strings.Contains(err.Error(), tc.err) || info != nil ||
					!errors.As(err, &pe) || pe.Problem != tc.problem {
					t.Fatalf("err = %v, info %+v, want problem %d mentioning %q", err, info, tc.problem, tc.err)
				}
				if tc.state == nil && f.count() != 1 {
					t.Fatalf("read the room although delayed events are missing: %v", keys(f.since(0)))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if info.Version != tc.version || !reflect.DeepEqual(info.Blocked, tc.blocked) ||
				!reflect.DeepEqual(info.Members, tc.members) || !reflect.DeepEqual(info.Service, tc.service) {
				t.Fatalf("info = %+v", info)
			}
			for _, u := range tc.blocked {
				if !strings.Contains(logs.String(), string(u)) {
					t.Errorf("no warning for %s in %s", u, logs.String())
				}
			}
			// Already joined: a join would write a new member event.
			if k := keys(f.since(1)); !reflect.DeepEqual(k, []string{stateReq}) {
				t.Fatalf("requests %v", k)
			}
		})
	}
}

// Prepare joins only when the state read is refused or shows us not joined, then reads
// the state again.
func TestPrepareJoins(t *testing.T) {
	joined := roomState("10", "@admin:hs", false, callPL(0, nil), "@alice:hs")
	for _, tc := range []struct {
		name   string
		status int // of the first state read
		first  any
		join   int // status of the join; 0 = not expected
		err    string
	}{
		{"invited: state refused", 403, errBody("M_FORBIDDEN"), 200, ""},
		{"left: old state served", 200, withEvent(joined, "m.room.member", string(bot), map[string]any{"membership": "leave"}), 200, ""},
		{"invited, world-readable", 200, withEvent(joined, "m.room.member", string(bot), map[string]any{"membership": "invite"}), 200, ""},
		{"never a member", 200, withEvent(joined, "m.room.member", string(bot), nil), 200, ""},
		{"join refused", 403, errBody("M_FORBIDDEN"), 403, "invite our call identity first"},
		{"state read fails otherwise", 500, errBody("M_UNKNOWN"), 0, "room state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeHS(t)
			f.versions("org.matrix.msc4140")
			reads := 0
			f.on(stateReq, func(fakeReq) (int, any) {
				if reads++; reads == 1 {
					return tc.status, tc.first
				}
				return 200, joined
			})
			if tc.join == 200 {
				f.reply(joinReq, 200, map[string]any{"room_id": room})
			} else if tc.join != 0 {
				f.reply(joinReq, tc.join, errBody("M_FORBIDDEN"))
			}
			info, err := Prepare(context.Background(), f.client(), room, zerolog.Nop())
			want := []string{stateReq, joinReq, stateReq}
			switch {
			case tc.err != "":
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v, want it to mention %q", err, tc.err)
				}
				want = want[:1]
				if tc.join != 0 {
					want = want[:2]
					var pe *PrepareError
					if !errors.As(err, &pe) || pe.Problem != ProblemNotJoined || !errors.Is(err, mautrix.MForbidden) {
						t.Fatalf("err = %#v, want ProblemNotJoined wrapping the join's M_FORBIDDEN", err)
					}
				}
			case err != nil:
				t.Fatal(err)
			case !reflect.DeepEqual(info.Members, []id.UserID{"@alice:hs"}):
				t.Fatalf("info = %+v", info)
			}
			if k := keys(f.since(1)); !reflect.DeepEqual(k, want) {
				t.Fatalf("requests %v, want %v", k, want)
			}
		})
	}
}

// A caller with its own fix for a problem replaces the hint; the standalone text stays.
func TestPrepareErrorHint(t *testing.T) {
	f := newFakeHS(t)
	f.versions("org.matrix.msc4140")
	f.reply(stateReq, 200, roomState("10", "@admin:hs", false, callPL(50, map[string]int{"@admin:hs": 100})))
	_, err := Prepare(context.Background(), f.client(), room, zerolog.Nop())
	const want = `our call identity (power level 0) cannot send org.matrix.msc3401.call.member (needs 50); ` +
		`in Element, Room settings → Roles & Permissions → "Join Element Call calls" = Default`
	var pe *PrepareError
	if !errors.As(err, &pe) || pe.Problem != ProblemPowerLevel || err.Error() != want {
		t.Fatalf("err = %v", err)
	}
	pe.Hint = "run `!wa sync portal` in this room"
	if got := pe.Error(); got != "our call identity (power level 0) cannot send org.matrix.msc3401.call.member (needs 50); "+
		"run `!wa sync portal` in this room" {
		t.Fatalf("with the caller's hint: %s", got)
	}
}

// callHS is a fake homeserver for Membership that keeps the call.member state and our
// pending delayed leaves like Synapse: a state write cancels none of them.
func callHS(t *testing.T) *fakeHS {
	f := newFakeHS(t)
	f.pending = map[string]string{}
	f.txns = map[string]string{}
	f.on(sched, f.delayedPUT)
	f.on("PUT "+member, f.memberPUT)
	f.on("GET "+member, func(fakeReq) (int, any) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.content == "" {
			return 404, errBody("M_NOT_FOUND")
		}
		return 200, json.RawMessage(f.content)
	})
	f.on(list, func(fakeReq) (int, any) {
		f.mu.Lock()
		defer f.mu.Unlock()
		var evs []any
		for d, k := range f.pending {
			evs = append(evs, map[string]any{"delay_id": d, "room_id": room, "type": CallMemberType, "state_key": k,
				"delay": 18000, "running_since": 1, "content": map[string]any{}})
		}
		return 200, map[string]any{"delayed_events": evs}
	})
	for _, d := range []string{"d1", "d2", "d3", "old"} {
		f.on("POST "+delays+d+"/restart", func(fakeReq) (int, any) { return f.manage(d, false) })
		f.on("POST "+delays+d+"/send", func(fakeReq) (int, any) { return f.manage(d, true) })
		f.on("POST "+delays+d+"/cancel", func(fakeReq) (int, any) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if _, ok := f.pending[d]; !ok {
				return 404, errBody("M_NOT_FOUND")
			}
			delete(f.pending, d)
			return 200, map[string]any{}
		})
	}
	return f
}

// manage restarts or sends a pending delayed leave; 404 once it is gone.
func (f *fakeHS) manage(d string, send bool) (int, any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k, ok := f.pending[d]
	if !ok {
		return 404, errBody("M_NOT_FOUND")
	}
	if send {
		delete(f.pending, d)
		if k == key {
			f.content = "{}"
		}
	}
	return 200, map[string]any{}
}

// fire is the server sending a pending delayed leave on its own (its delay ran out).
func (f *fakeHS) fire(d string) {
	if status, _ := f.manage(d, true); status != 200 {
		f.t.Fatalf("delayed leave %s is not pending", d)
	}
}

func (f *fakeHS) member() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.content
}

// memberPUT sends the call.member content as $member1, $member2, …, or schedules a
// delayed leave and hands out d1, d2, …
func (f *fakeHS) memberPUT(r fakeReq) (int, any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !r.Query.Has("org.matrix.msc4140.delay") {
		f.content = r.Body
		f.joins++
		return 200, map[string]string{"event_id": "$member" + strconv.Itoa(f.joins)}
	}
	f.delays++
	d := "d" + strconv.Itoa(f.delays)
	f.pending[d] = key
	return 200, map[string]string{"delay_id": d}
}

// delayedPUT is the delayed_event endpoint, a transaction servlet like Synapse's: a txn
// ID seen before gets its first answer again and schedules nothing.
func (f *fakeHS) delayedPUT(r fakeReq) (int, any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if d, ok := f.txns[txn(r)]; ok {
		return 200, map[string]string{"delay_id": d}
	}
	var body struct {
		DelayMS  int64          `json:"delay_ms"`
		Content  map[string]any `json:"content"`
		StateKey *string        `json:"state_key"`
	}
	if err := json.Unmarshal([]byte(r.Body), &body); err != nil || body.DelayMS <= 0 || body.Content == nil || body.StateKey == nil {
		return 400, errBody("M_BAD_JSON")
	}
	f.delays++
	d := "d" + strconv.Itoa(f.delays)
	f.pending[d] = *body.StateKey
	f.txns[txn(r)] = d
	return 200, map[string]string{"delay_id": d}
}

// Each schedule sends a new txn ID: the endpoint is a transaction servlet, which
// answers a reused one with the old delay_id.
func TestScheduleFreshTxn(t *testing.T) {
	f := callHS(t)
	m := &Membership{cli: f.client(), room: room, stateKey: key, log: zerolog.Nop()}
	var got []id.DelayID
	for range 2 {
		d, err := m.schedule(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, d)
	}
	reqs := f.since(0)
	if k := keys(reqs); !reflect.DeepEqual(k, []string{sched, sched}) || txn(reqs[0]) == txn(reqs[1]) {
		t.Fatalf("requests %v, txns %q %q", k, txn(reqs[0]), txn(reqs[1]))
	}
	if !reflect.DeepEqual(got, []id.DelayID{"d1", "d2"}) {
		t.Fatalf("delay IDs %v", got)
	}
}

// Only a missing endpoint falls back to the query form; a refusal, a rate limit or an
// unknown room would hit that just the same.
func TestScheduleFallback(t *testing.T) {
	for _, tc := range []struct {
		status   int
		errcode  string
		fallback bool
	}{
		{404, "M_UNRECOGNIZED", true}, // Synapse < 1.164: no such path
		{405, "M_UNRECOGNIZED", true},
		{400, "M_UNRECOGNIZED", true},
		{404, "", true},             // a proxy
		{404, "M_NOT_FOUND", false}, // 1.164: unknown room
		{403, "M_FORBIDDEN", false}, // max_event_delay_duration unset
		{403, "M_UNRECOGNIZED", false},
		{429, "M_LIMIT_EXCEEDED", false},
		{500, "M_UNKNOWN", false},
	} {
		t.Run(strconv.Itoa(tc.status)+" "+tc.errcode, func(t *testing.T) {
			f := callHS(t)
			f.reply(sched, tc.status, errBody(tc.errcode))
			var logs bytes.Buffer
			m := &Membership{cli: f.client(), room: room, stateKey: key, log: zerolog.New(&logs)}
			d, err := m.schedule(context.Background())
			reqs := f.since(0)
			if !tc.fallback {
				if err == nil || !strings.Contains(err.Error(), tc.errcode) || len(reqs) != 1 {
					t.Fatalf("got %q, %v after %v; want the error, no fallback", d, err, keys(reqs))
				}
				return
			}
			if err != nil || d != "d1" {
				t.Fatalf("got %q, %v", d, err)
			}
			if k := keys(reqs); !reflect.DeepEqual(k, []string{sched, "PUT " + member}) {
				t.Fatalf("requests %v", k)
			}
			if q := reqs[1].Query.Get("org.matrix.msc4140.delay"); q != "18000" || reqs[1].Body != "{}" {
				t.Fatalf("query form: delay=%q body=%q", q, reqs[1].Body)
			}
			if !strings.Contains(logs.String(), "query form") {
				t.Fatalf("fallback not logged: %s", logs.String())
			}
		})
	}
}

// A 200 without a delay_id means the server did not schedule anything.
func TestScheduleNeedsDelayID(t *testing.T) {
	f := callHS(t)
	f.reply(sched, 200, map[string]any{})
	m := &Membership{cli: f.client(), room: room, stateKey: key, log: zerolog.Nop()}
	if d, err := m.schedule(context.Background()); err == nil || f.count() != 1 {
		t.Fatalf("got %q, %v after %v", d, err, keys(f.since(0)))
	}
}

type tickers struct{ c chan time.Time }

func (tk tickers) new() (<-chan time.Time, func()) { return tk.c, func() {} }

// tick drives one keep-alive round and waits until it has counted its outcome (every
// round in these tests ends by bumping a counter; the fake answering is not enough,
// the client counts after that).
func tick(t *testing.T, m *Membership, tk tickers) {
	t.Helper()
	before := rounds(m)
	tk.c <- time.Now()
	for deadline := time.Now().Add(2 * time.Second); rounds(m) == before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("keep-alive round did not finish")
		}
	}
}

func rounds(m *Membership) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.acc.Restarts + m.acc.RestartErrors + m.acc.Rejoins
}

// settle ends the call; Leave waits for the keep-alive goroutine, so the counters are final.
func settle(t *testing.T, m *Membership) {
	t.Helper()
	if err := m.Leave(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func startCall(t *testing.T, f *fakeHS) (*Membership, tickers) {
	t.Helper()
	return startCallIntent(t, f, IntentAudio)
}

func startCallIntent(t *testing.T, f *fakeHS, intent Intent) (*Membership, tickers) {
	t.Helper()
	tk := tickers{make(chan time.Time)}
	m, err := join(context.Background(), f.client(), room, &RoomInfo{Version: "10"}, svc, intent, time.Time{}, zerolog.Nop(), tk.new)
	if err != nil {
		t.Fatal(err)
	}
	return m, tk
}

func TestJoin(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	reqs := f.since(0)
	if k := keys(reqs); !reflect.DeepEqual(k, []string{list, sched, "GET " + member, "PUT " + member,
		"POST " + delays + "d1/restart", "GET " + member}) {
		t.Fatalf("join order %v", k)
	}
	assertJSON(t, reqs[1].Body, goldenSchedule)
	if reqs[1].Auth != "Bearer matrix-secret" || len(reqs[1].Query) != 0 {
		t.Fatalf("schedule: auth %q, query %v", reqs[1].Auth, reqs[1].Query)
	}
	if reqs[3].Query.Has("org.matrix.msc4140.delay") {
		t.Fatal("join content sent as delayed event")
	}
	assertJSON(t, reqs[3].Body, goldenMember)
	if reqs[4].Auth != "Bearer matrix-secret" {
		t.Fatalf("restart without token: %q", reqs[4].Auth)
	}
	if m.StateKey() != key {
		t.Fatalf("state key %q", m.StateKey())
	}
	if m.EventID() != "$member1" {
		t.Fatalf("event ID %q", m.EventID())
	}

	tick(t, m, tk)
	settle(t, m)
	if st := m.Take(); st != (MembershipStats{Restarts: 2}) {
		t.Fatalf("stats %+v", st)
	}
	if st := m.Take(); st != (MembershipStats{}) {
		t.Fatalf("Take did not reset: %+v", st)
	}
}

func TestJoinNeedsDelayID(t *testing.T) {
	f := newFakeHS(t)
	f.reply("PUT "+member, 200, map[string]string{"event_id": "$sent-at-once"})
	tk := tickers{make(chan time.Time)}
	if _, err := join(context.Background(), f.client(), room, &RoomInfo{Version: "10"}, svc, IntentAudio, time.Time{}, zerolog.Nop(), tk.new); err == nil {
		t.Fatal("joined without a delayed leave")
	}
	if k := keys(f.since(0)); !reflect.DeepEqual(k, []string{list, sched, "PUT " + member}) {
		t.Fatalf("requests %v", k)
	}
	if !f.since(2)[0].Query.Has("org.matrix.msc4140.delay") {
		t.Fatal("no fallback to the query form")
	}
}

// A join given up while its content is on the way is taken back at once: the homeserver
// may have taken it. The delayed leave stays, for content that lands even later. A join the
// homeserver refuses sends nothing more.
func TestJoinGivenUp(t *testing.T) {
	f := callHS(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.on("PUT "+member, func(r fakeReq) (int, any) {
		code, body := f.memberPUT(r)
		cancel() // the caller gives up before the homeserver's answer, which waits so that it cannot win
		time.Sleep(20 * time.Millisecond)
		return code, body
	})
	tk := tickers{make(chan time.Time)}
	if _, err := join(ctx, f.client(), room, &RoomInfo{Version: "10"}, svc, IntentAudio, time.Time{}, zerolog.Nop(), tk.new); !errors.Is(err, context.Canceled) {
		t.Fatalf("join given up: %v", err)
	}
	if k := keys(f.since(0)); !reflect.DeepEqual(k, []string{list, sched, "GET " + member, "PUT " + member, "PUT " + member}) {
		t.Fatalf("requests %v", k)
	}
	f.mu.Lock()
	pending := len(f.pending)
	f.mu.Unlock()
	if f.member() != "{}" || pending != 1 {
		t.Fatalf("membership %q, %d delayed leaves pending; want {} and 1", f.member(), pending)
	}

	f = callHS(t)
	f.reply("PUT "+member, 403, errBody("M_FORBIDDEN"))
	if _, err := join(context.Background(), f.client(), room, &RoomInfo{Version: "10"}, svc, IntentAudio, time.Time{}, zerolog.Nop(), tk.new); !errors.Is(err, mautrix.MForbidden) {
		t.Fatalf("refused join: %v", err)
	}
	if k := keys(f.since(0)); !reflect.DeepEqual(k, []string{list, sched, "GET " + member, "PUT " + member}) {
		t.Fatalf("requests of a refused join %v", k)
	}
}

// A request that gets no answer fails with an error that holds its URL, and so the user ID
// of a ghost named by a phone number: the log and the stats have it masked.
func TestErrorsMasked(t *testing.T) {
	const number = "4917300000001"
	f := newFakeHS(t)
	cli := f.client()
	cli.UserID = id.UserID("@whatsapp_" + number + ":hs")
	cli.SetAppServiceUserID = true
	cli.DefaultHTTPRetries = 0
	f.srv.Close()
	var log bytes.Buffer
	life, cancel := context.WithCancel(context.Background())
	m := &Membership{cli: cli, room: room, stateKey: StateKey(cli.UserID, device, "10"), log: zerolog.New(&log),
		delayID: "d1", cancel: cancel, done: make(chan struct{})}
	close(m.done)
	m.cancelStale(life)
	m.keepAlive(life)
	last := m.Take().LastError
	err := m.Leave(context.Background())
	if err == nil || !strings.Contains(err.Error(), number) {
		t.Fatalf("the fixture's errors name no number: %v", err)
	}
	if n := strings.Count(log.String(), "\n"); n != 3 || last == "" {
		t.Fatalf("%d log lines, last error %q; want 3 and one", n, last)
	}
	if strings.Contains(log.String(), number) || strings.Contains(last, number) {
		t.Errorf("the number is in the log or the stats: %s %s", log.String(), last)
	}
}

// A run that was killed left its delayed leave pending on the same state key. Join
// cancels it first: it would otherwise fire into the new membership, and as the
// restarts of our own leave keep succeeding, nothing would notice.
func TestJoinCancelsStaleLeave(t *testing.T) {
	f := callHS(t)
	f.mu.Lock()
	f.content = goldenMember // the killed run's join, still in the room
	f.pending["old"] = key
	f.pending["other"] = "_@wa-rtc:hs_OTHERDEV_m.call"
	f.mu.Unlock()
	m, _ := startCall(t, f)
	if k := keys(f.since(0)); !reflect.DeepEqual(k[:3], []string{list, "POST " + delays + "old/cancel", sched}) {
		t.Fatalf("join order %v", k)
	}
	f.mu.Lock()
	_, other := f.pending["other"]
	_, old := f.pending["old"]
	f.mu.Unlock()
	if !other || old {
		t.Fatal("cancelled the wrong delayed events")
	}
	settle(t, m)
}

// A delayed leave we lost track of fires although ours is still pending: the read-back
// after the restart sees the membership gone and re-sends the join.
func TestReadBackRejoins(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	f.mu.Lock()
	f.pending["old"] = key // e.g. a reschedule whose answer was lost
	f.mu.Unlock()
	f.fire("old")
	tick(t, m, tk)
	if k := keys(f.since(6)); !reflect.DeepEqual(k, []string{"POST " + delays + "d1/restart", "GET " + member, "PUT " + member}) {
		t.Fatalf("recovery %v", k)
	}
	assertJSON(t, f.member(), goldenMember)
	settle(t, m)
	if st := m.Take(); st != (MembershipStats{Restarts: 2, Rejoins: 1}) {
		t.Fatalf("stats %+v", st)
	}
}

// The re-sent join carries the call's intent: a video call stays one (m6-plan D12).
func TestRejoinKeepsIntent(t *testing.T) {
	f := callHS(t)
	m, tk := startCallIntent(t, f, IntentVideo)
	assertJSON(t, f.member(), goldenVideoMember)
	f.mu.Lock()
	f.pending["old"] = key
	f.mu.Unlock()
	f.fire("old")
	tick(t, m, tk)
	assertJSON(t, f.member(), goldenVideoMember)
	settle(t, m)
	if st := m.Take(); st.Rejoins != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestReadBackErrorWaitsForTick(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	f.reply("GET "+member, 500, errBody("M_UNKNOWN"))
	tick(t, m, tk)
	settle(t, m)
	if st := m.Take(); st.Restarts != 2 || st.RestartErrors != 1 || st.Rejoins != 0 || !strings.Contains(st.LastError, "read back") {
		t.Fatalf("stats %+v", st)
	}
}

func TestRestartNotFoundRejoins(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	f.fire("d1")
	tick(t, m, tk)
	reqs := f.since(6)
	if k := keys(reqs); !reflect.DeepEqual(k, []string{"POST " + delays + "d1/restart", sched, "PUT " + member}) {
		t.Fatalf("recovery %v", k)
	}
	// A reused txn would get d1 back, which has fired: the restart would 404 forever.
	if first := f.since(1)[0]; txn(reqs[1]) == txn(first) {
		t.Fatalf("reschedule reused txn %q", txn(first))
	}
	assertJSON(t, reqs[1].Body, goldenSchedule)
	assertJSON(t, reqs[2].Body, goldenMember)
	if m.EventID() != "$member2" {
		t.Fatalf("event ID after rejoin %q, want the new join's", m.EventID())
	}
	tick(t, m, tk)
	if k := f.since(9)[0].key(); k != "POST "+delays+"d2/restart" {
		t.Fatalf("restarted %s, want the new delay", k)
	}
	settle(t, m)
	if st := m.Take(); st.Rejoins != 1 || st.Restarts != 2 || st.RestartErrors != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// A failed recovery is finished on the following ticks, one step per success.
func TestRejoinRetriesNextTick(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	f.fire("d1")
	f.on(sched, func(fakeReq) (int, any) { return 429, errBody("M_LIMIT_EXCEEDED") })
	tick(t, m, tk) // no fallback to the query form on 429
	f.on(sched, f.delayedPUT)
	tick(t, m, tk) // schedule + join, no restart of a delay we do not have
	if k := keys(f.since(8)); !reflect.DeepEqual(k, []string{sched, "PUT " + member}) {
		t.Fatalf("retry %v", k)
	}
	settle(t, m)
	st := m.Take()
	if st.RestartErrors != 1 || st.Rejoins != 1 || !strings.Contains(st.LastError, "M_LIMIT_EXCEEDED") {
		t.Fatalf("stats %+v", st)
	}
}

func TestRestartErrorWaitsForTick(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	f.reply("POST "+delays+"d1/restart", 429, errBody("M_LIMIT_EXCEEDED"))
	tick(t, m, tk)
	time.Sleep(20 * time.Millisecond)
	if n := f.count(); n != 7 {
		t.Fatalf("retried without a tick: %v", keys(f.since(0)))
	}
	f.reply("POST "+delays+"d1/restart", 200, map[string]any{})
	tick(t, m, tk)
	settle(t, m)
	if st := m.Take(); st.Restarts != 2 || st.RestartErrors != 1 || st.Rejoins != 0 || st.LastError == "" {
		t.Fatalf("stats %+v", st)
	}
}

func TestLeave(t *testing.T) {
	f := callHS(t)
	m, tk := startCall(t, f)
	if err := m.Leave(context.Background()); err != nil {
		t.Fatal(err)
	}
	if k := keys(f.since(6)); !reflect.DeepEqual(k, []string{"POST " + delays + "d1/send"}) {
		t.Fatalf("leave %v", k)
	}
	if f.member() != "{}" {
		t.Fatalf("membership after leave %q", f.member())
	}
	if err := m.Leave(context.Background()); err != nil || f.count() != 7 {
		t.Fatalf("second Leave: %v, %v", err, keys(f.since(7)))
	}
	select {
	case tk.c <- time.Now():
		t.Fatal("keep-alive still running after Leave")
	case <-time.After(20 * time.Millisecond):
	}
}

func TestLeaveFallback(t *testing.T) {
	f := callHS(t)
	m, _ := startCall(t, f)
	f.reply("POST "+delays+"d1/send", 404, errBody("M_NOT_FOUND"))
	if err := m.Leave(context.Background()); err != nil {
		t.Fatal(err)
	}
	reqs := f.since(6)
	if k := keys(reqs); !reflect.DeepEqual(k, []string{"POST " + delays + "d1/send", "PUT " + member}) {
		t.Fatalf("leave %v", k)
	}
	if reqs[1].Body != "{}" || reqs[1].Query.Has("org.matrix.msc4140.delay") {
		t.Fatalf("fallback leave %q %v", reqs[1].Body, reqs[1].Query)
	}
}

// A second instance on the same device took over the call: the loser cancels its
// delayed leave and leaves the shared membership alone.
func TestAbandon(t *testing.T) {
	f := callHS(t)
	m, _ := startCall(t, f)
	if err := m.Abandon(context.Background()); err != nil {
		t.Fatal(err)
	}
	if k := keys(f.since(6)); !reflect.DeepEqual(k, []string{"POST " + delays + "d1/cancel"}) {
		t.Fatalf("abandon %v", k)
	}
	assertJSON(t, f.member(), goldenMember)
	f.mu.Lock()
	n := len(f.pending)
	f.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d delayed leaves pending after abandon", n)
	}
	if err := m.Leave(context.Background()); err != nil || f.count() != 7 {
		t.Fatalf("Leave after Abandon: %v, %v", err, keys(f.since(7)))
	}
}

func TestGetSFU(t *testing.T) {
	f := newFakeHS(t)
	f.reply("POST /_matrix/client/v3/user/@wa-rtc:hs/openid/request_token", 200, map[string]any{
		"access_token": "openid-tok", "token_type": "Bearer", "matrix_server_name": "hs", "expires_in": 3600})
	var got fakeReq
	status, answer := 200, any(map[string]string{"url": "wss://lk.hs", "jwt": "lk-jwt"})
	sfu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = fakeReq{Method: r.Method, Path: r.URL.Path, Auth: r.Header.Get("Authorization"), Body: string(body)}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(answer)
	}))
	defer sfu.Close()

	s, err := GetSFU(context.Background(), sfu.Client(), f.client(), sfu.URL+"/livekit/jwt", room)
	if err != nil || s != (SFU{URL: "wss://lk.hs", JWT: "lk-jwt"}) {
		t.Fatalf("got %+v, %v", s, err)
	}
	if got.Method != http.MethodPost || got.Path != "/livekit/jwt/sfu/get" {
		t.Fatalf("request %s %s", got.Method, got.Path)
	}
	if got.Auth != "" {
		t.Fatalf("Authorization header reached the SFU: %q", got.Auth)
	}
	assertJSON(t, got.Body, `{"room":"!room:hs",
		"openid_token":{"access_token":"openid-tok","token_type":"Bearer","matrix_server_name":"hs","expires_in":3600},
		"device_id":"WARTCBRIDGE"}`)

	status, answer = 401, errBody("M_UNAUTHORIZED")
	if _, err := GetSFU(context.Background(), sfu.Client(), f.client(), sfu.URL, room); err == nil ||
		!strings.Contains(err.Error(), "401") || !strings.Contains(err.Error(), "M_UNAUTHORIZED") {
		t.Fatalf("err = %v", err)
	}
}

// The next call on the same device takes an abandoned membership over: nobody sees it leave,
// and the new event starts the expiry again, which an identical join would not (Synapse keeps
// the old event then).
func TestJoinTakesOver(t *testing.T) {
	f := callHS(t)
	m, _ := startCall(t, f)
	if err := m.Abandon(context.Background()); err != nil {
		t.Fatal(err)
	}
	n, now := f.count(), time.Now().UnixMilli()
	next, _ := startCall(t, f)
	if k := keys(f.since(n)); !reflect.DeepEqual(k[:4], []string{list, sched, "GET " + member, "PUT " + member}) {
		t.Fatalf("requests %v", k)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(f.member()), &sent); err != nil {
		t.Fatal(err)
	}
	if ts, _ := sent["created_ts"].(float64); int64(ts) < now {
		t.Errorf("created_ts %v, want at least %d", sent["created_ts"], now)
	}
	if exp, _ := sent["expires"].(float64); int64(exp) != memberExpires.Milliseconds() {
		t.Errorf("expires %v", sent["expires"])
	}
	delete(sent, "created_ts")
	raw, _ := json.Marshal(sent)
	assertJSON(t, string(raw), goldenMember)
	if err := next.Leave(context.Background()); err != nil || f.member() != "{}" {
		t.Errorf("leave: %v, membership %q", err, f.member())
	}
}

// A membership that joins a call which began earlier counts from its start, over an existing
// membership or not, and still expires memberExpires after the join.
func TestJoinSince(t *testing.T) {
	f := callHS(t)
	since := time.Now().Add(-5 * time.Hour) // longer ago than memberExpires
	for range 2 {
		n, before := f.count(), time.Now().UnixMilli()
		m, err := join(context.Background(), f.client(), room, &RoomInfo{Version: "10"}, svc, IntentAudio, since,
			zerolog.Nop(), tickers{make(chan time.Time)}.new)
		if err != nil {
			t.Fatal(err)
		}
		if k := keys(f.since(n)); !reflect.DeepEqual(k[:3], []string{list, sched, "PUT " + member}) {
			t.Errorf("requests %v", k)
		}
		var sent struct {
			CreatedTS int64 `json:"created_ts"`
			Expires   int64 `json:"expires"`
		}
		if err := json.Unmarshal([]byte(f.member()), &sent); err != nil {
			t.Fatal(err)
		}
		joined := sent.CreatedTS + sent.Expires - memberExpires.Milliseconds()
		if sent.CreatedTS != since.UnixMilli() || joined < before-1 || joined > time.Now().UnixMilli() {
			t.Errorf("created_ts %d, expires %d: want %d, and %v from the join", sent.CreatedTS, sent.Expires,
				since.UnixMilli(), memberExpires)
		}
		if err := m.Abandon(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
