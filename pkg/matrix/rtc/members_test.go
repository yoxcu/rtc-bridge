package rtc

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// t0 is the origin_server_ts of the memberships below.
const t0 = int64(1761650000000)

// ecMember is the content Element Call 0.26.1 sends on joining (js-sdk 24929be
// MembershipManager makeMyMembership); extra is spliced in.
func ecMember(extra string) string {
	return `{"application":"m.call","call_id":"","scope":"m.room","device_id":"ALICEDEV",
		"membershipID":"@alice:hs:ALICEDEV",` + extra + `"m.call.intent":"audio",
		"focus_active":{"type":"livekit","focus_selection":"multi_sfu"},
		"foci_preferred":[{"type":"livekit","livekit_service_url":"https://matrix-rtc.hs/livekit/jwt","livekit_alias":"!room:hs"}]}`
}

// memberEvent is a call.member state event as /sync or /state delivers it.
func memberEvent(stateKey string, sender id.UserID, content string) string {
	return fmt.Sprintf(`{"type":%q,"state_key":%q,"sender":%q,"event_id":"$m","room_id":"!room:hs",
		"origin_server_ts":%d,"content":%s}`, CallMemberType, stateKey, sender, t0, content)
}

func TestActiveMember(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	for _, tc := range []struct {
		name    string
		content string
		at      int64 // now, relative to origin_server_ts
		want    bool
	}{
		{"joined", ecMember(`"expires":14400000,`), hour, true},
		{"expired", ecMember(`"expires":14400000,`), 4 * hour, false},
		{"expiry from origin_server_ts", ecMember(`"expires":3600000,`), hour - 1, true},
		// Re-sent with created_ts and expires scaled by the iteration count (js-sdk).
		{"refreshed", ecMember(fmt.Sprintf(`"expires":28800000,"created_ts":%d,`, t0-3*hour)), 4 * hour, true},
		{"created_ts wins over origin_server_ts", ecMember(fmt.Sprintf(`"expires":14400000,"created_ts":%d,`, t0-5*hour)), 0, false},
		{"missing expires = 4 h", ecMember(""), 4*hour - 1, true},
		{"missing expires expired", ecMember(""), 4 * hour, false},
		{"left (empty content)", `{}`, 0, false},
		{"other call_id", strings.Replace(ecMember(`"expires":14400000,`), `"call_id":""`, `"call_id":"other"`, 1), 0, false},
		{"no call_id", strings.Replace(ecMember(`"expires":14400000,`), `"call_id":"",`, ``, 1), 0, false},
		{"other application", strings.Replace(ecMember(`"expires":14400000,`), `"m.call"`, `"m.other"`, 1), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evt := syncEvent(t, memberEvent("_@alice:hs_ALICEDEV_m.call", "@alice:hs", tc.content))
			if got := ActiveMember(evt, time.UnixMilli(t0+tc.at)); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
	notMember := syncEvent(t, `{"type":"m.room.message","sender":"@alice:hs","event_id":"$x","room_id":"!room:hs",
		"origin_server_ts":1,"content":`+ecMember(`"expires":14400000,`)+`}`)
	if ActiveMember(notMember, time.UnixMilli(t0)) {
		t.Fatal("a message counted as membership")
	}
}

func TestCallMembers(t *testing.T) {
	f := newFakeHS(t)
	roomMember := func(user id.UserID, membership string) string {
		return fmt.Sprintf(`{"type":"m.room.member","state_key":%q,"sender":%q,"event_id":"$j","room_id":"!room:hs",
			"origin_server_ts":1,"content":{"membership":%q}}`, user, user, membership)
	}
	var state []json.RawMessage
	for _, s := range []string{
		memberEvent(key, bot, goldenMember),
		memberEvent("_@alice:hs_ALICEDEV_m.call", "@alice:hs", ecMember(`"expires":14400000,`)),
		memberEvent("_@bob:hs_BOBDEV_m.call", "@bob:hs", `{}`),
		memberEvent("_@carol:hs_CAROLDEV_m.call", "@carol:hs", ecMember(`"expires":1000,`)),
		// dave left the room (or was kicked) before his client cleared the membership
		memberEvent("_@dave:hs_DAVEDEV_m.call", "@dave:hs", ecMember(`"expires":14400000,`)),
		roomMember(bot, "join"),
		roomMember("@alice:hs", "join"),
		roomMember("@bob:hs", "join"),
		roomMember("@carol:hs", "join"),
		roomMember("@dave:hs", "leave"),
	} {
		state = append(state, json.RawMessage(s))
	}
	f.reply("GET /_matrix/client/v3/rooms/!room:hs/state", 200, state)
	got, err := CallMembers(context.Background(), f.client(), room, time.UnixMilli(t0+60_000))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]CallMember{
		key:                          {Sender: bot, Timestamp: t0, Active: true, Identity: string(bot) + ":WARTCBRIDGE"},
		"_@alice:hs_ALICEDEV_m.call": {Sender: "@alice:hs", Timestamp: t0, Active: true, Identity: "@alice:hs:ALICEDEV"},
		"_@bob:hs_BOBDEV_m.call":     {Sender: "@bob:hs", Timestamp: t0},
		"_@carol:hs_CAROLDEV_m.call": {Sender: "@carol:hs", Timestamp: t0, Identity: "@carol:hs:ALICEDEV"},
		"_@dave:hs_DAVEDEV_m.call":   {Sender: "@dave:hs", Timestamp: t0, Identity: "@dave:hs:ALICEDEV"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	f.reply("GET /_matrix/client/v3/rooms/!room:hs/state", 403, errBody("M_FORBIDDEN"))
	if _, err := CallMembers(context.Background(), f.client(), room, time.Now()); err == nil {
		t.Fatal("no error")
	}
}

// created_ts tells a renewed membership from a new one.
func TestResentMember(t *testing.T) {
	for _, tc := range []struct {
		content string
		want    bool
	}{
		{ecMember(`"expires":14400000,`), false},
		{ecMember(fmt.Sprintf(`"expires":28800000,"created_ts":%d,`, t0)), true},
		{`{}`, false},
	} {
		if got := ResentMember(syncEvent(t, memberEvent("_@alice:hs_ALICEDEV_m.call", "@alice:hs", tc.content))); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.content, got, tc.want)
		}
	}
}

// MemberIntent reads m.call.intent of a call.member, whatever it says; none is "".
func TestMemberIntent(t *testing.T) {
	key := "_@bob:hs_DEV_m.call"
	evt := func(typ event.Type, content map[string]any) *event.Event {
		return &event.Event{Type: typ, StateKey: &key, Content: event.Content{Raw: content}}
	}
	for _, tc := range []struct {
		evt  *event.Event
		want Intent
	}{
		{evt(CallMemberEventType, MemberContent("@bob:hs", "DEV", "https://lk", "!r:hs", IntentVideo)), IntentVideo},
		{evt(CallMemberEventType, MemberContent("@bob:hs", "DEV", "https://lk", "!r:hs", IntentAudio)), IntentAudio},
		{evt(CallMemberEventType, map[string]any{"application": "m.call"}), ""},
		{evt(CallMemberEventType, map[string]any{}), ""}, // a leave
		{evt(CallMemberEventType, map[string]any{"m.call.intent": 7}), ""},
		{evt(event.StateMember, map[string]any{"m.call.intent": "video"}), ""},
	} {
		if got := MemberIntent(tc.evt); got != tc.want {
			t.Errorf("%v: %q, want %q", tc.evt.Content.Raw, got, tc.want)
		}
	}
}
