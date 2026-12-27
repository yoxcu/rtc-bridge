package rtc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Copied from design §4.3, with the placeholders filled in.
const goldenNotification = `{"m.mentions":{"user_ids":["@alice:hs","@bob:hs"],"room":false},
  "notification_type":"ring", "m.relates_to":{"rel_type":"m.reference","event_id":"$member1"},
  "sender_ts":1761650000123, "lifetime":90000, "m.call.intent":"audio"}`

// syncEvent parses a whole event as /sync delivers it and prepares it as mautrix's
// DefaultSyncer does (class from the state key, ParseRaw with its error ignored).
func syncEvent(t *testing.T, js string) *event.Event {
	t.Helper()
	evt := &event.Event{}
	if err := json.Unmarshal([]byte(js), evt); err != nil {
		t.Fatalf("invalid event %s: %v", js, err)
	}
	evt.Type.Class = event.MessageEventType
	if evt.StateKey != nil {
		evt.Type.Class = event.StateEventType
	}
	_ = evt.Content.ParseRaw(evt.Type)
	return evt
}

func TestNotificationContent(t *testing.T) {
	now := time.UnixMilli(1761650000123)
	users := []id.UserID{"@alice:hs", "@bob:hs"}
	got, err := json.Marshal(NotificationContent("$member1", users, 90*time.Second, now, IntentAudio))
	if err != nil {
		t.Fatal(err)
	}
	assertJSON(t, string(got), goldenNotification)
	video, _ := json.Marshal(NotificationContent("$member1", users, 90*time.Second, now, IntentVideo))
	assertJSON(t, string(video), strings.Replace(goldenNotification, `"m.call.intent":"audio"`, `"m.call.intent":"video"`, 1))
	// ruma wants integers: a float or exponent form would break Element X's decline.
	for _, want := range []string{`"sender_ts":1761650000123`, `"lifetime":90000`} {
		if !strings.Contains(string(got), want) {
			t.Errorf("%s lacks %s", got, want)
		}
	}

	got, _ = json.Marshal(NotificationContent("$member1", nil, 90*time.Second, now, IntentAudio))
	if !strings.Contains(string(got), `"user_ids":[]`) {
		t.Fatalf("no users must give an empty list, not null: %s", got)
	}
}

func TestRing(t *testing.T) {
	f := newFakeHS(t)
	f.reply("PUT /_matrix/client/v3/rooms/!room:hs/send/"+NotificationType+"/*", 200, map[string]string{"event_id": "$ring"})
	before := time.Now().UnixMilli()
	got, err := Ring(context.Background(), f.client(), room, "$member1", []id.UserID{"@alice:hs", "@bob:hs"}, 90*time.Second, IntentAudio)
	after := time.Now().UnixMilli()
	if err != nil || got != "$ring" {
		t.Fatalf("got %q, %v", got, err)
	}
	reqs := f.since(0)
	if len(reqs) != 1 || reqs[0].Auth != "Bearer matrix-secret" {
		t.Fatalf("requests %v", keys(reqs))
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(reqs[0].Body), &body); err != nil {
		t.Fatal(err)
	}
	ts, _ := body["sender_ts"].(float64)
	if int64(ts) < before || int64(ts) > after {
		t.Fatalf("sender_ts %v not between %d and %d", body["sender_ts"], before, after)
	}
	body["sender_ts"] = 1761650000123
	fixed, _ := json.Marshal(body)
	assertJSON(t, string(fixed), goldenNotification)

	f.reply("PUT /_matrix/client/v3/rooms/!room:hs/send/"+NotificationType+"/*", 403, errBody("M_FORBIDDEN"))
	if _, err := Ring(context.Background(), f.client(), room, "$member1", []id.UserID{"@alice:hs"}, time.Minute, IntentAudio); err == nil ||
		!strings.Contains(err.Error(), "M_FORBIDDEN") {
		t.Fatalf("err = %v", err)
	}
}

func TestDeclinedNotification(t *testing.T) {
	const head = `"event_id":"$d","sender":"@alice:hs","room_id":"!room:hs","origin_server_ts":1,`
	for _, tc := range []struct {
		name, evt string
		want      id.EventID
	}{
		// rust-sdk / ruma (Element X): ruma rtc/decline.rs decline_event_serialization.
		{"Element X", `{` + head + `"type":"org.matrix.msc4310.rtc.decline",
			"content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$n"}}}`, "$n"},
		// js-sdk ≥ 3f05dc4 (Element Web) client.ts sendRtcDecline.
		{"Element Web", `{` + head + `"type":"org.matrix.msc4310.rtc.decline",
			"content":{"m.relates_to":{"event_id":"$n","rel_type":"m.reference"},"msc4354_sticky_key":"$n"}}`, "$n"},
		{"not a reference", `{` + head + `"type":"org.matrix.msc4310.rtc.decline",
			"content":{"m.relates_to":{"rel_type":"m.thread","event_id":"$n"}}}`, ""},
		{"no relation", `{` + head + `"type":"org.matrix.msc4310.rtc.decline","content":{}}`, ""},
		{"notification", `{` + head + `"type":"org.matrix.msc4075.rtc.notification",
			"content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$n"},"notification_type":"ring"}}`, ""},
		{"message", `{` + head + `"type":"m.room.message",
			"content":{"msgtype":"m.text","body":"no","m.relates_to":{"rel_type":"m.reference","event_id":"$n"}}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := DeclinedNotification(syncEvent(t, tc.evt)); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestNotifiedMember(t *testing.T) {
	const head = `"event_id":"$n","sender":"@alice:hs","room_id":"!room:hs","origin_server_ts":1,`
	ours, err := json.Marshal(NotificationContent("$m", []id.UserID{"@bob:hs"}, time.Minute, time.UnixMilli(1), IntentAudio))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, evt string
		want      id.EventID
	}{
		// Element Call 0.26.1 (probe 1): related to its own call.member, room-wide ring.
		{"Element Call", `{` + head + `"type":"org.matrix.msc4075.rtc.notification","content":{
			"m.mentions":{"user_ids":[],"room":true},"notification_type":"ring",
			"m.relates_to":{"rel_type":"m.reference","event_id":"$m"},"sender_ts":1,"lifetime":30000}}`, "$m"},
		{"ours", `{` + head + `"type":"org.matrix.msc4075.rtc.notification","content":` + string(ours) + `}`, "$m"},
		{"no relation", `{` + head + `"type":"org.matrix.msc4075.rtc.notification","content":{"notification_type":"ring"}}`, ""},
		{"decline", `{` + head + `"type":"org.matrix.msc4310.rtc.decline",
			"content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$m"}}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NotifiedMember(syncEvent(t, tc.evt)); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// Element X's decline (ruma rtc/decline.rs decline_event_serialization), which EC 0.26.1
// matches on the relation and the sender only.
const goldenDecline = `{"m.relates_to":{"rel_type":"m.reference","event_id":"$n"}}`

func TestDecline(t *testing.T) {
	f := newFakeHS(t)
	f.reply("PUT /_matrix/client/v3/rooms/!room:hs/send/"+DeclineType+"/*", 200, map[string]string{"event_id": "$d"})
	if err := Decline(context.Background(), f.client(), room, "$n"); err != nil {
		t.Fatal(err)
	}
	reqs := f.since(0)
	if len(reqs) != 1 || reqs[0].Auth != "Bearer matrix-secret" {
		t.Fatalf("requests %v", keys(reqs))
	}
	assertJSON(t, reqs[0].Body, goldenDecline)
	// Our own parser reads it back.
	evt := syncEvent(t, `{"event_id":"$d","sender":"@wa-rtc:hs","room_id":"!room:hs","origin_server_ts":1,`+
		`"type":"`+DeclineType+`","content":`+reqs[0].Body+`}`)
	if got := DeclinedNotification(evt); got != "$n" {
		t.Fatalf("DeclinedNotification = %q", got)
	}

	f.reply("PUT /_matrix/client/v3/rooms/!room:hs/send/"+DeclineType+"/*", 403, errBody("M_FORBIDDEN"))
	if err := Decline(context.Background(), f.client(), room, "$n"); err == nil || !strings.Contains(err.Error(), "M_FORBIDDEN") {
		t.Fatalf("err = %v", err)
	}
}
