package rtc

import (
	"context"
	"testing"
)

func TestRejectLegacyInvite(t *testing.T) {
	const reject = "PUT /_matrix/client/v3/rooms/!room:hs/send/m.call.reject/*"
	// An Element Web Legacy Call invite (js-sdk webrtc/call.ts: version "1", party_id = device ID).
	invite := func(sender, version string) string {
		return `{"type":"m.call.invite","sender":"` + sender + `","event_id":"$i","room_id":"!room:hs","origin_server_ts":1,
			"content":{"call_id":"c1","party_id":"ALICEDEV","version":` + version + `,"lifetime":60000,
			"offer":{"type":"offer","sdp":"v=0"}}}`
	}
	for _, tc := range []struct {
		name, evt string
		sent      bool
	}{
		{"from a human", invite("@alice:hs", `"1"`), true},
		{"version 0", invite("@alice:hs", `0`), true},
		{"our own", invite(string(bot), `"1"`), false},
		{"not an invite", `{"type":"m.call.hangup","sender":"@alice:hs","event_id":"$h","room_id":"!room:hs",
			"origin_server_ts":1,"content":{"call_id":"c1","party_id":"ALICEDEV","version":"1"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeHS(t)
			f.reply(reject, 200, map[string]string{"event_id": "$r"})
			if err := RejectLegacyInvite(context.Background(), f.client(), syncEvent(t, tc.evt)); err != nil {
				t.Fatal(err)
			}
			reqs := f.since(0)
			if !tc.sent {
				if len(reqs) != 0 {
					t.Fatalf("sent %v", keys(reqs))
				}
				return
			}
			if len(reqs) != 1 {
				t.Fatalf("requests %v", keys(reqs))
			}
			// MSC2746 / spec VoIP v1: version is the string "1".
			assertJSON(t, reqs[0].Body, `{"call_id":"c1","party_id":"WARTCBRIDGE","version":"1"}`)
		})
	}

	f := newFakeHS(t)
	noID := `{"type":"m.call.invite","sender":"@alice:hs","event_id":"$i","room_id":"!room:hs","origin_server_ts":1,
		"content":{"version":"1"}}`
	if err := RejectLegacyInvite(context.Background(), f.client(), syncEvent(t, noID)); err == nil || f.count() != 0 {
		t.Fatalf("err = %v, requests %v", err, keys(f.since(0)))
	}
	f.reply(reject, 429, errBody("M_LIMIT_EXCEEDED"))
	if err := RejectLegacyInvite(context.Background(), f.client(), syncEvent(t, invite("@alice:hs", `"1"`))); err == nil {
		t.Fatal("send error not returned")
	}
}
