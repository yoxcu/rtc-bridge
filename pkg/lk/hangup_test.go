package lk

import (
	"testing"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// Who hung up is said by the newest session of an identity, in whatever order its and the
// older sessions' callbacks run.
func TestHangups(t *testing.T) {
	const alice, other = "@alice:hs:DEV", "@alice:hs:DEV2"
	for _, tc := range []struct {
		name string
		do   func(h *hangups, old, cur *lksdk.RemoteParticipant)
		want bool
	}{
		{"never seen", func(*hangups, *lksdk.RemoteParticipant, *lksdk.RemoteParticipant) {}, false},
		{"in the room", func(h *hangups, old, _ *lksdk.RemoteParticipant) { h.joined(alice, old) }, false},
		{"hung up", func(h *hangups, old, _ *lksdk.RemoteParticipant) { h.joined(alice, old); h.hung(alice, old) }, true},
		{"in the room before us", func(h *hangups, old, _ *lksdk.RemoteParticipant) { h.hung(alice, old) }, true},
		{"end seen before the start", func(h *hangups, old, _ *lksdk.RemoteParticipant) { h.hung(alice, old); h.joined(alice, old) }, true},
		{"another device", func(h *hangups, old, _ *lksdk.RemoteParticipant) { h.joined(other, old); h.hung(other, old) }, false},
		{"back", func(h *hangups, old, cur *lksdk.RemoteParticipant) {
			h.joined(alice, old)
			h.hung(alice, old)
			h.joined(alice, cur)
		}, false},
		{"back, the old session's end seen last", func(h *hangups, old, cur *lksdk.RemoteParticipant) {
			h.joined(alice, old)
			h.joined(alice, cur)
			h.hung(alice, old)
		}, false},
		{"back and hung up", func(h *hangups, old, cur *lksdk.RemoteParticipant) {
			h.hung(alice, old)
			h.joined(alice, cur)
			h.hung(alice, cur)
		}, true},
		{"back and hung up, the end seen first", func(h *hangups, old, cur *lksdk.RemoteParticipant) {
			h.joined(alice, old)
			h.hung(alice, old)
			h.hung(alice, cur)
			h.joined(alice, cur)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h hangups
			tc.do(&h, &lksdk.RemoteParticipant{}, &lksdk.RemoteParticipant{})
			if got := h.hungUp(alice); got != tc.want {
				t.Errorf("hung up %v, want %v", got, tc.want)
			}
		})
	}
}
