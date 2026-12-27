package lk

import (
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// hangups tells who left the room on purpose (D75): LiveKit says CLIENT_INITIATED for a
// client that left, and something else for one it lost. A participant object of the SDK is
// one session of its identity (a rejoin makes a new one), and the SDK reports sessions on
// goroutines of their own, so a session's end may be seen before its start or after the
// start of the next one: both are only noted, and hungUp puts them together.
type hangups struct {
	latest map[string]*lksdk.RemoteParticipant // each identity's newest session seen
	left   map[*lksdk.RemoteParticipant]bool   // the sessions that left on purpose
}

// joined is a session of identity that started.
func (h *hangups) joined(identity string, session *lksdk.RemoteParticipant) {
	if h.latest == nil {
		h.latest = map[string]*lksdk.RemoteParticipant{}
	}
	h.latest[identity] = session
}

// hung is a session of identity that left on purpose. One never seen to start was in the
// room before us, or its start comes yet.
func (h *hangups) hung(identity string, session *lksdk.RemoteParticipant) {
	if h.left == nil {
		h.left = map[*lksdk.RemoteParticipant]bool{}
	}
	h.left[session] = true
	if h.latest[identity] == nil {
		h.joined(identity, session)
	}
}

// hungUp reports whether identity's newest session left on purpose.
func (h *hangups) hungUp(identity string) bool { return h.left[h.latest[identity]] }

// HungUp reports whether identity left the room on purpose: LiveKit says that its newest
// session ended CLIENT_INITIATED. False for one that is in the room, that LiveKit lost,
// that never came, or that Options.Hears refuses.
func (r *Room) HungUp(identity string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hangups.hungUp(identity)
}

// Changes gets a value after HungUp or Lost may have changed for someone; it holds one.
func (r *Room) Changes() <-chan struct{} { return r.changed }

func (r *Room) participantJoined(rp *lksdk.RemoteParticipant) {
	if !r.hears(rp.Identity()) {
		return
	}
	r.mu.Lock()
	r.hangups.joined(rp.Identity(), rp)
	r.mu.Unlock()
	r.wake() // its end may have been seen first
}

func (r *Room) participantLeft(rp *lksdk.RemoteParticipant) {
	if !r.hears(rp.Identity()) {
		return
	}
	reason := rp.DisconnectReason()
	r.o.Log.Info().Str("identity", logid.Mask(rp.Identity())).Stringer("reason", reason).Msg("participant left livekit")
	if reason != livekit.DisconnectReason_CLIENT_INITIATED {
		return
	}
	r.mu.Lock()
	r.hangups.hung(rp.Identity(), rp)
	delete(r.lives, rp.Identity()) // not lost; a newer session is noticed again
	r.mu.Unlock()
	r.wake()
}

func (r *Room) wake() {
	select {
	case r.changed <- struct{}{}:
	default:
	}
}
