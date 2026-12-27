package lk

import (
	"slices"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"
)

// Subscriptions (m7-plan D35). Every remote audio track is subscribed when it is
// published, unless OnAudio refused it; a camera from SubscribeCamera on; nothing of an
// identity Options.Hears refuses. The SDK fires
// OnTrackPublished again after a restart only if it ran OnRestarting, and a restart
// after a failed resume skips that (lksdk engine.go:868-905): the remote participants
// stay, a track whose SID survived gets no event, and its subscription went with the
// old session (m7-plan S0d: the peer's audio never came back). So the room re-asserts
// what it wants on OnReconnected, and when a reader ends with EOF while the room is
// connected and the track is still listed. Subscribing a live subscription again is a
// no-op at the SFU.

// remotePublication is what the subscriptions use of a remote track: sdkPublication.
type remotePublication interface {
	SID() string
	Identity() string // its participant's
	Kind() lksdk.TrackKind
	IsMuted() bool
	SetSubscribed(subscribed bool) error
	// Each setter sends all of the track's settings: the quality and the enabled state.
	SetVideoQuality(quality livekit.VideoQuality) error
	SetEnabled(enabled bool)
	IsEnabled() bool
}

// sdkPublication is the SDK's publication, which does not name its participant, with rp's
// identity.
type sdkPublication struct {
	*lksdk.RemoteTrackPublication
	rp *lksdk.RemoteParticipant
}

func (p sdkPublication) Identity() string { return p.rp.Identity() }

// remoteRoom is what the subscriptions read of the SDK room (an interface so tests can
// fake it): the remote publications and participants it lists now, and whether it is
// connected.
type remoteRoom interface {
	publications() []remotePublication
	identities() []string
	connected() bool
}

// sdkRemote is the SDK room as a remoteRoom.
type sdkRemote struct{ *lksdk.Room }

func (s sdkRemote) publications() []remotePublication {
	var out []remotePublication
	for _, rp := range s.GetRemoteParticipants() {
		for _, pub := range rp.TrackPublications() {
			if p, ok := pub.(*lksdk.RemoteTrackPublication); ok {
				out = append(out, sdkPublication{p, rp})
			}
		}
	}
	return out
}

func (s sdkRemote) identities() []string {
	var out []string
	for _, rp := range s.GetRemoteParticipants() {
		out = append(out, rp.Identity())
	}
	return out
}

func (s sdkRemote) connected() bool { return s.ConnectionState() == lksdk.ConnectionStateConnected }

// assert subscribes pub, the first time or again. A camera's settings go first (D23):
// the SFU keeps them for the subscription it is about to make, and forgets them, the
// enabled state included, when a subscription ends; one setter sends both.
func (r *Room) assert(pub remotePublication) error {
	if pub.Kind() == lksdk.TrackKindVideo {
		r.mu.Lock()
		c := r.cams[pub.SID()]
		if c == nil {
			c = &remoteCamera{} // gone meanwhile
		}
		c.subscribedAt = time.Now()
		r.mu.Unlock()
		c.lowMu.Lock()
		err := c.sendQuality(pub)
		c.lowMu.Unlock()
		if err != nil {
			return err
		}
	}
	return pub.SetSubscribed(true)
}

// wanted reports whether the room keeps pub subscribed, while it is open: an audio track
// we read, or a camera since SubscribeCamera, of an identity we hear. The one rule of
// OnTrackPublished, OnReconnected and a reader's EOF.
func (r *Room) wanted(pub remotePublication) bool {
	if !r.hears(pub.Identity()) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.ignored[pub.SID()] {
		return false
	}
	if pub.Kind() == lksdk.TrackKindVideo {
		c := r.cams[pub.SID()]
		return c != nil && c.subscribed
	}
	return pub.Kind() == lksdk.TrackKindAudio
}

// hears is Options.Hears.
func (r *Room) hears(identity string) bool { return r.o.Hears == nil || r.o.Hears(identity) }

// reassert subscribes every wanted track the SDK lists (OnReconnected).
func (r *Room) reassert() {
	n := 0
	for _, pub := range r.remote.publications() {
		if !r.wanted(pub) {
			continue
		}
		n++
		if err := r.assert(pub); err != nil {
			r.o.Log.Warn().Err(err).Str("track_sid", pub.SID()).Msg("subscribing again failed")
		}
	}
	r.o.Log.Info().Int("tracks", n).Msg("subscriptions re-asserted")
}

// add registers rd, a new reader, unless the room is closed. A track has one reader: a
// new subscription of it (after an SDK restart) stops the old reader, whose EOF can come
// before or after the new one starts (m3-verify).
func (r *Room) add(rd *reader) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	for _, old := range r.readers {
		if old.rt == rd.rt {
			old.stop()
		}
	}
	r.readers = append(r.readers, rd)
	return true
}

// unsubscribed stops the reader of src when the SDK ends its subscription (unpublish,
// the participant leaving, OnRestarting). EOF follows only if the SFU closes the track,
// and after the peer's own restart it never does (S0d: the old reader stayed, silent,
// until Close).
func (r *Room) unsubscribed(src packetSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rd := range r.readers {
		if rd.src == src {
			rd.stop()
		}
	}
}

// ended handles the end of rd, the reader of pub, with run's result err. A reader that
// nobody stopped saw EOF: if the room still wants the track, is connected and the SDK
// still lists it, the subscription ended without an event, so the room subscribes again.
// While reconnecting OnReconnected does that (the old reader's EOF comes first, S0d).
func (r *Room) ended(rd *reader, pub remotePublication, err error, log zerolog.Logger) {
	r.mu.Lock()
	rd.ended = true
	r.mu.Unlock()
	if err != nil {
		log.Warn().Err(err).Msg("remote track read failed")
		return
	}
	if rd.wasStopped() || !r.wanted(pub) || !r.remote.connected() ||
		!slices.ContainsFunc(r.remote.publications(), func(p remotePublication) bool { return p.SID() == pub.SID() }) {
		return
	}
	log.Info().Msg("remote track ended while still published: subscribing again")
	if err := r.assert(pub); err != nil {
		log.Warn().Err(err).Msg("subscribing again failed")
	}
}
