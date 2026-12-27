//go:build e2e

package lk

import (
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// Simulate runs an SDK failure scenario on the room (pkg/bridge's e2e, m7-plan E11): only
// in the e2e build.
func (r *Room) Simulate(s lksdk.SimulateScenario) { r.lk.Simulate(s) }

// Mute mutes our microphone, or unmutes it: no packets, and the others are told.
func (r *Room) Mute(muted bool) {
	for _, pub := range r.lk.LocalParticipant.TrackPublications() {
		pub.(*lksdk.LocalTrackPublication).SetMuted(muted)
	}
}

// Stall sends no packets for d, and nobody is told.
func (r *Room) Stall(d time.Duration) {
	for _, pub := range r.lk.LocalParticipant.TrackPublications() {
		pub.(*lksdk.LocalTrackPublication).SimulateDisconnection(d)
	}
}
