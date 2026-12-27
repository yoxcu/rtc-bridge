package lk

import (
	"bytes"
	"context"
	"maps"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// Who is lost (D75): someone who was sending and of whom nothing comes any more. Their
// Matrix membership says so only at their delayed leave, 14-18 s later, and LiveKit about as
// late. An open (unmuted) microphone always sends: with Opus DTX, a quiet one's client still
// sends a packet about every 400 ms, so silence of LostAfter is no pause of speech.

const (
	// LostAfter is how long nothing must have come from someone to call them lost: five
	// packets of a quiet microphone.
	LostAfter = 2 * time.Second
	// lifeEvery is how often the room looks, and so the most a loss or a return is seen late.
	lifeEvery = 100 * time.Millisecond
)

// life is what the room knows of one identity, over all its sessions: one that
// left without a goodbye stays as it was, and lost if it was sending.
type life struct {
	open  map[string]bool // its unmuted audio tracks when LiveKit last listed it, by SID
	since time.Time       // when open changed last: a new track's first packets take a moment
	heard time.Time       // its newest packet, audio or a camera's
	sent  map[string]bool // the tracks that have sent
	lost  bool
}

// judge is the rule. A packet is a sign of life, at once. After LostAfter without one, and
// with the same open tracks: who has none (muted, or just listens) is there; who has one that
// had been sending is lost. A track that never sent changes nothing, so a lost one who is
// back in the room is there again only once they are heard, or have no open track.
func (l *life) judge(now time.Time, packet bool) {
	switch {
	case packet:
		l.lost = false
	case now.Sub(l.heard) < LostAfter || now.Sub(l.since) < LostAfter:
	case len(l.open) == 0:
		l.lost = false
	default:
		for sid := range l.open {
			l.lost = l.lost || l.sent[sid]
		}
	}
}

// Lost reports whether nothing comes any more from identity, who was sending (life). False
// for someone who hung up, never came, or that Options.Hears refuses. While our own
// connection to LiveKit is down it is true of everyone who was sending: they are not heard,
// whoever's fault it is.
func (r *Room) Lost(identity string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.lives[identity]
	return l != nil && l.lost
}

// watchLives keeps Lost up to date until ctx ends.
func (r *Room) watchLives(ctx context.Context) {
	tick := time.NewTicker(lifeEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			r.look(time.Now())
		}
	}
}

// look judges everyone at now.
func (r *Room) look(now time.Time) {
	// The SDK takes a participant that leaves off its list before it drops their tracks, so
	// whoever is still listed after this had all of them. Its locks are never taken under ours.
	open := map[string]map[string]bool{}
	for _, pub := range r.remote.publications() {
		if pub.Kind() == lksdk.TrackKindAudio && !pub.IsMuted() && r.wanted(pub) {
			if open[pub.Identity()] == nil {
				open[pub.Identity()] = map[string]bool{}
			}
			open[pub.Identity()][pub.SID()] = true
		}
	}
	listed := r.remote.identities()

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, identity := range listed {
		l := r.lives[identity]
		if l == nil {
			l = &life{since: now, sent: map[string]bool{}}
			r.lives[identity] = l
		}
		if !maps.Equal(l.open, open[identity]) {
			l.open, l.since = open[identity], now
		}
	}
	packets := map[string]bool{}
	for _, rd := range r.readers {
		l, ns := r.lives[rd.rt.Identity], rd.heard.Load()
		if l == nil || ns == 0 {
			continue
		}
		l.sent[rd.rt.TrackSID] = true
		if at := time.Unix(0, ns); at.After(l.heard) {
			l.heard, packets[rd.rt.Identity] = at, true
		}
	}
	for identity, l := range r.lives {
		was, silent := l.lost, now.Sub(l.heard)
		l.judge(now, packets[identity])
		if l.lost == was {
			continue
		}
		r.wake()
		log := r.o.Log.Info().Str("identity", logid.Mask(identity))
		if l.lost {
			log.Float64("silent_s", silent.Seconds()).Msg("nothing comes from a participant any more: lost")
		} else {
			log.Msg("a lost participant is back")
		}
	}
}

// sfuBlanks mark what the SFU itself sends in a track's name when its publisher is gone or
// muted (livekit pkg/sfu/downtrack.go): Opus silence filled up to 80 bytes, and a VP8 key
// frame of 8x8 pixels. No client sends either.
var sfuBlanks = [][]byte{append([]byte{0xf8, 0xff, 0xfe}, make([]byte, 77)...), {0x9d, 0x01, 0x2a, 8, 0, 8, 0}}

// fromPublisher reports whether an RTP payload is a sign of its publisher's life: neither
// padding, with which the SFU probes the bandwidth, nor one of sfuBlanks.
func fromPublisher(payload []byte) bool {
	for _, blank := range sfuBlanks {
		if bytes.Contains(payload, blank) {
			return false
		}
	}
	return len(payload) > 0
}
