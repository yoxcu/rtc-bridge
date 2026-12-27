// Package lk is the LiveKit leg of a call: it joins the SFU room it is given (URL and
// token come from rtc.GetSFU), publishes our microphone track and a camera track for
// passed-through H.264, turns every remote audio track into a 16 kHz stream for a
// real-time sink, and receives the remote cameras it is told to as VP8 frames. It knows
// nothing about Matrix, so the matrix side and this one can be tested and ported
// separately.
package lk

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// connectTimeout covers the websocket join and ICE/DTLS up to "connected"; the SDK's
// 5 s default is tight once TURN is involved.
const connectTimeout = 15 * time.Second

// ErrNoRoom is Join's error when the server refused the token because its room does not
// exist (any more): a new token from rtc.GetSFU creates it again.
var ErrNoRoom = errors.New("the LiveKit room does not exist")

// joinError makes ErrNoRoom of the SDK's errors for a refused join. The SDK drops the
// server's answer: after a failed websocket it asks /rtc/validate and reports a 404 there
// as a bare "not found", and ErrCannotConnectSignal when validate passed after all, which
// is the same race seen one request later (someone else's token created the room).
func joinError(err error) error {
	if err.Error() == "not found" || errors.Is(err, lksdk.ErrCannotConnectSignal) {
		return fmt.Errorf("%w (%w)", ErrNoRoom, err)
	}
	return err
}

// Options configure Join.
type Options struct {
	URL, Token string // from rtc.GetSFU
	// Log is this leg's own log (subscriptions, reconnects, disconnect). The SDK's and
	// pion's logs go to the process-wide logger set by SetSDKLogger.
	Log zerolog.Logger
	// Hears reports whether we receive identity's audio and cameras (m8b-plan D68): of
	// another one no track is subscribed and no camera reported. nil = everyone's. It
	// runs on SDK goroutines, for one identity more than once with the same answer: it
	// must not block or call the Room.
	Hears func(identity string) bool
	// OnAudio runs on the track's reader goroutine when a remote audio track starts
	// (also again after an SDK restart). Return the Sink for its decoded audio (see
	// media.OpusStream) or nil to ignore the track, which is then unsubscribed.
	OnAudio func(t RemoteTrack) media.Sink
	// OnAudioEnd runs on the same goroutine after the reader exits (EOF or Close) for
	// every track OnAudio returned a Sink for; the Sink is not used afterwards.
	OnAudioEnd func(t RemoteTrack)
	// OnCamera reports the changes of every remote camera we hear (remotecamera.go). It
	// runs on SDK goroutines with the room's lock held: store and return, never call the
	// Room from it.
	OnCamera func(ev CameraEvent)
}

// RemoteTrack names a subscribed track. Identity is lk-jwt's "@user:hs:DEVICE" and
// stays the same across rejoins; the SDK's participant SID does not.
type RemoteTrack struct{ Identity, TrackSID string }

// Stats are a Room's counters since the previous Take.
type Stats struct {
	TxFrames, TxBytes    int  // frames handed to the track (also while unbound, when the SDK drops them)
	TxErrors             int  // frames that failed to encode or write
	RemoteSubscribedToUs bool // someone subscribed to our microphone track (cumulative)
	Tracks               []TrackStats
	RemoteCameras        CameraStats // the remote cameras received (SubscribeCamera), summed: Matrix → WhatsApp
	Reconnects           int         // reconnect attempts (resume or restart)
	OurCamera            VideoStats  // our camera track (WhatsApp → Matrix); zero unless PublishVideo succeeded
}

// TrackStats are one remote track's receive counters. A track that ended is reported
// once more with Ended set, then dropped.
type TrackStats struct {
	RemoteTrack
	media.StreamStats
	Reorder media.ReorderStats
	Ended   bool
}

// Room is one joined LiveKit room. A Room cannot be rejoined (the SDK's engine stays
// closed); make a new one.
type Room struct {
	o         Options
	lk        *lksdk.Room
	remote    remoteRoom // lk's remote side, for the subscriptions
	bound     chan struct{}
	boundOnce sync.Once
	done      chan struct{}
	doneOnce  sync.Once
	heard     chan struct{}
	heardOnce sync.Once
	wg        sync.WaitGroup // readers, the pacer, the camera writer and async

	mu             sync.Mutex
	closed         bool
	published      bool // Publish was called
	videoPublished bool // PublishVideo was called
	tx             *encoderSink
	camera         *camera                  // registered before its PublishTrack, so the callbacks find it
	stops          []context.CancelFunc     // of the goroutines spawn started
	readers        []*reader                // running, plus ended ones not yet reported by Take
	ignored        map[string]bool          // SIDs of the tracks we do not read: never subscribed again
	cams           map[string]*remoteCamera // the remote camera publications, by SID
	reconnects     int
	reason         string
	superseded     bool
	hangups        hangups
	lives          map[string]*life // by identity (lost.go)
	changed        chan struct{}    // wakes on hangups and lives; holds one
}

// SetSDKLogger sends the LiveKit SDK's and pion's logs to z, tagged mod=lksdk. They
// read a package global at runtime (every new PeerConnection, the local track), so it
// is process-wide and unsynchronised: call it once at startup, before the first Join.
// Without it the SDK logs everything through the standard library logger.
func SetSDKLogger(z zerolog.Logger) {
	lksdk.SetLogger(newSDKLogger(z.With().Str("mod", "lksdk").Logger()))
}

// Join connects to the room with auto-subscribe off: audio tracks are subscribed, and a
// camera only from SubscribeCamera on, at the quality it sets first (subscribe.go).
func Join(ctx context.Context, o Options) (*Room, error) {
	r := &Room{o: o, bound: make(chan struct{}), heard: make(chan struct{}), done: make(chan struct{}),
		lives: map[string]*life{}, changed: make(chan struct{}, 1)}
	r.lk = lksdk.NewRoom(r.callbacks())
	r.remote = sdkRemote{r.lk}
	if err := r.lk.JoinWithContextAndToken(ctx, o.URL, o.Token,
		lksdk.WithAutoSubscribe(false), lksdk.WithConnectTimeout(connectTimeout)); err != nil {
		r.Close()
		return nil, fmt.Errorf("join livekit room at %s: %w", o.URL, joinError(err))
	}
	// Until Close: ctx is only the join's.
	return r, r.spawn("join", context.WithoutCancel(ctx), nil, r.watchLives)
}

// callbacks run on the SDK's goroutines: the signal ones all share one, and some hold
// the SDK room's write lock, so none of them may block or call into r.lk.
func (r *Room) callbacks() *lksdk.RoomCallback {
	return &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			// Fires for tracks already in the room (inside Join), for new ones, and
			// again for all of them after an SDK restart that ran OnRestarting; the
			// restart that skips it is OnReconnected's (subscribe.go). Whether to
			// subscribe is wanted's, as for the other two hooks.
			OnTrackPublished: func(track *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				pub := sdkPublication{track, rp}
				if pub.Kind() == lksdk.TrackKindVideo && pub.Source() == livekit.TrackSource_CAMERA {
					r.cameraPublished(pub, rp, cameraEvent(track, rp))
				}
				if !r.wanted(pub) {
					return
				}
				if err := r.assert(pub); err != nil {
					r.o.Log.Warn().Err(err).Str("identity", logid.Mask(rp.Identity())).Str("track_sid", pub.SID()).
						Msg("subscribe to remote track failed")
				}
			},
			OnTrackMuted: func(pub lksdk.TrackPublication, p lksdk.Participant) {
				r.cameraMuted(pub.SID(), p.Identity(), true)
			},
			OnTrackUnmuted: func(pub lksdk.TrackPublication, p lksdk.Participant) {
				r.cameraMuted(pub.SID(), p.Identity(), false)
			},
			OnTrackUnpublished: func(pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				r.camerasGone(rp.Identity(), func(sid string, _ *remoteCamera) bool { return sid == pub.SID() })
			},
			OnTrackSubscribed: r.onTrackSubscribed,
			OnTrackUnsubscribed: func(t *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
				r.unsubscribed(t)
			},
			// Called inside PublishTrack for each of our tracks, and again with a new
			// publication after an SDK restart. The track itself is the one rule for "our
			// camera" (OnLocalTrackSubscribed uses it too).
			OnLocalTrackPublished: func(pub *lksdk.LocalTrackPublication, _ *lksdk.LocalParticipant) {
				r.localTrackPublished(pub.TrackLocal(), pub)
			},
			OnTrackSubscriptionFailed: func(sid string, rp *lksdk.RemoteParticipant) {
				r.o.Log.Warn().Str("identity", logid.Mask(rp.Identity())).Str("track_sid", sid).Msg("track subscription failed")
			},
		},
		// On a goroutine of its own, as the next one.
		OnParticipantConnected: r.participantJoined,
		// The SDK unpublishes a leaving participant's tracks without OnTrackUnpublished.
		// It runs this on a goroutine of its own, maybe after the same participant's new
		// session published again: only the cameras of this participant object go.
		OnParticipantDisconnected: func(rp *lksdk.RemoteParticipant) {
			r.camerasGone(rp.Identity(), func(_ string, c *remoteCamera) bool { return c.owner == rp })
			r.participantLeft(rp)
		},
		// Tells the camera from the microphone by the track, as OnLocalTrackPublished does.
		OnLocalTrackSubscribed: func(pub *lksdk.LocalTrackPublication, _ *lksdk.LocalParticipant) {
			if c := r.cameraOf(pub.TrackLocal()); c != nil {
				c.subscribed()
			} else {
				r.heardOnce.Do(func() { close(r.heard) }) // the microphone: we publish nothing else
			}
		},
		OnReconnecting: func() {
			r.mu.Lock()
			r.reconnects++
			r.mu.Unlock()
			r.o.Log.Warn().Msg("livekit connection lost, reconnecting")
		},
		OnReconnected: func() {
			r.o.Log.Info().Msg("livekit reconnected")
			r.async(r.reassert)
		},
		OnDisconnectedWithReason: func(reason lksdk.DisconnectionReason) {
			// The SDK released its lock before this callback, and the raw reason tells
			// apart what DisconnectionReason folds into "other reasons".
			s := fmt.Sprintf("%s (%s)", reason, r.lk.DisconnectReason())
			r.o.Log.Warn().Str("reason", s).Msg("livekit room disconnected")
			r.end(s, reason == lksdk.DuplicateIdentity)
		},
	}
}

// end closes Done for reason.
func (r *Room) end(reason string, superseded bool) {
	r.mu.Lock()
	r.reason, r.superseded = reason, superseded
	r.mu.Unlock()
	r.doneOnce.Do(func() { close(r.done) })
}

// panicked is the end of a room whose own goroutine panicked: the call cannot go on.
func (r *Room) panicked() { r.end(guard.ErrPanic.Error(), false) }

// onTrackSubscribed runs on a goroutine of pion's; the reader gets its own so its
// lifetime is ours (Close waits for it).
func (r *Room) onTrackSubscribed(t *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
	rt := RemoteTrack{Identity: rp.Identity(), TrackSID: pub.SID()}
	r.async(func() { r.read(rt, t, sdkPublication{pub, rp}) })
}

// async runs f on a goroutine Close waits for, unless the room is closed: for the work
// an SDK callback must not do itself.
func (r *Room) async(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer guard.Recover(r.o.Log, r.panicked)
		f()
	}()
}

func (r *Room) read(rt RemoteTrack, t *webrtc.TrackRemote, pub sdkPublication) {
	log := r.o.Log.With().Str("identity", logid.Mask(rt.Identity)).Str("track_sid", rt.TrackSID).Logger()
	var sink media.Sink
	var rd *reader
	switch codec := t.Codec().MimeType; {
	case t.Kind() == webrtc.RTPCodecTypeVideo:
		rd = r.cameraReader(rt, t, pub.Receiver().Transport(), log)
	case t.Kind() != webrtc.RTPCodecTypeAudio:
	case !strings.EqualFold(codec, webrtc.MimeTypeOpus):
		log.Warn().Str("codec", codec).Msg("ignoring audio track with a codec we cannot decode")
	case r.o.OnAudio != nil:
		sink = r.o.OnAudio(rt)
	}
	if rd == nil {
		var err error
		if rd, err = newReader(rt, t, sink); err != nil {
			log.Error().Err(err).Msg("cannot decode track")
			rd, _ = newReader(rt, t, nil)
		}
	}
	if rd.stream == nil {
		// Saves the SFU's bandwidth; the track still has to be drained until the
		// renegotiation removes it, or its packets pile up in pion.
		r.mu.Lock()
		if r.ignored == nil {
			r.ignored = map[string]bool{}
		}
		r.ignored[rt.TrackSID] = true
		r.mu.Unlock()
		if err := pub.SetSubscribed(false); err != nil {
			log.Warn().Err(err).Msg("unsubscribe from ignored track failed")
		}
	}
	if sink != nil && r.o.OnAudioEnd != nil {
		defer r.o.OnAudioEnd(rt)
	}
	if !r.add(rd) {
		return
	}
	// Started and ended are the caller's to log, from OnAudio and OnAudioEnd.
	r.ended(rd, pub, rd.run(), log)
}

// Bound is closed once our published track is bound to a PeerConnection, i.e. the
// first time media can actually flow.
func (r *Room) Bound() <-chan struct{} { return r.bound }

// Heard is closed once the SFU sends our microphone track to a first participant: about
// 1 s after Bound, and what is said before that nobody hears.
func (r *Room) Heard() <-chan struct{} { return r.heard }

// Done is closed when the SDK reports the room as disconnected (server leave, kicked
// for a duplicate identity, or reconnecting gave up). Close normally does not close it,
// but can: when a reconnect was in progress, the SDK's recovery worker still reports a
// disconnect after Close (m3-verify §mautrix-lk-sync 3). A caller that tells its own
// end from LiveKit's must keep the first reason.
func (r *Room) Done() <-chan struct{} { return r.done }

// Reason is why Done was closed, or "" while it is open.
func (r *Room) Reason() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reason
}

// Superseded reports whether Done was closed because another participant joined with
// our identity: a second instance on the same device, which now owns the call
// membership too, so this one must abandon its membership rather than leave it.
func (r *Room) Superseded() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.superseded
}

// Take returns the counters since the previous Take and resets them. Safe from any
// goroutine.
func (r *Room) Take() Stats {
	st := Stats{}
	select {
	case <-r.heard:
		st.RemoteSubscribedToUs = true
	default:
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tx != nil {
		st.TxFrames, st.TxBytes, st.TxErrors = r.tx.take()
	}
	if r.camera != nil {
		st.OurCamera = r.camera.take()
	}
	st.Reconnects, r.reconnects = r.reconnects, 0
	st.Tracks, st.RemoteCameras = takeTracks(r.readers)
	r.readers = slices.DeleteFunc(r.readers, func(rd *reader) bool { return rd.ended })
	return st
}

// takeTracks takes the audio readers' counters one by one and the camera readers'
// summed.
func takeTracks(readers []*reader) (tracks []TrackStats, cams CameraStats) {
	for _, rd := range readers {
		switch s := rd.stream.(type) {
		case *media.OpusStream:
			tracks = append(tracks, TrackStats{RemoteTrack: rd.rt, StreamStats: s.Take(),
				Reorder: rd.reorder.Take(), Ended: rd.ended})
		case *media.VP8Assembler:
			st, ro := s.Take(), rd.reorder.Take()
			st.Filled, st.Dup = ro.Filled, ro.Dup
			cams.Add(st)
		}
	}
	return tracks, cams
}

// Close leaves the room, stops the pacer and the camera writer and waits for every
// reader to exit (each has run OnAudioEnd by then). Idempotent. It must not run on an
// SDK callback goroutine.
func (r *Room) Close() {
	r.mu.Lock()
	first := !r.closed
	r.closed = true
	stops := slices.Clone(r.stops)
	readers := slices.Clone(r.readers)
	r.mu.Unlock()
	if first {
		// Before Disconnect, so nothing of ours writes to a room being left.
		for _, stop := range stops {
			stop()
		}
		r.lk.Disconnect()
		for _, rd := range readers {
			rd.stop()
		}
	}
	r.wg.Wait()
}
