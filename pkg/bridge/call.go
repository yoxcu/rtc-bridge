package bridge

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

const (
	// MaxRingTimeout is the longest ring: the longest lifetime any client honours for
	// a ring notification (rtc.NotificationContent).
	MaxRingTimeout = 90 * time.Second
	// MaxCallDuration keeps a call inside the 4 h call.member expiry, so the membership
	// never needs refreshing (design §4.2).
	MaxCallDuration = 3*time.Hour + 50*time.Minute
	// DefaultDialTimeout is how long an outgoing WhatsApp call rings unanswered. WhatsApp
	// ends it first (M4a ring-out on the test server: terminate reason "timeout" after ~46 s, which
	// farEnded reads as missed), so this is only the fallback for a lost terminate.
	DefaultDialTimeout = 60 * time.Second

	// noticeTimeout bounds each notice: they are best effort and must not hold up the call.
	noticeTimeout = 5 * time.Second
)

// FarLeg is what both directions need from the far side (*wa.Leg implements it,
// and InboundLeg and OutboundLeg).
type FarLeg interface {
	Leg
	Ready() <-chan struct{} // closed once the first inbound audio is decoded
	Stats() (rx, tx media.RingStats)
}

// FarSilence is a FarLeg that says how long the far side may send no audio, which may
// change during the call (a WhatsApp call that is or became a group call, m8-plan D58).
// The watchdog asks at each check; zero values keep CallOptions'.
type FarSilence interface {
	SilenceLimits() (warn, noMedia time.Duration)
}

// VideoMode is what a call does with video on the Matrix side (m6-plan D12, D21). It is
// fixed when the call is admitted: a switch to video mid-call changes nothing here (the
// ring is already out), the far side's picture just appears.
type VideoMode int

const (
	// VideoBridged (the zero value): a voice call whose far-side camera is bridged, through
	// a camera track published at the join.
	VideoBridged VideoMode = iota
	// VideoCall is VideoBridged, ringing and joining as a video call: a WhatsApp video call,
	// incoming (D12's mirror) or dialled (m7-plan D32). Element Call then turns the
	// answerer's own camera on.
	VideoCall
	// VideoNone bridges no video: no camera track, the far side's frames are dropped, the
	// far side is told (FarVideo.RefuseVideo), and no Matrix camera is subscribed for it
	// (D21 "voice", m7-plan D33; and the bot's ring-recipient pulse, which has no
	// WhatsApp leg).
	VideoNone
)

func (v VideoMode) String() string {
	switch v {
	case VideoBridged:
		return "bridged"
	case VideoCall:
		return "call"
	case VideoNone:
		return "none"
	}
	return fmt.Sprintf("VideoMode(%d)", int(v))
}

// intent is the m.call.intent of v's membership and ring: the one mapping.
func (v VideoMode) intent() rtc.Intent {
	if v == VideoCall {
		return rtc.IntentVideo
	}
	return rtc.IntentAudio
}

// IncomingVideo is the mode of a bridged incoming call: D12 mirrors the WhatsApp call
// type, so a video offer rings as a video call and a voice offer as a voice call.
func IncomingVideo(offerVideo bool) VideoMode {
	if offerVideo {
		return VideoCall
	}
	return VideoBridged
}

// OutgoingVideo is the mode of a call started in Matrix with intent, its trigger's
// m.call.intent (m7-plan D32): "video" dials a WhatsApp video call, anything else a voice
// call that bridges the contact's camera. The inverse of the mode's own intent.
func OutgoingVideo(intent rtc.Intent) VideoMode {
	if intent == rtc.IntentVideo {
		return VideoCall
	}
	return VideoBridged
}

// CallOptions configure RunInbound and RunOutbound; zero durations take the defaults.
type CallOptions struct {
	Peer           string        // the far side for the notices, e.g. "Alice (+49…)"
	RingTimeout    time.Duration // default MaxRingTimeout; also the notification lifetime
	SilenceWarn    time.Duration // default 10 s
	NoMediaTimeout time.Duration // default 30 s
	MaxDuration    time.Duration // default MaxCallDuration
	StatsEvery     time.Duration // default 1 s
	// Hold is how long an answered call waits for a human whose connection was lost
	// (hold.go); default DefaultHold.
	Hold time.Duration
	// NoHoldPause keeps sending media (silence) to the far side while every human is lost.
	// Without it the far leg pauses, if it is a Pausable, so that the far side sees a lost
	// connection.
	NoHoldPause bool
	// Video is the call's VideoMode; the zero value bridges the far side's camera into a
	// voice call (D21's voice gives VideoNone). An outgoing call is dialled as a WhatsApp
	// video call exactly when it is VideoCall (m7-plan D32: OutgoingVideo of its trigger).
	Video VideoMode
	// NoStartNotice skips the start notice (in a portal the ring and the call tile are
	// the start, m5-plan §1.5).
	NoStartNotice bool
	// RingFirst (inbound only): only a join after our ring went out is the answer: after the
	// ring itself in events, or after its request returned, whichever is first. Whoever
	// is in the Matrix call before that ends the incoming call as NotRung: a client that
	// never left the room's call, or rejoined by itself, must not open its microphone to
	// the caller (D76). So does a ring that failed: nothing could answer the call then.
	RingFirst bool
	// NoRing (outbound only) never rings the room: the call was started by a member's
	// own call.member, so nobody in the call at the join means they already left, which
	// ends the call as caller gone with nothing dialled.
	NoRing bool
	// OnAnswered is called once, on the call's goroutine, when the call is bridged
	// (inbound: our answer; outbound: the callee's accept), never for a call that was
	// not; it must not block. May be nil.
	OnAnswered func()
	// BeforeLeave is called once with the outcome, on the call's goroutine, after the far
	// leg was hung up and before the Matrix leg is, so what it sends reaches the room
	// before our membership leaves; the teardown waits for it. It reports whether the far
	// side's call goes on without us and the room keeps showing it, for the end notice.
	// May be nil.
	BeforeLeave func(Outcome) (goesOn bool)
	// OnStats is called every StatsEvery with the interval's stats, and once more after
	// the teardown with the rest; may be nil.
	OnStats func(now time.Time, s Stats)
	// Network is the far side's network, for the notices, reasons and log lines; the
	// zero value is WhatsApp.
	Network Network
	Log     zerolog.Logger
}

func (o *CallOptions) defaults() {
	set := func(d *time.Duration, def time.Duration) {
		if *d <= 0 {
			*d = def
		}
	}
	set(&o.RingTimeout, MaxRingTimeout)
	set(&o.SilenceWarn, 10*time.Second)
	set(&o.NoMediaTimeout, 30*time.Second)
	set(&o.MaxDuration, MaxCallDuration)
	set(&o.StatsEvery, time.Second)
	set(&o.Hold, DefaultHold)
	o.Network.defaults()
}

// Stats are one interval's counters of both legs.
type Stats struct {
	FarRx, FarTx media.RingStats    // zero before an outgoing call is dialled
	FarVideo     media.VideoRxStats // zero unless the far leg is a FarVideo
	FarVideoTx   media.VideoTxStats // likewise
	Matrix       MatrixStats        // zero before the Matrix call is joined
}

// Result is how a call went. The values mean the same in both directions, relative to
// the call's direction: the called side declined or did not answer, the calling side
// gave up.
type Result string

const (
	// Answered: the call was bridged (inbound: we answered for the first joiner;
	// outbound: the callee accepted).
	Answered Result = "answered"
	// Declined: the called side declined (inbound: a Matrix user declined the ring and
	// the WhatsApp call was rejected; outbound: the callee rejected).
	Declined Result = "declined"
	// Missed: the called side did not answer (inbound: nobody joined within the ring
	// timeout, WhatsApp left ringing; outbound: no accept within the dial timeout, or
	// WhatsApp ended the call unanswered).
	Missed Result = "missed" // also NotRung
	// CallerGone: the calling side gave up before the answer (inbound: the WhatsApp
	// caller hung up, or your own WhatsApp answered it elsewhere, AnsweredElsewhere;
	// outbound: nobody joined, the ring was declined or the last human left while
	// WhatsApp rang).
	CallerGone Result = "caller gone"
	// Failed: something failed before the answer (the Matrix side; outbound also the
	// dial or WhatsApp refusing the offer). An incoming call is left ringing.
	Failed Result = "failed"
	// Interrupted: shutdown (ctx). WhatsApp is hung up if answered or dialled; an
	// unanswered incoming call is left ringing.
	Interrupted Result = "interrupted"
)

// Outcome is what RunInbound and RunOutbound report about a call.
type Outcome struct {
	Result Result
	// Reason is why it ended: a leg's EndReason ("whatsapp: …", "livekit: …"),
	// "everyone left the Matrix call", "connection lost: …", "watchdog: …", …
	Reason string
	// Zero = did not happen. Joining: JoinCall started; Bound: our LiveKit track bound;
	// Rang: notification sent; FirstJoin: first human membership seen; Dialed: the
	// Dialer returned a leg (outbound only); Answered: the call was bridged (inbound:
	// our Answer; outbound: the callee's accept); Ready: first inbound WhatsApp audio
	// decoded (outbound possibly before the accept); Ended: the end was decided (before
	// the teardown).
	Joining, Bound, Rang, FirstJoin, Dialed, Answered, Ready, Ended time.Time
	// Lost is when the last human's connection was seen to be lost, by their media or their
	// membership, if the call ended before anyone came back, whatever ended it (hold.go):
	// their client may still rejoin by itself.
	Lost time.Time
	// HungUp: the last human left the answered call on purpose, or left the room.
	HungUp bool
	// Err is set for Failed, for an inbound Declined when sending the reject failed, and for
	// a Missed that did not ring (NotRung).
	Err error
	// RingErr is why no ring was sent when one was due (nobody was in the call at
	// join): ringing failed, or there was nobody else in the room to ring.
	RingErr error
}

// direction is what RunInbound and RunOutbound do differently before the answer. The
// hooks run on the call's goroutine.
type direction interface {
	firstJoin(now time.Time) // the first human is in the call: inbound answers, outbound dials
	declined(by id.UserID)   // our ring was declined before anyone joined
	timedOut()               // the pre-answer timer fired
	farEnded()               // the far leg ended before the answer
	leave(reason string)     // teardown of an attached but unanswered far leg
	endNotice() (kind, text string)
}

// callState is one call's state, touched only by its goroutine. The direction
// embeds it and implements the hooks.
type callState struct {
	ctx  context.Context
	room MatrixRoom
	call MatrixCall // nil until joined
	o    CallOptions
	log  zerolog.Logger
	out  Outcome
	dir  direction

	far      FarLeg          // nil until attached (outbound: until dialled)
	farVideo FarVideo        // far's video extras, if it has them
	farDone  <-chan struct{} // far's Done; nil while there is no leg
	ready    <-chan struct{} // far's Ready; nil while there is no leg and once seen
	accepted <-chan struct{} // outbound's accept; nil inbound and once seen
	sounded  bool            // the far side's first sound in our Matrix track is logged
	goesOn   bool            // CallOptions.BeforeLeave's answer

	notification id.EventID                // our ring, "" if none was sent
	members      map[string]rtc.CallMember // others' call.member state: state key → the newest event seen
	lastLeft     string                    // the state key whose membership ended last
	heldAt       time.Time                 // the start of the hold; zero without one (hold.go)
	holdC        <-chan time.Time          // its end; nil without one
	waitC        <-chan time.Time          // pre-answer timer: the ring timeout, then outbound the dial timeout
	maxC         <-chan time.Time          // max duration, once answered
	lastAudio    time.Time                 // inbound WhatsApp audio, for the watchdog
	warned       bool
	totals       totals
}

// totals are the run's counters for the call over line.
type totals struct {
	rxMaxGap        time.Duration // longest WhatsApp silence the watchdog saw once answered
	lkPackets       int           // LiveKit packets received, all tracks
	lkLost          int           // of which lost
	keepAliveErrors int           // failed delayed-leave keep-alive requests
	rejoins         int           // memberships re-sent after they were found gone
	tiles           TileStats     // the tiles of the far side's people
	hides           int           // of our own tile behind them
	holds           int           // holds begun, a clean hangup's milliseconds included
	held            time.Duration // in holds that ended before the call did (release)
	video           videoTotals
}

// videoTotals are the video part of totals (m6-plan §7, m7-plan §5), the fields call
// over logs: WhatsApp's frames and our LiveKit camera track; the Matrix camera, the VP8
// stage and what the WhatsApp leg sent of it.
type videoTotals struct {
	frames, keyFrames int
	maxGap            time.Duration
	orientation       int // the last frame's
	states, upgrades  int // the peer's video state stanzas; accepted switches to video
	requests          int // keyframe requests passed on to WhatsApp

	lkPublished, lkBound, lkSubscribed bool
	lkFrames, lkDropped, lkSPSInserted int
	lkRequests                         int // keyframe requests from LiveKit

	rotFrames, rotStarts, rotDropped int // the rotate stage's (m6-plan §14.6)
	rotFailed                        bool

	mx       lk.CameraStats     // the Matrix camera received, summed; its size the newest
	switches int                // of the forwarded Matrix camera
	vp8      transcode.Stats    // the VP8 stage's, summed
	tx       media.VideoTxStats // what the WhatsApp leg sent, summed
}

// add counts one interval's video stats.
func (t *videoTotals) add(s Stats) {
	v, l, rot := s.FarVideo, s.Matrix.LK.OurCamera, s.Matrix.Rotate
	t.frames += v.Frames
	t.keyFrames += v.KeyFrames
	t.maxGap = max(t.maxGap, v.MaxGap)
	t.states += v.States
	t.requests += v.KeyframeRequests
	t.orientation, t.upgrades = v.Orientation, v.Upgrades // kept across takes by the source
	t.lkPublished = t.lkPublished || l.Published
	t.lkBound = t.lkBound || l.Bound
	t.lkSubscribed = t.lkSubscribed || l.Subscribed
	t.lkFrames += l.Frames
	t.lkDropped += l.Dropped()
	t.lkSPSInserted += l.SPSInserted
	t.lkRequests += l.KeyframeRequests
	t.rotFrames += rot.Frames
	t.rotStarts += rot.Starts
	t.rotDropped += rot.Dropped
	t.rotFailed = t.rotFailed || rot.Failed
	t.mx.Add(s.Matrix.LK.RemoteCameras)
	t.switches += s.Matrix.CameraSwitches
	t.vp8.Add(s.Matrix.Transcode)
	t.tx.Add(s.FarVideoTx)
}

func newCallState(ctx context.Context, room MatrixRoom, o CallOptions, dir direction) *callState {
	o.defaults()
	return &callState{ctx: ctx, room: room, o: o, log: o.Log, dir: dir, members: map[string]rtc.CallMember{}}
}

// FarVideo is a far leg's own video extras, next to its VideoSource and VideoTarget
// halves; the Matrix leg has none (m7-plan D37). attach asserts it.
type FarVideo interface {
	// VideoStats are the counters since the previous call, received and sent; one taker
	// per leg (the state machine, or wa-test).
	VideoStats() (rx media.VideoRxStats, tx media.VideoTxStats)
	// RefuseVideo tells the far side that this call takes no video (VideoNone), before
	// its media starts: for WhatsApp the phone then turns the call to voice.
	RefuseVideo()
}

// attach makes leg the call's far side; accepted is the callee's accept
// (outbound) or nil.
func (r *callState) attach(leg FarLeg, accepted <-chan struct{}) {
	r.far, r.farDone, r.ready, r.accepted = leg, leg.Done(), leg.Ready(), accepted
	r.farVideo, _ = leg.(FarVideo)
	if r.farVideo != nil && r.o.Video == VideoNone { // D21's voice: the contact knows (m6-plan B7)
		r.farVideo.RefuseVideo()
	}
}

// run runs the call to its end: the start notice, setup (which reports whether the
// call goes on), the loop, the teardown and the end notice.
func (r *callState) run(start string, events <-chan *event.Event, setup func() bool) Outcome {
	if !r.o.NoStartNotice {
		r.notice(r.ctx, "start", start)
	}
	r.guarded(func() {
		if setup() {
			r.loop(events)
		}
	})
	// Every way out of setup and loop has decided the result, a panic too.
	r.teardown()
	r.guarded(func() {
		kind, text := r.dir.endNotice()
		r.notice(context.WithoutCancel(r.ctx), kind, text)
	})
	r.guarded(r.over)
	return r.out
}

// guarded runs f, whose panic ends the call as failed, unless it has a result: whatever
// panics, both legs are still hung up (SD82).
func (r *callState) guarded(f func()) {
	defer guard.Recover(r.log, func() { r.end(Failed, guard.ErrPanic.Error(), guard.ErrPanic) })
	f()
}

// over logs the call over line, the call log (m5-plan §10): the result, the latencies
// of the steps that happened and the run's totals; the tile fields only for a call that
// opened or tried to open one (m8b-plan T4), the video fields only for a call
// with video frames (m6-plan §7), the rotate stage's only for one that needed a turn
// (§14.6), our camera's only for one in which the Matrix camera sent frames (m7-plan
// §5).
func (r *callState) over() {
	o, t := r.out, r.totals
	e := r.log.Info().Str("result", string(o.Result)).Str("reason", o.Reason)
	secs := func(key string, from, to time.Time) {
		if !from.IsZero() && !to.IsZero() {
			e.Float64(key, to.Sub(from).Seconds())
		}
	}
	secs("ring_to_join_s", o.Rang, o.FirstJoin)
	if o.Dialed.IsZero() {
		secs("join_to_answer_s", o.FirstJoin, o.Answered)
	} else {
		secs("join_to_dial_s", o.FirstJoin, o.Dialed)
		secs("dial_to_accept_s", o.Dialed, o.Answered)
	}
	secs("talk_s", o.Answered, o.Ended)
	if r.answered() {
		e.Float64("wa_rx_max_gap_s", t.rxMaxGap.Seconds())
	}
	if t.holds > 0 {
		held := t.held
		if r.held() {
			held += o.Ended.Sub(r.heldAt)
		}
		e.Int("holds", t.holds).Float64("held_s", held.Seconds())
	}
	e.Int("lk_packets", t.lkPackets).Int("lk_lost", t.lkLost).Int("keepalive_errors", t.keepAliveErrors).
		Int("rejoins", t.rejoins)
	if p := t.tiles; p != (TileStats{}) {
		e.Int("tiles_opened", p.Opened).Int("tiles_most", p.Most).Int("tiles_failed", p.Failed).
			Int("tiles_lost", p.Lost).Int("tiles_no_ghost", p.NoGhost).Int("tiles_own_hides", t.hides).
			Int("tiles_cameras", p.Cameras).Int("tiles_cameras_waited", p.Waited)
	}
	v := t.video
	e.Bool("lk_camera_published", v.lkPublished).Bool("lk_camera_bound", v.lkBound)
	if v.frames > 0 {
		e.Int("video_frames", v.frames).Int("video_key_frames", v.keyFrames).
			Float64("video_max_gap_s", v.maxGap.Seconds()).Int("orientation", v.orientation).
			Int("video_states", v.states).Int("video_upgrades", v.upgrades).
			Int("lk_video_frames", v.lkFrames).Int("lk_video_dropped", v.lkDropped).
			Int("lk_sps_inserted", v.lkSPSInserted).Int("lk_keyframe_requests", v.lkRequests).
			Int("video_keyframe_requests", v.requests).Bool("lk_camera_subscribed", v.lkSubscribed)
	}
	if v.rotStarts > 0 || v.rotFailed { // a call that needed a turn
		e.Int("rotate_frames", v.rotFrames).Int("rotate_starts", v.rotStarts).Int("rotate_dropped", v.rotDropped)
		if v.rotFailed {
			e.Bool("rotate_failed", true)
		}
	}
	if mx, tx, vp8 := v.mx, v.tx, v.vp8; mx.Frames > 0 {
		e.Int("tx_video_frames", tx.Frames).Int("tx_video_taken", tx.Taken).Int("tx_video_errors", tx.Errors).
			Int("tx_video_dropped_before_answer", tx.DroppedBeforeAnswer).Int("tx_video_dropped_off", tx.DroppedOff).
			Int("tx_video_dropped_gated", tx.DroppedGated).Int("tx_video_dropped_voice", tx.DroppedVoice).
			Int("tx_video_dropped_wait_idr", tx.DroppedWaitIDR).Int("tx_video_dropped_queue", tx.DroppedQueue).
			Int("tx_video_dropped_sender", tx.DroppedSender).
			Int("tx_keyframe_requests", tx.KeyframeRequests).Int64("tx_keyframe_max_ms", tx.MaxKeyframeWait.Milliseconds()).
			Int("camera_on", tx.CameraOn).Int("camera_off", tx.CameraOff).
			Int("camera_upgrade_sent", tx.CameraUpgradeSent).Int("camera_upgrade_accepted", tx.CameraUpgradeAccepted).
			Int("camera_upgrade_declined", tx.CameraUpgradeDeclined).
			Int("mx_camera_frames", mx.Frames).Int("mx_camera_dropped", mx.Dropped).Int("mx_plis", mx.PLIs).
			Int("mx_camera_switches", v.switches).Str("mx_camera_size", fmt.Sprintf("%dx%d", mx.W, mx.H)).
			Int("transcode_frames", vp8.Frames).Int("transcode_starts", vp8.Starts).Int("transcode_dropped", vp8.Dropped).
			Int("transcode_idrs", vp8.IDRs).Int("transcode_idr_deferred", vp8.IDRDeferred).Int("transcode_idr_late", vp8.IDRLate)
		if vp8.Failed {
			e.Bool("transcode_failed", true)
		}
	}
	e.Msg("call over")
}

func (r *callState) answered() bool { return !r.out.Answered.IsZero() }

// end decides the result; the first decision wins.
func (r *callState) end(res Result, reason string, err error) {
	if r.out.Result != "" {
		return
	}
	r.out.Result, r.out.Reason, r.out.Err, r.out.Ended = res, reason, err, time.Now()
}

func (r *callState) fail(err error) { r.end(Failed, err.Error(), err) }

// join joins the Matrix call; on failure it decides the result and reports false.
func (r *callState) join() bool {
	r.out.Joining = time.Now()
	r.log.Info().Stringer("video_mode", r.o.Video).Msg("joining the Matrix call")
	call, err := r.room.JoinCall(r.ctx, r.o.Video)
	if err != nil {
		r.setupFailed(err)
		return false
	}
	r.call = call
	return true
}

// setupFailed decides the result of a failed JoinCall or ConnectMedia.
func (r *callState) setupFailed(err error) {
	var why NotRung
	switch {
	case r.ctx.Err() != nil:
		r.end(Interrupted, "interrupted", nil)
	case errors.As(err, &why):
		r.end(Missed, why.Error(), why)
	default:
		r.fail(fmt.Errorf("joining the Matrix call: %w", logid.MaskError(err)))
	}
}

// snapshot reads who is in the call now. The snapshot is newer than the events
// buffered while joining; callMember skips those.
func (r *callState) snapshot() {
	members, err := r.call.Present(r.ctx)
	if err != nil {
		r.log.Warn().Err(logid.MaskError(err)).Msg("reading who is in the call failed; waiting for joins")
	}
	for key, m := range members {
		if !r.notHuman(m.Sender) {
			r.members[key] = m
		}
	}
}

// notHuman reports whether user is none the call is for (MatrixCall.For): our call
// identity, one of the room's service members (e.g. the bridge bot, whose membership
// may be a pulse or stale) or, with callers, anyone else. Such a user neither joins,
// leaves nor declines.
func (r *callState) notHuman(user id.UserID) bool {
	return !r.call.For(user)
}

// start rings the room unless a human is already in the call, connects the media,
// then hands such a human to the direction's firstJoin. Ringing first saves the
// seconds LiveKit takes (cold: ~4 s on the test server); a human who joins meanwhile waits in
// events until the media is up. It reports whether the call goes on.
func (r *callState) start(events <-chan *event.Event) bool {
	n := r.inCall()
	if n == 0 {
		if r.ring(events); r.out.Result != "" {
			return false
		}
	} else {
		r.log.Info().Int("members", n).Msg("someone is already in the call: not ringing")
	}
	if err := r.call.ConnectMedia(r.ctx, r.o.Network.Codec); err != nil {
		r.setupFailed(err)
		return false
	}
	if n > 0 {
		r.dir.firstJoin(time.Now())
	}
	return r.out.Result == ""
}

// ring rings the room and starts the ring timeout. With RingFirst it decides the result if
// there is no ring, or if someone joined before it.
func (r *callState) ring(events <-chan *event.Event) {
	notification, err := r.call.Ring(r.ctx, r.o.RingTimeout)
	err = logid.MaskError(err)
	switch {
	case err != nil:
		r.log.Warn().Err(err).Msg("ringing the room failed")
		if r.ctx.Err() == nil { // not a shutdown
			r.out.RingErr = fmt.Errorf("ringing the room: %w", err)
		}
	case notification == "":
		r.out.RingErr = errors.New("nobody else in the room to ring")
	default:
		r.notification = notification
		if r.o.RingFirst {
			// A join before the ring is no answer: firstJoin sees no Rang yet. One after it, while
			// the response was late, is: it waits for the loop.
			r.catchUp(events, notification)
		}
		r.out.Rang = time.Now()
		r.log.Info().Stringer("event_id", notification).Msg("rang the room")
	}
	if r.o.RingFirst && notification == "" {
		r.setupFailed(RingFailed)
	}
	r.waitC = time.After(r.o.RingTimeout)
}

// answer marks the call as answered at now: the pre-answer timer stops, the max
// duration and the watchdog start.
func (r *callState) answer(now time.Time) {
	r.out.Answered, r.lastAudio = now, now
	r.waitC, r.maxC = nil, time.After(r.o.MaxDuration)
	r.presence(now) // lost while it rang?
}

// bridged runs once, when the call is answered and its legs are connected: the far side's
// people get their tiles (not while it rings, whoever is in it already), and OnAnswered is
// told.
func (r *callState) bridged() {
	connectPeople(r.far, r.call)
	if r.o.OnAnswered != nil {
		r.o.OnAnswered()
	}
}

// loop waits for the end (m3-plan §1 steps 5 and 6, m4-plan §1 step 4).
func (r *callState) loop(events <-chan *event.Event) {
	tick := time.NewTicker(r.o.StatsEvery)
	defer tick.Stop()
	bound := r.call.Bound() // nil once seen
	for r.out.Result == "" {
		select {
		case <-r.ctx.Done():
			r.end(Interrupted, "interrupted", nil)
		case <-r.farDone:
			r.accept()
			if r.answered() {
				r.end(Answered, r.o.Network.reason(r.far.EndReason()), nil)
			} else {
				r.dir.farEnded()
			}
		case <-r.call.Done():
			r.accept()
			if r.answered() {
				r.end(Answered, r.call.EndReason(), nil)
			} else {
				r.fail(errors.New(r.call.EndReason()))
			}
		case <-r.waitC:
			if r.accept(); !r.answered() {
				r.dir.timedOut()
			}
		case <-r.maxC:
			r.end(Answered, "max duration reached", nil)
		case <-r.holdC:
			r.recheck(events, true)
		case <-r.call.Changes():
			r.recheck(events, false)
			r.presence(time.Now())
		case <-r.accepted:
			r.accept()
		case <-r.ready:
			r.ready, r.out.Ready = nil, time.Now()
		case <-bound:
			bound, r.out.Bound = nil, time.Now()
			r.log.Info().Float64("after_s", r.out.Bound.Sub(r.out.Joining).Seconds()).Msg("our track is bound: audio can flow")
		case evt, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			r.accept() // a leave is a hangup or a lost connection then, no cancel
			r.event(evt, time.Now())
		case now := <-tick.C:
			s := r.stats(now)
			switch {
			case !r.answered():
			case r.resting():
				r.lastAudio = now
			default:
				r.watchdog(now, s.FarRx)
			}
		}
	}
}

// accept takes the callee's accept, if it is ready, and bridges the call. What ends a call
// that rings (either leg's end, your leave, the dial timeout) asks it first, as select picks
// any of the ready cases: the callee did accept, so the call counts as answered. No Connect
// and no OnAnswered if a leg has ended: the call is over, never bridged. Inbound has no
// accept channel.
func (r *callState) accept() {
	select {
	case <-r.accepted:
	default:
		return
	}
	r.accepted = nil
	now, over, how := time.Now(), r.ending(), ""
	if over {
		how = " as it ended"
	} else {
		Connect(r.far, r.call) // the callee's audio replaces the ringback
	}
	r.answer(now)
	r.log.Info().Float64("after_dial_s", now.Sub(r.out.Dialed).Seconds()).Msg("the callee accepted the " + r.o.Network.Name + " call" + how)
	if !over {
		r.bridged()
	}
}

// ending reports whether either leg's end is ready.
func (r *callState) ending() bool {
	select {
	case <-r.farDone:
	case <-r.call.Done():
	default:
		return false
	}
	return true
}

// Routed reports whether a call acts on evt, i.e. whether a router hands it to the
// call room's events channel: call memberships, room memberships, ring notifications (for
// our own, catchUp) and declines (of our ring; event checks which). It reads only the type
// and whether there is a state key, so it holds whether or not the event's type class is set.
func Routed(evt *event.Event) bool {
	switch evt.Type.Type {
	case rtc.CallMemberType, event.StateMember.Type:
		return evt.StateKey != nil
	case rtc.NotificationType, rtc.DeclineType:
		return evt.StateKey == nil
	}
	return false
}

// event handles one room event (what Routed lets through): others' call and room
// memberships, and declines of our ring. A decline after the first join (e.g. from
// another device of the joiner) changes nothing.
func (r *callState) event(evt *event.Event, now time.Time) {
	switch {
	case evt.StateKey != nil && evt.Type.Type == rtc.CallMemberType:
		if !r.notHuman(evt.Sender) {
			r.callMember(evt, now)
		}
	case evt.StateKey != nil && evt.Type.Type == event.StateMember.Type:
		r.roomMember(evt, now)
	case !r.notHuman(evt.Sender) && r.notification != "" && r.out.FirstJoin.IsZero() &&
		rtc.DeclinedNotification(evt) == r.notification:
		r.dir.declined(evt.Sender)
	}
}

// inCall counts the humans with an active membership.
func (r *callState) inCall() int {
	n := 0
	for _, m := range r.members {
		if m.Active {
			n++
		}
	}
	return n
}

// callMember applies a call.member event unless it is older than the one we know for
// its state key: events buffered while joining are older than Present's snapshot,
// which already has them, and replaying them would undo a newer state. One with the
// same timestamp is applied: re-applying the snapshot's own event changes nothing.
func (r *callState) callMember(evt *event.Event, now time.Time) {
	key := *evt.StateKey
	old, known := r.members[key]
	if known && evt.Timestamp < old.Timestamp {
		return
	}
	m := rtc.ReadMember(evt, now)
	m.Identity = cmp.Or(m.Identity, old.Identity) // a leave names no device
	r.members[key] = m
	switch {
	case m.Active && !old.Active:
		r.log.Info().Str("user", logid.Mask(string(evt.Sender))).Str("state_key", logid.Mask(key)).Msg("joined the Matrix call")
	case !m.Active && old.Active:
		r.lastLeft = key
		r.log.Info().Str("user", logid.Mask(string(evt.Sender))).Str("state_key", logid.Mask(key)).Msg("left the Matrix call")
	}
	r.membersChanged(now)
}

// roomMember drops the call memberships older than a user's leaving the room (also
// kicked or banned): their client can no longer clear them, and js-sdk ignores
// memberships of senders not joined (m3-verify §matrix-wire 3). For the same reason a
// PeopleTarget hears who joins and leaves: a ghost that left is not played any more.
// Our own identity's removal is not handled: the room does not hear us then, and the call
// goes on until someone ends it. An answered call whose last human leaves the room ends at
// once, also one held for that human (hold.go): that is no lost connection.
func (r *callState) roomMember(evt *event.Event, now time.Time) {
	// Raw, not AsMember: the appservice's state store keeps the parsed content and changes it
	// when a ghost joins or leaves.
	user, joined := id.UserID(*evt.StateKey), evt.Content.Raw["membership"] == string(event.MembershipJoin)
	if people, ok := r.call.(PeopleTarget); ok {
		people.RoomMember(user, joined)
	}
	if joined || r.notHuman(user) {
		return
	}
	last := r.members[r.lastLeft]
	gone := r.held() && last.Sender == user && last.Timestamp < evt.Timestamp
	for key, m := range r.members {
		if m.Sender == user && m.Active && m.Timestamp < evt.Timestamp {
			m.Active = false
			r.members[key] = m
			gone = true
			r.log.Info().Str("user", logid.Mask(string(user))).Str("state_key", logid.Mask(key)).Msg("left the room: dropped from the Matrix call")
		}
	}
	if gone && r.answered() && r.inCall() == 0 {
		r.hungUp()
		return
	}
	r.membersChanged(now)
}

// membersChanged hands the first human in the call to the direction, and once the last one
// has left ends or holds the answered call (hold.go), or ends the unanswered one
// (outbound, while WhatsApp rings) as caller gone. Inbound never reaches the last case: its
// result is set whenever it joined without an answer.
func (r *callState) membersChanged(now time.Time) {
	switch n := r.inCall(); {
	case r.out.FirstJoin.IsZero() && n > 0:
		r.dir.firstJoin(now)
	case n > 0:
		r.release(now)
		r.presence(now)
	case r.answered():
		r.nobodyLeft(now)
	case !r.out.FirstJoin.IsZero():
		r.end(CallerGone, reasonEveryoneLeft, nil)
	}
}

// watchdog hangs up when WhatsApp stops delivering audio (meowcaller's silent-inbound
// bugs; design §5): a warning at SilenceWarn, the end at NoMediaTimeout, or at the far
// leg's own limits (FarSilence).
func (r *callState) watchdog(now time.Time, rx media.RingStats) {
	if rx.In > 0 {
		r.lastAudio = now
		return
	}
	silent := now.Sub(r.lastAudio)
	r.totals.rxMaxGap = max(r.totals.rxMaxGap, silent)
	warn, noMedia := r.o.SilenceWarn, r.o.NoMediaTimeout
	if far, ok := r.far.(FarSilence); ok {
		w, n := far.SilenceLimits()
		warn, noMedia = cmp.Or(w, warn), cmp.Or(n, noMedia)
	}
	switch {
	case silent >= noMedia:
		r.end(Answered, fmt.Sprintf("watchdog: no %s audio for %s", r.o.Network.Name, noMedia), nil)
	case silent >= warn && !r.warned:
		r.warned = true
		r.log.Warn().Float64("for_s", silent.Seconds()).Msg("no inbound audio from " + r.o.Network.Name)
	}
}

// stats takes both legs' interval counters, adds them to the totals and hands them to
// OnStats.
func (r *callState) stats(now time.Time) Stats {
	var s Stats
	if r.far != nil {
		s.FarRx, s.FarTx = r.far.Stats()
	}
	if r.farVideo != nil {
		s.FarVideo, s.FarVideoTx = r.farVideo.VideoStats()
	}
	if r.call != nil {
		s.Matrix = r.call.Stats()
		r.firstSound(s.Matrix.FirstSound)
	}
	for _, t := range s.Matrix.LK.Tracks {
		r.totals.lkPackets += t.Packets
		r.totals.lkLost += t.Lost
	}
	r.totals.keepAliveErrors += s.Matrix.Membership.RestartErrors
	r.totals.rejoins += s.Matrix.Membership.Rejoins
	r.totals.tiles.Add(s.Matrix.Tiles)
	r.totals.hides += s.Matrix.Hides
	r.totals.video.add(s)
	if r.o.OnStats != nil {
		r.o.OnStats(now, s)
	}
	return s
}

// firstSound logs once when the far side's first sound went into our Matrix track: with the
// far leg's own lines it shows on which side of the bridge a call's start went missing.
func (r *callState) firstSound(at time.Time) {
	if r.sounded || !r.answered() || at.IsZero() {
		return
	}
	r.sounded = true
	r.log.Info().Float64("after_answer_s", at.Sub(r.out.Answered).Seconds()).Float64("after_join_s", at.Sub(r.out.FirstJoin).Seconds()).
		Bool("track_bound", !r.out.Bound.IsZero() && r.out.Bound.Before(at)).
		Msg("first sound from " + r.o.Network.Name + " written to our Matrix track")
}

// teardown ends what the result says must end: an answered WhatsApp leg is hung up,
// an unanswered one is the direction's business (leave). The Matrix call is always
// hung up, also after LiveKit disconnected by itself, so the membership is left.
func (r *callState) teardown() {
	reason := r.out.Reason
	r.guarded(func() {
		switch {
		case r.far == nil:
		case !r.answered():
			r.dir.leave(reason)
		default:
			r.hangupFar(reason)
		}
	})
	if r.o.BeforeLeave != nil {
		r.guarded(func() { r.goesOn = r.o.BeforeLeave(r.out) })
	}
	if r.call != nil {
		r.guarded(func() { r.call.Hangup(reason) })
	}
	r.guarded(func() { r.stats(time.Now()) })
}

// hangupFar hangs up the far leg unless it has ended already.
func (r *callState) hangupFar(reason string) {
	select {
	case <-r.far.Done():
	default:
		r.far.Hangup(reason)
	}
}

// notice posts a notice, best effort. A failure logs the notice's kind, never its
// text: that names the WhatsApp side (m5-plan §10).
func (r *callState) notice(ctx context.Context, kind, text string) {
	ctx, cancel := context.WithTimeout(ctx, noticeTimeout)
	defer cancel()
	if err := r.room.Notice(ctx, text); err != nil {
		r.log.Warn().Err(logid.MaskError(err)).Str("notice", kind).Msg("posting the notice failed")
	}
}

// minSec formats d as m:ss.
func minSec(d time.Duration) string {
	d = d.Round(time.Second)
	return fmt.Sprintf("%d:%02d", d/time.Minute, d%time.Minute/time.Second)
}
