package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/internal/mxbot"
	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// resolveTimeout bounds the WhatsApp lookup of a !call number.
const resolveTimeout = 15 * time.Second

// loginDefaults are the Matrix login flags' names and defaults of lk-test and run.
var loginDefaults = mxbot.Defaults{Session: "matrix-session.json", Device: "WARTCBRIDGE"}

func runRun(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: rtc-bridge run [flags] '!room:server'")
		fs.PrintDefaults()
	}
	db := fs.String("db", "wa-session.db", "whatsmeow session store (sqlite); created and paired via QR on first run")
	var login mxbot.LoginFlags
	login.Register(fs, loginDefaults)
	holdPause := fs.Bool("hold-pause-media", true, "send WhatsApp no media while the connection of the Matrix user in a call is lost; "+
		"false: send silence")
	ringTimeout := fs.Duration("ring-timeout", bridge.MaxRingTimeout, fmt.Sprintf(
		"how long the room rings before the bot leaves: an incoming WhatsApp call keeps ringing, a !call is not "+
			"dialled; at most %v", bridge.MaxRingTimeout))
	maxDur := fs.Duration("max-duration", bridge.MaxCallDuration, fmt.Sprintf(
		"hang up an answered call after this long; at most %v", bridge.MaxCallDuration))
	logLevel := fs.String("log-level", "info", "log level (trace, debug, info, warn, error)")
	waLevel := fs.String("wa-log-level", "warn", "log level for whatsmeow itself")
	lkLevel := fs.String("lk-log-level", "warn", "log level for the LiveKit SDK and pion")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return 2
	}
	log, err := newLogger(*logLevel)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	waLvl, err := zerolog.ParseLevel(*waLevel)
	if err != nil {
		log.Error().Err(err).Msg("bad -wa-log-level")
		return 2
	}
	lkLvl, err := zerolog.ParseLevel(*lkLevel)
	if err != nil {
		log.Error().Err(err).Msg("bad -lk-log-level")
		return 2
	}
	room, err := login.Check(fs.Arg(0))
	if err != nil {
		log.Error().Err(err).Msg("bad arguments")
		return 2
	}
	if *ringTimeout <= 0 || *ringTimeout > bridge.MaxRingTimeout {
		log.Error().Dur("ring_timeout", *ringTimeout).Msgf("-ring-timeout must be more than 0 and at most %v", bridge.MaxRingTimeout)
		return 2
	}
	if *maxDur <= 0 || *maxDur > bridge.MaxCallDuration {
		log.Error().Dur("max_duration", *maxDur).Msgf("-max-duration must be more than 0 and at most %v", bridge.MaxCallDuration)
		return 2
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(sigCtx, stop) // a second Ctrl+C kills a hanging teardown
	// ctx also ends when /sync fails for good: that ends the active call like SIGTERM.
	ctx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	cli, err := mxbot.Login(ctx, login, mxbot.PasswordFromEnvOrTTY(login.User), log)
	if err != nil {
		log.Error().Err(err).Msg("matrix login failed")
		return 1
	}
	lk.SetSDKLogger(log.Level(lkLvl))
	mx, err := bridge.NewMatrix(ctx, cli, room, &http.Client{}, log)
	if err != nil {
		log.Error().Err(err).Msg("room not usable for a call")
		return 1
	}

	// The gate admits one call at a time, an incoming offer or a !call; the main loop
	// releases it after the call. Offers and commands each wait in a channel of one,
	// so with the gate closed behind them the sends never block.
	var gate bridge.Gate
	offers := make(chan admitted, 1)
	commands := make(chan dialCommand, 1)
	notice := mxbot.Notifier(mx, log)
	rt := (&router{self: cli.UserID, gate: &gate, commands: commands, notice: notice, log: log}).
		route(room, mxbot.LegacyRejecter(cli, log))
	syncErr := make(chan error, 1)
	if err := mxbot.StartSync(ctx, cli, rt.Router, func(err error) { syncErr <- err; cancel() }); err != nil {
		log.Error().Err(err).Msg("cannot sync with this client")
		return 1
	}
	// exit reports a fatal /sync end, which overrides code.
	exit := func(code int) int {
		select {
		case err := <-syncErr:
			mxbot.LogSyncFatal(log, err, login.Session)
			return 1
		default:
			return code
		}
	}

	sess, err := openWhatsApp(ctx, *db, log, waLvl)
	if err != nil {
		log.Error().Err(err).Msg("whatsapp login failed")
		return exit(1)
	}
	defer sess.WA.Disconnect()

	// The offer callback runs on whatsmeow's dispatcher: it only filters, wires the
	// leg (before any answer, so nothing is missed) and hands it over.
	sess.OnIncomingCall(func(o wa.Offer) {
		if !o.Group.IsEmpty() {
			log.Info().Str("call_id", o.Call.ID()).Msg("ignoring group call offer: run bridges 1:1 calls only")
			return
		}
		newLeg := func(clog zerolog.Logger) *wa.Leg { return sess.NewLeg(o.Call, wa.DefaultRing, clog) }
		if a, ok := admitOffer(&gate, o.Call, o.At, newLeg, log); ok {
			offers <- a
		}
	})
	rt.ready.Store(true) // the main loop starts below; commands holds one until then
	log.Info().Str("room", string(room)).Msgf("ready: call +%s on WhatsApp (voice or video call), or type "+
		"\"!call +<number>\" in the room to call out; Ctrl+C to quit", sess.WA.Store.GetJID().User)

	c := callConfig{sess: sess, room: mx, router: rt.Router, notice: notice, log: log, ringTimeout: *ringTimeout, maxDur: *maxDur,
		noHoldPause: !*holdPause}
	for {
		select {
		case <-ctx.Done():
			log.Info().Msg("shutting down")
			return exit(0)
		case a := <-offers:
			c.run(ctx, a)
			gate.Release()
		case cmd := <-commands:
			c.dial(ctx, cmd)
			gate.Release()
		}
	}
}

// offered is what the offer callback reads of a *meowcaller.Call (the tests fake it).
type offered interface {
	ID() string
	Peer() types.JID
	IsVideo() bool
}

// admitOffer is the offer callback's decision: the admitted call for call, offered at
// offeredAt, its leg wired by newLeg with the call's logger; false while gate is closed.
func admitOffer(gate *bridge.Gate, call offered, offeredAt time.Time, newLeg func(zerolog.Logger) *wa.Leg,
	log zerolog.Logger) (admitted, bool) {
	clog := log.With().Str("call_id", call.ID()).Str("peer", call.Peer().String()).Logger()
	if ok, why := gate.Admit(); !ok {
		clog.Info().Str("why", why).Msg("ignoring call offer; it keeps ringing on the phones")
		return admitted{}, false
	}
	clog.Info().Time("offered_at", offeredAt).Bool("video", call.IsVideo()).Msg("incoming call")
	return admitted{leg: newLeg(clog), peer: call.Peer(), video: bridge.IncomingVideo(call.IsVideo()),
		received: time.Now(), log: clog}, true
}

// admitted is a call the gate let through: an incoming offer, wired but not answered,
// or a !call whose number was found on WhatsApp.
type admitted struct {
	leg    *wa.Leg   // the incoming call; nil for an outgoing one, dialled by RunOutbound
	peer   types.JID // the caller, or the callee to dial
	number string    // outgoing: the number as dialled, for the label if the store has none
	// video is the call's mode (m6-plan D12): bridge.IncomingVideo of an offer, the zero
	// value for a !call (a WhatsApp voice call: a message has no intent, m7-plan D32). The
	// PoC has no call setting (D21).
	video    bridge.VideoMode
	received time.Time // when the offer or the command reached us
	log      zerolog.Logger
}

// dialCommand is a valid !call, admitted by the gate.
type dialCommand struct {
	number   string // E.164
	received time.Time
	event    id.EventID
}

// callConfig is what every call of a run shares.
type callConfig struct {
	sess        *wa.Session
	room        bridge.MatrixRoom
	router      *mxbot.Router
	notice      func(text string) // posts in the room, best effort
	log         zerolog.Logger
	ringTimeout time.Duration
	noHoldPause bool
	maxDur      time.Duration
}

// dial looks up a !call's number on WhatsApp and runs the call. A number that is not
// on WhatsApp, a failed lookup or a shutdown during it only gets a notice: no call, no
// verdict.
func (c callConfig) dial(ctx context.Context, cmd dialCommand) {
	log := c.log.With().Str("number", cmd.number).Stringer("event_id", cmd.event).Logger()
	log.Info().Msg("!call: looking the number up on WhatsApp")
	rctx, cancel := context.WithTimeout(ctx, resolveTimeout)
	jid, err := c.sess.Resolve(rctx, cmd.number)
	cancel()
	switch {
	case errors.Is(err, wa.ErrNotOnWhatsApp):
		log.Info().Msg("not on WhatsApp: not calling")
		c.notice(err.Error())
		return
	case err != nil && ctx.Err() != nil: // shutdown, not a failed lookup (rctx's own timeout is one)
		log.Info().Msg("interrupted during the WhatsApp lookup: not calling")
		c.notice(fmt.Sprintf("Call to %s cancelled", cmd.number))
		return
	case err != nil:
		log.Warn().Err(err).Msg("WhatsApp lookup failed: not calling")
		c.notice(fmt.Sprintf("Call to %s failed: %v", cmd.number, err))
		return
	}
	c.run(ctx, admitted{peer: jid, number: cmd.number, received: cmd.received,
		log: log.With().Str("peer", jid.String()).Logger()})
}

// run runs one call, either direction, to its end and prints its verdict. The call's
// event channel is the router's active one before the call joins, so nothing sent
// meanwhile is lost.
func (c callConfig) run(ctx context.Context, a admitted) {
	events := make(chan *event.Event, mxbot.EventBuffer)
	c.router.SetActive(events)
	defer c.router.SetActive(nil)

	k := incoming
	if a.leg == nil {
		k = outgoing
	}
	peer := c.sess.Label(ctx, a.peer, a.number)
	a.log.Info().Str(k.peer, peer).Msg("bridging the call into the room")

	st := &runStats{}
	waLog, mxLog := a.log.With().Str("leg", "whatsapp").Logger(), a.log.With().Str("leg", "matrix").Logger()
	o := bridge.CallOptions{
		Peer:        peer,
		RingTimeout: c.ringTimeout,
		NoHoldPause: c.noHoldPause,
		MaxDuration: c.maxDur,
		Video:       a.video,
		Log:         a.log,
		OnStats: func(now time.Time, s bridge.Stats) {
			logInterval(waLog, s.FarRx, s.FarTx)
			mxbot.LogLKInterval(mxLog, s.Matrix.LK, s.Matrix.Membership,
				func(t lk.RemoteTrack) media.RingStats { return s.Matrix.Rings[t] })
			logVideoInterval(a.log, s)
			st.add(now, s)
		},
	}
	var out bridge.Outcome
	if a.leg != nil {
		out = bridge.RunInbound(ctx, a.leg, c.room, events, o)
	} else {
		out = bridge.RunOutbound(ctx, func(ctx context.Context, video bool) (bridge.OutboundLeg, error) {
			leg, err := c.sess.Dial(ctx, a.peer, video, a.log)
			if err != nil {
				return nil, err // not leg: a typed nil would read as a leg
			}
			return leg, nil
		}, c.room, events, o)
	}
	st.verdict(out, peer, a.received, k).Print(os.Stdout, k.title(out), confirmText(out, k, st.hasVideo()))
}

// logVideoInterval logs one interval of the call's video, if there was any (a voice call
// with no camera on logs none): WhatsApp's frames, those the rotate stage turned and our
// camera track's; the Matrix camera's, those the VP8 stage made and what WhatsApp took.
func logVideoInterval(log zerolog.Logger, s bridge.Stats) {
	wa, cam, mx, tx := s.FarVideo, s.Matrix.LK.OurCamera, s.Matrix.LK.RemoteCameras, s.FarVideoTx
	dropped := cam.Dropped()
	if wa.Frames == 0 && cam.Frames == 0 && dropped == 0 && mx.Frames == 0 && tx.Frames == 0 {
		return
	}
	log.Info().Int("rx_frames", wa.Frames).Int("rx_kbit", wa.Bytes*8/1000).Int("rx_key_frames", wa.KeyFrames).
		Int("rotated", s.Matrix.Rotate.Frames).Int("lk_frames", cam.Frames).Int("lk_dropped", dropped).
		Int("lk_keyframe_requests", cam.KeyframeRequests).Bool("lk_muted", cam.Muted).
		Int("mx_frames", mx.Frames).Int("transcoded", s.Matrix.Transcode.Frames).Int("tx_frames", tx.Frames).
		Int("tx_taken", tx.Taken).Msg("video")
}

// router is mxbot's router of the call room with the !call hook: it turns !call
// messages into commands for the main loop. The hook runs on the sync goroutine, so it
// never blocks and never panics (mautrix would end sync).
type router struct {
	*mxbot.Router
	self     id.UserID          // the bot: its own messages are never commands
	gate     *bridge.Gate       // taken here for a !call, as the offer callback does for an offer
	commands chan<- dialCommand // admitted !calls; holds one
	notice   func(text string)  // posts in the room; runs on its own goroutine
	log      zerolog.Logger
	ready    atomic.Bool // set once WhatsApp is connected and the main loop is about to take commands
}

// route gives r its mxbot.Router for room, with reject for legacy invites and
// r.command for the room's other messages, and returns r.
func (r *router) route(room id.RoomID, reject func(evt *event.Event)) *router {
	r.Router = &mxbot.Router{Room: room, Reject: reject, OnMessage: r.command, Log: r.log}
	return r
}

// command handles a possible !call (m4-plan §1 steps 1-2): only plain text from
// someone other than the bot, not an edit, and only its body (replies and thread
// messages count; mxbot.CommandText). Other messages are ignored; an invalid number gets the usage, a
// command before WhatsApp is connected a "not connected" notice (it would be dialled
// minutes later), one while a call is active the busy notice. The room's auth rules already make
// the sender a member.
func (r *router) command(evt *event.Event) {
	body, ok := mxbot.CommandText(evt, r.self)
	if !ok {
		return
	}
	number, isCall, err := parseCall(body)
	switch {
	case !isCall:
		return
	case err != nil:
		r.log.Info().Stringer("sender", evt.Sender).Stringer("event_id", evt.ID).Err(err).Msg("!call: invalid number")
		go r.notice(callUsage)
		return
	}
	log := r.log.With().Stringer("sender", evt.Sender).Stringer("event_id", evt.ID).Str("number", number).Logger()
	if !r.ready.Load() { // /sync runs while WhatsApp still connects (or waits for the QR scan)
		log.Info().Msg("!call refused: not connected to WhatsApp yet")
		go r.notice("Not connected to WhatsApp yet: try again in a moment")
		return
	}
	if ok, why := r.gate.Admit(); !ok {
		log.Info().Str("why", why).Msg("!call refused: a call is active")
		go r.notice("A call is already active")
		return
	}
	select {
	case r.commands <- dialCommand{number: number, received: time.Now(), event: evt.ID}:
		log.Info().Msg("!call")
	default: // cannot happen: the gate admits one
		r.gate.Release()
		log.Warn().Msg("!call dropped: the main loop is not taking commands")
	}
}
