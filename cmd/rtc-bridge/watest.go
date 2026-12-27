package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// wa-test watchdog (design §5 values; the M3 state machine will own these).
const (
	noAudioWarn   = 10 * time.Second
	noAudioHangup = 30 * time.Second
)

func runWATest(args []string) int {
	fs := flag.NewFlagSet("wa-test", flag.ContinueOnError)
	db := fs.String("db", "wa-session.db", "whatsmeow session store (sqlite); created and paired via QR on first run")
	dial := fs.String("dial", "", "M4a: call this number ("+numberUsage+") instead of waiting for a call")
	from := fs.String("from", "", "answer only a voice call from this caller ("+numberUsage+", or a JID such as <digits>@lid); "+
		"required unless -dial: calls from anyone else, and video calls, are left alone")
	record := fs.String("record", "", `WAV file for the peer's audio (default "rx-delay<answer-delay>.wav", with -dial "rx-dial.wav")`)
	play := fs.String("play", "", "16 kHz 16-bit WAV played to the peer in a loop (default: built-in beeps 440/660/880 Hz every 2 s)")
	delay := fs.Duration("answer-delay", 0, "wait this long before answering; 0 answers inside the offer callback (8s reproduces meowcaller #43/#49); not with -dial")
	maxDur := fs.Duration("max-duration", 90*time.Second, "hang up after this long")
	logLevel := fs.String("log-level", "info", "log level (trace, debug, info, warn, error)")
	waLevel := fs.String("wa-log-level", "warn", "log level for whatsmeow itself")
	presenceFlag := fs.String("presence", "available", "presence sent once connected: available, unavailable or none (m5-plan S1)")
	video := fs.Bool("video", false, "video probe (docs/video-probe.md): answer a voice or video call from -from and accept a switch "+
		"to video, or with -dial place a video call; record the peer's video and send a test clip")
	recordVideo := fs.String("record-video", "", `with -video: raw H.264 file for the peer's video (default "rx-video.h264", with -dial "rx-dial-video.h264")`)
	playVideo := fs.String("play-video", "", `with -video: raw Annex-B H.264 file sent to the peer in a loop (default: a built-in test pattern; "none": no video)`)
	videoFPS := fs.Int("video-fps", testVideoFPS, "with -video: frame rate of -play-video's file")
	requestKeyframe := fs.Duration("request-keyframe", 0, "with -video: ask the phone for a key frame this often (e.g. 5s) and log "+
		"how long the next IDR took; 0 = never")
	startVideo := fs.Duration("start-video", 0, "with -video and a clip, on a voice call we answer: turn our camera on this long "+
		"after the media start, so the leg asks the phone to switch to video (state 11, m7-plan D31); 0 = never")
	cameraToggle := fs.Duration("camera-toggle", 0, "with -video and a clip: turn our camera off (state 6) this long after the media "+
		"start, on (state 1) as long after that, and so on; with -start-video off once this long after it came on, and nothing more; 0 = never")
	dialGroup := fs.String("dial-group", "", "M8 (m8-plan S2): call the WhatsApp group of this account whose subject is exactly this, "+
		"a voice call (a 1:1 call if it has one other member), instead of waiting for a call; nothing printed names the group; "+
		"each person heard gets a line in the result and a WAV beside -record's (…-p1.wav, …)")
	answerGroup := fs.String("answer-group", "", "M8 (D76): wait for a voice call that someone starts in the WhatsApp group of this "+
		"account whose subject is exactly this, and answer it after -answer-delay; every other call is left alone; "+
		"the result and the WAVs are -dial-group's")
	decline := fs.Bool("decline", false, "with -answer-group: decline the call after -answer-delay instead of answering it, as the bridge does: "+
		"the call goes on for the others, the ring ends on every device of this account")
	pauseMedia := fs.String("pause-media", "", "once the call is up, send the phone nothing at all for each of these durations in turn "+
		"(e.g. 10s,25s,40s), with 15 s of the normal audio around each, to see when it shows \"Reconnecting\" and whether it "+
		"hangs up; without -max-duration the call lasts as long as they need")
	watch := fs.Bool("watch", false, "M8 (m8-plan S0c): only watch: log every call stanza and call-log record this device receives, "+
		"masked, on stdout, until Ctrl+C; no meowcaller, so it answers and sends nothing for a call")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *watch {
		if err := strayWatchFlags(fs); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
	}
	if !*video {
		var stray []string
		fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "record-video", "play-video", "video-fps", "request-keyframe", "start-video", "camera-toggle":
				stray = append(stray, "-"+f.Name)
			}
		})
		if len(stray) > 0 {
			fmt.Fprintf(os.Stderr, "%s only apply with -video\n", strings.Join(stray, ", "))
			return 2
		}
	}
	if *answerGroup == "" {
		stray := false
		fs.Visit(func(f *flag.Flag) { stray = stray || f.Name == "decline" })
		if stray {
			fmt.Fprintln(os.Stderr, "-decline only applies with -answer-group")
			return 2
		}
	}
	var pauses *mediaPauses
	if *pauseMedia != "" {
		var err error
		if pauses, err = parsePauses(*pauseMedia, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		set := false
		fs.Visit(func(f *flag.Flag) { set = set || f.Name == "max-duration" })
		if !set {
			*maxDur = pauses.length()
		} else if *maxDur < pauses.length() {
			fmt.Fprintf(os.Stderr, "-pause-media %s needs -max-duration %s or more\n", *pauseMedia, pauses.length())
			return 2
		}
	}
	presence, err := parsePresence(*presenceFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "-presence: %v\n", err)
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *watch {
		return watchCalls(ctx, *db, presence, log, waLvl)
	}
	if *requestKeyframe < 0 {
		fmt.Fprintln(os.Stderr, "-request-keyframe must not be negative")
		return 2
	}
	if err := checkControlFlags(*startVideo, *cameraToggle, *dial != "", *playVideo); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var number, callerNumber string
	var caller types.JID
	switch {
	case *answerGroup != "" && (*dialGroup != "" || *dial != "" || *from != "" || *video):
		fmt.Fprintln(os.Stderr, "-answer-group takes none of -dial-group, -dial, -from, -video (it answers a voice call)")
		return 2
	case *answerGroup != "":
	case *dialGroup != "" && (*dial != "" || *from != "" || *delay != 0 || *video):
		fmt.Fprintln(os.Stderr, "-dial-group takes none of -dial, -from, -answer-delay, -video (it places a voice call)")
		return 2
	case *dialGroup != "":
	case *dial != "" && *delay != 0:
		fmt.Fprintln(os.Stderr, "-answer-delay does not apply to -dial")
		return 2
	case *dial != "" && *from != "":
		fmt.Fprintln(os.Stderr, "-from does not apply to -dial")
		return 2
	case *dial != "":
		if number, err = normalizeNumber(*dial); err != nil {
			fmt.Fprintf(os.Stderr, "-dial %q: %v\n", *dial, err)
			return 2
		}
	case *from == "":
		fmt.Fprintln(os.Stderr, "-from is required: wa-test answers a call from this caller only "+
			"(the linked account may be your main one, and its contacts' calls reach it too)")
		return 2
	default:
		if callerNumber, caller, err = parseCaller(*from); err != nil {
			fmt.Fprintf(os.Stderr, "-from %q: %v\n", *from, err)
			return 2
		}
	}
	if *record == "" {
		*record = fmt.Sprintf("rx-delay%s.wav", *delay)
		switch {
		case number != "":
			*record = "rx-dial.wav"
		case *dialGroup != "":
			*record = "rx-dial-group.wav"
		case *answerGroup != "":
			*record = "rx-answer-group.wav"
		}
	}
	if *recordVideo == "" {
		*recordVideo = "rx-video.h264"
		if number != "" {
			*recordVideo = "rx-dial-video.h264"
		}
	}
	tx := media.TestBeeps()
	if *play != "" {
		if tx, err = media.ReadWAVFile(*play); err != nil {
			log.Error().Err(err).Str("path", *play).Msg("cannot read -play file")
			return 2
		}
	}
	var vp *videoProbe
	if *video {
		if vp, err = newVideoProbe(*recordVideo, *playVideo, *videoFPS, os.ReadFile, log); err != nil {
			log.Error().Err(err).Msg("cannot set up the video probe")
			return 2
		}
		defer vp.close()
		vp.requestEvery = *requestKeyframe
		vp.startVideo, vp.toggle = *startVideo, *cameraToggle
	}

	sess, err := openSession(ctx, *db, log, waLvl)
	if err != nil {
		log.Error().Err(err).Msg("whatsapp login failed")
		return 1
	}
	// Every device's offers and accepts, at the default level: S1 reads them.
	sess.SetSignallingLevel(zerolog.InfoLevel)
	if err := connectWhatsApp(ctx, sess.WA, presence, log); err != nil {
		sess.WA.Disconnect()
		log.Error().Err(err).Msg("whatsapp login failed")
		return 1
	}
	defer sess.WA.Disconnect()

	var c testedCall
	var code int
	switch {
	case *answerGroup != "":
		a := groupAnswer{subject: *answerGroup, delay: *delay, decline: *decline}
		c, code = a.call(ctx, sess, *record, log)
	case *dialGroup != "":
		c, code = dialGroupCall(ctx, sess, *dialGroup, *record, log)
	case number != "":
		c, code = dialCall(ctx, sess, number, vp, log)
	default:
		if callerNumber != "" {
			if caller, err = sess.Resolve(ctx, callerNumber); err != nil {
				log.Error().Err(err).Msg("cannot resolve -from")
				return 1
			}
		}
		c, code = answerCall(ctx, sess, caller, *delay, vp, log)
	}
	if c.leg == nil {
		return code
	}
	c.pauses = pauses
	return c.test(ctx, log, tx, *record, *play, *maxDur)
}

// testedCall is a WhatsApp call in progress that wa-test bridges to its test audio:
// one we answered (M1) or one the callee accepted (M4a, -dial).
type testedCall struct {
	leg      *wa.Leg
	answered time.Time     // our answer, or the callee's accept
	title    string        // of the verdict block
	info     probe.Verdict // direction-specific lines before the M1 checks
	video    *videoProbe   // wa-test -video; nil for a voice test
	group    *groupWatch   // wa-test -dial-group and -answer-group; nil otherwise
	voices   *voices       // with group: the table per person
	invite   *groupInvite  // wa-test -answer-group; nil otherwise
	pauses   *mediaPauses  // wa-test -pause-media; nil otherwise
}

// answerCall waits for one incoming voice call from caller and answers it, after delay if
// not 0; with vp (wa-test -video) a video call too, with the probe attached. Offers
// from anyone else and video offers without vp are logged by ID and left alone: not
// answered, not rejected (meowcaller may have preaccepted them; they ring on). A nil leg
// means the run is over, with exit code code.
func answerCall(ctx context.Context, sess *wa.Session, caller types.JID, delay time.Duration, vp *videoProbe, log zerolog.Logger) (c testedCall, code int) {
	// One call per run. The offer callback runs on whatsmeow's dispatcher: it only
	// wires the leg (and answers, for delay 0) and hands over.
	type offered struct {
		leg *wa.Leg
		err error // answer error, for delay 0
	}
	legs := make(chan offered, 1)
	var taken sync.Once
	sess.OnIncomingCall(func(of wa.Offer) {
		call := of.Call
		bctx := sess.WA.BackgroundEventCtx
		clog := log.With().Str("call_id", call.ID()).Str("peer", sess.LogJID(bctx, call.Peer())).Logger()
		lid := func(j types.JID) types.JID { return sess.LID(bctx, j) }
		if why := leftAlone(!of.Group.IsEmpty(), call.Peer(), caller, call.IsVideo(), vp != nil, lid); why != "" {
			clog.Info().Bool("video", call.IsVideo()).Msg(why)
			return
		}
		first := false
		taken.Do(func() { first = true })
		if !first {
			clog.Warn().Msg("another call is already being tested; ignoring this one")
			return
		}
		clog.Info().Time("offered_at", of.At).Msg("incoming call")
		o := offered{leg: sess.NewLeg(call, wa.DefaultRing, clog)}
		if vp != nil {
			vp.attach(o.leg, call.IsVideo())
		}
		if delay == 0 {
			if o.err = o.leg.Answer(); o.err == nil {
				clog.Info().Msg("answered immediately (inside the offer callback)")
			}
		}
		legs <- o
	})
	kind := "voice call"
	if vp != nil {
		kind = "video call, or a voice call and then switch your camera on"
	}
	log.Info().Str("number", "+"+sess.WA.Store.GetJID().User).Str("from", sess.LogJID(ctx, caller)).Dur("answer_delay", delay).
		Msgf("waiting for a call: call this number from -from's WhatsApp (%s), Ctrl+C to quit", kind)

	var leg *wa.Leg
	select {
	case o := <-legs:
		leg = o.leg
		if o.err != nil {
			log.Error().Err(o.err).Msg("answer failed")
			leg.Hangup("answer failed")
			return c, 1
		}
	case <-ctx.Done():
		log.Info().Msg("interrupted before any call")
		return c, 1
	}
	if delay > 0 {
		log.Info().Dur("answer_delay", delay).Msg("letting it ring before answering")
		select {
		case <-time.After(delay):
		case <-leg.Done():
			log.Error().Str("reason", leg.EndReason()).Msg("call ended before we answered")
			return c, 1
		case <-ctx.Done():
			leg.Hangup("interrupted")
			return c, 1
		}
		if err := leg.Answer(); err != nil {
			log.Error().Err(err).Msg("answer failed")
			leg.Hangup("answer failed")
			return c, 1
		}
		log.Info().Msg("answered")
	}
	title := fmt.Sprintf("M1 wa-test result (answer-delay %s)", delay)
	if vp != nil {
		title = "wa-test -video result"
	}
	return testedCall{leg: leg, answered: time.Now(), title: title, video: vp}, 0
}

// parseCaller reads wa-test -from: a phone number, normalised as -dial's (number, which
// Resolve turns into the account's JID), or a user's JID (jid, without its device).
func parseCaller(s string) (number string, jid types.JID, err error) {
	if !strings.Contains(s, "@") {
		number, err = normalizeNumber(s)
		return number, types.EmptyJID, err
	}
	if jid, err = types.ParseJID(strings.TrimSpace(s)); err != nil {
		return "", types.EmptyJID, err
	}
	if jid = jid.ToNonAD(); jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
		return "", types.EmptyJID, fmt.Errorf("not a user's JID (<digits>@%s or <digits>@%s)", types.DefaultUserServer, types.HiddenUserServer)
	}
	return "", jid, nil
}

// leftAlone is why answerCall leaves an offer from peer alone, "" if it answers it: a
// 1:1 voice call from caller's account (sameAccount), or a video call if videoOK.
func leftAlone(group bool, peer, caller types.JID, video, videoOK bool, lid func(types.JID) types.JID) string {
	switch {
	case group:
		return "group call: leaving it alone (-answer-group answers those)"
	case !sameAccount(peer, caller, lid):
		return "call from someone other than -from: leaving it alone"
	case video && !videoOK:
		return "video call from -from: leaving it alone (wa-test answers voice calls only, without -video)"
	}
	return ""
}

// sameAccount reports whether peer (a call's, LID or phone-number JID, any device) is
// caller's account: the same user, or the same LID, from lid (the store's mapping; the
// empty JID if unknown).
func sameAccount(peer, caller types.JID, lid func(types.JID) types.JID) bool {
	peer, caller = peer.ToNonAD(), caller.ToNonAD()
	if peer == caller {
		return true
	}
	l := lid(peer)
	return !l.IsEmpty() && l == lid(caller)
}

// dialTitle heads wa-test -dial's verdict block; videoDialTitle with -video.
const (
	dialTitle      = "M4a wa-test -dial result"
	videoDialTitle = "wa-test -dial -video result"
)

// dialCall calls number (normalised), with vp (wa-test -video) a video call with the
// probe attached, and waits until the callee accepts. Unanswered
// (declined, ended, Ctrl-C) it prints INFO lines and the run is over with exit code 0,
// unless WhatsApp refused the offer (FAIL, 1, as run's *failed*); a failed lookup or
// dial gives 1. A nil leg means the run is over.
func dialCall(ctx context.Context, sess *wa.Session, number string, vp *videoProbe, log zerolog.Logger) (c testedCall, code int) {
	jid, err := sess.Resolve(ctx, number)
	if err != nil {
		log.Error().Err(err).Msg("cannot call")
		return c, 1
	}
	callee := sess.Label(ctx, jid, number)
	log = log.With().Str("peer", sess.LogJID(ctx, jid)).Logger()
	title := dialTitle
	if vp != nil {
		title = videoDialTitle
	}
	leg, err := sess.Dial(ctx, jid, vp != nil, log)
	if err != nil {
		log.Error().Err(err).Msg("dial failed")
		return c, 1
	}
	if vp != nil {
		// After the offer: meowcaller takes no callbacks before. The callee's video
		// comes only after the accept; ours is dropped by the leg until then.
		vp.attach(leg, true)
	}
	dialed := time.Now()
	log.Info().Str("callee", callee).Msg("calling: answer on the phone (or decline, or Ctrl+C to cancel)")
	info := probe.Verdict{{Info: true, Name: "callee", What: callee}}
	now, code, ok := awaitAccept(ctx, leg, dialed, 0, info, title, "Still note what the phone showed (docs/m4.md).", nil)
	if !ok {
		return c, code
	}
	info = append(info, probe.Check{Info: true, Name: "callee accepted",
		What: fmt.Sprintf("after %.1f s of ringing", now.Sub(dialed).Seconds())})
	return testedCall{leg: leg, answered: now, title: title, info: info, video: vp}, 0
}

// awaitAccept waits until leg, dialled at dialed, is accepted (ok, at now) or ends
// unanswered (declined, ended, Ctrl-C, or not accepted within ring if ring > 0, which
// hangs up with "ring timeout"): then it prints info, the INFO lines, extra's (if set)
// and a FAIL if WhatsApp refused the offer (code 1, as run's *failed*; else 0), under
// title with hint, and the run is over. With ring 0 WhatsApp ends an unanswered 1:1
// call (M4a: ~46 s).
func awaitAccept(ctx context.Context, leg ringingLeg, dialed time.Time, ring time.Duration, info probe.Verdict,
	title, hint string, extra func() probe.Verdict) (now time.Time, code int, ok bool) {
	var timeout <-chan time.Time
	if ring > 0 {
		t := time.NewTimer(ring)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-leg.Accepted():
	case <-leg.Done():
	case <-timeout:
		leg.Hangup(fmt.Sprintf("ring timeout: not answered within %s", ring))
	case <-ctx.Done():
		leg.Hangup("interrupted")
	}
	now = time.Now()
	select {
	case <-leg.Accepted():
	default:
		// A refused offer is run's *failed*: the one unanswered end that fails.
		took := probe.Check{Pass: true, Name: "WhatsApp took the offer", What: "not refused by its server"}
		if leg.Refused() {
			took = probe.Check{Name: took.Name, What: "refused: " + leg.EndReason() + " (docs/m4.md fallback 4)"}
		}
		v := append(info,
			probe.Check{Info: true, Name: "result", What: "not answered"},
			probe.Check{Info: true, Name: "end reason", What: orDefault(leg.EndReason(), "(empty)")},
			// The reason as RunOutbound reports it, so the quick-reject hint is run's.
			waRang(bridge.Outcome{Dialed: dialed, Ended: now, Reason: "whatsapp: " + leg.EndReason()}),
			took)
		if extra != nil {
			v = append(v, extra()...)
		}
		v.Print(os.Stdout, title, hint)
		if !took.Pass {
			return now, 1, false
		}
		return now, 0, false
	}
	// Media runs from the offer ack: drop the silence meowcaller pulled while it rang.
	leg.Stats()
	return now, 0, true
}

// ringingLeg is the part of a *wa.Leg awaitAccept waits on.
type ringingLeg interface {
	Accepted() <-chan struct{}
	Done() <-chan struct{}
	Hangup(reason string)
	Refused() bool
	EndReason() string
	Stats() (rx, tx media.RingStats)
}

// test plays tx to the peer, records the peer to record and watches the call until it
// ends, then prints the verdict: the M1 checks from the answer on.
func (c testedCall) test(ctx context.Context, log zerolog.Logger, tx []float32, record, play string, maxDur time.Duration) int {
	leg, answered := c.leg, c.answered
	wav, err := media.CreateWAV(record)
	if err != nil {
		log.Error().Err(err).Msg("create recording")
		leg.Hangup("cannot record")
		return 1
	}
	leg.Play(media.NewClip(tx, true))
	pumpCtx, stopPump := context.WithCancel(context.Background())
	var pump sync.WaitGroup
	pump.Go(func() { media.Pump(pumpCtx, media.RealClock{}, media.FrameSamples, leg.AudioOut(), wav) })
	if c.video != nil {
		pump.Go(func() { c.video.send(pumpCtx) })
		pump.Go(func() { c.video.requestKeyframes(pumpCtx, leg) })
		steps := controlSteps(c.video.startVideo, c.video.toggle, maxDur)
		ctlCtx, stopCtl := controlCtx(pumpCtx, ctx, leg.Done(), answered.Add(maxDur))
		defer stopCtl()
		pump.Go(func() { c.video.control(ctlCtx, leg.Ready(), steps) })
		log.Info().Str("record_video", c.video.path).
			Msg("video: keep your camera on and look for the moving test pattern on the phone")
	}
	if c.pauses != nil {
		pump.Go(func() { c.pauses.run(leg) })
	}
	log.Info().Str("record", record).Str("play", orDefault(play, "built-in beeps")).
		Msg("bridging: talk for ~20 s, listen for the beeps, then hang up on your phone")

	st := &probe.CallStats{Answered: answered, Engine: "meowcaller", ReadyEvent: "OnReady"}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	warned := false
	if c.group != nil {
		defer c.group.close() // after invite's watch of what follows our exit
	}
	ready, interrupted := leg.Ready(), ctx.Done() // set to nil once handled
loop:
	for {
		select {
		case <-leg.Done():
			break loop
		case <-interrupted:
			interrupted = nil
			leg.Hangup("interrupted")
		case <-ready:
			ready = nil
			st.MarkReady(time.Now())
		case now := <-tick.C:
			rx, txs := leg.Stats()
			st.Add(now, rx, txs)
			logInterval(log, rx, txs)
			if c.video != nil {
				vrx, vtx := leg.VideoStats()
				c.video.add(vrx, vtx)
				c.video.followSwitch(now, vrx)
				logVideoCounts(log, vrx, vtx)
			}
			if c.group != nil {
				c.group.tick(now, leg.Roster())
			}
			lastAudio, counts := st.LastAudio(now), true
			if c.pauses != nil {
				lastAudio, counts = c.pauses.silentSince(lastAudio)
			}
			silent := now.Sub(lastAudio)
			warn, hangup := leg.SilenceLimits() // a group call's (m8-plan D58)
			warnAfter, hangupAfter := cmp.Or(warn, noAudioWarn), cmp.Or(hangup, noAudioHangup)
			switch {
			case now.Sub(answered) > maxDur:
				leg.Hangup("max duration reached")
			case !counts:
			case silent > hangupAfter:
				leg.Hangup(fmt.Sprintf("watchdog: no inbound audio for %s", hangupAfter))
			case silent > warnAfter && !warned:
				warned = true
				log.Warn().Dur("for_s", silent).Msg("no inbound audio from WhatsApp (meowcaller #22/#36/#37/#43 symptom)")
			}
		}
	}
	stopPump()
	pump.Wait()
	ended := time.Now()
	rx, txs := leg.Stats()
	st.Add(ended, rx, txs)
	if c.video != nil {
		c.video.add(leg.VideoStats())
	}
	if err := wav.Close(); err != nil {
		log.Error().Err(err).Msg("finishing recording")
	}

	v := append(c.info, st.Verdict(ended)...)
	if c.group != nil {
		v = append(v, c.group.verdict(st, leg.Roster(), ended)...)
		v = append(v, c.voices.close(leg.Roster())...)
	}
	if c.invite != nil {
		v = append(v, c.invite.verdict(ctx, ended, leg.EndReason(), c.voices.first())...)
	}
	confirm := audioConfirm
	if c.video != nil {
		if err := c.video.close(); err != nil {
			log.Error().Err(err).Msg("finishing the video recording")
		}
		v = append(v, c.video.verdict(answered, ended)...)
		confirm += " " + videoConfirm
	}
	printVerdict(os.Stdout, v, c.title, leg.EndReason(), record, media.Duration(wav.Samples()), confirm)
	if !v.OK() {
		return 1
	}
	return 0
}

func orDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

func logInterval(log zerolog.Logger, rx, tx media.RingStats) {
	ms := func(n int) int64 { return media.Duration(n).Milliseconds() }
	log.Info().
		Int64("rx_ms", ms(rx.In)).Int("rx_pkts", rx.Writes).Float64("rx_peak_dbfs", probe.DBFS(rx.Peak)).
		Int64("rx_fill_ms", ms(rx.Fill)).Int("rx_underruns", rx.Underruns).Int64("rx_dropped_ms", ms(rx.Dropped)).
		Int64("tx_ms", ms(tx.Out)).Int("tx_underruns", tx.Underruns).
		Msg("media")
}

// audioConfirm is what the machine checks cannot hear.
const audioConfirm = "Still confirm by ear: you heard the beeps on your phone, and the recording contains your voice."

func printVerdict(w io.Writer, v probe.Verdict, title, reason, record string, recorded time.Duration, confirm string) {
	v = append(v,
		probe.Check{Info: true, Name: "end reason", What: orDefault(reason, "(empty)")},
		probe.Check{Info: true, Name: "recording", What: fmt.Sprintf("%s (%.1f s)", record, recorded.Seconds())})
	v.Print(w, title, confirm)
}
