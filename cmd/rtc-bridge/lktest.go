package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/internal/mxbot"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// sfuTimeout bounds the lk-jwt exchange; Matrix requests keep mautrix's own timeout.
const sfuTimeout = 15 * time.Second

func runLKTest(args []string) int {
	fs := flag.NewFlagSet("lk-test", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: rtc-bridge lk-test [flags] '!room:server'")
		fs.PrintDefaults()
	}
	var login mxbot.LoginFlags
	login.Register(fs, loginDefaults)
	tone := fs.Int("tone", 440, "frequency in Hz of the continuous tone we publish")
	recordDir := fs.String("record-dir", ".", "directory for the rx-<identity>-<n>.wav recordings of remote tracks")
	maxDur := fs.Duration("max-duration", 10*time.Minute, "leave the call after this long")
	camera := fs.Bool("camera", false, "also receive the first remote VP8 camera at MEDIUM and log it")
	cameraIVF := fs.String("camera-ivf", "", "with -camera: record the camera's frames to this IVF file")
	logLevel := fs.String("log-level", "info", "log level (trace, debug, info, warn, error)")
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
	if *tone <= 0 || *tone >= media.SampleRate/2 {
		log.Error().Int("tone", *tone).Msg("-tone must be between 1 and 7999 Hz")
		return 2
	}
	if *cameraIVF != "" && !*camera {
		log.Error().Msg("-camera-ivf needs -camera")
		return 2
	}
	if err := os.MkdirAll(*recordDir, 0o755); err != nil {
		log.Error().Err(err).Msg("create -record-dir")
		return 1
	}
	var cam *lkCamera
	if *camera {
		if cam, err = newLKCamera(*cameraIVF, log.With().Str("mod", "camera").Logger()); err != nil {
			log.Error().Err(err).Msg("create -camera-ivf")
			return 1
		}
		defer cam.close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cli, err := mxbot.Login(ctx, login, mxbot.PasswordFromEnvOrTTY(login.User), log)
	if err != nil {
		log.Error().Err(err).Msg("matrix login failed")
		return 1
	}
	info, err := rtc.Prepare(ctx, cli, room, log)
	if err != nil {
		log.Error().Err(err).Msg("room not usable for a call")
		return 1
	}
	svc, err := rtc.ServiceURL(ctx, cli)
	if err != nil {
		log.Error().Err(err).Msg("no MatrixRTC transport")
		return 1
	}
	log.Info().Str("room_version", info.Version).Str("livekit_service_url", svc).Msg("room ready")

	lk.SetSDKLogger(log.Level(lkLvl))
	return lkCall(ctx, stop, cli, room, info, svc, lkConfig{tone: *tone, recordDir: *recordDir, maxDur: *maxDur, camera: cam}, log)
}

type lkConfig struct {
	tone      int
	recordDir string
	maxDur    time.Duration
	camera    *lkCamera // nil without -camera
}

// lkCall is the call itself, from sending call.member to the verdict. Teardown runs
// in the order a real client leaves: the membership first, so Element stops showing
// the bot, then LiveKit, whose readers close the recordings.
func lkCall(ctx context.Context, stopSignals func(), cli *mautrix.Client, room id.RoomID, info *rtc.RoomInfo, svc string, c lkConfig, log zerolog.Logger) int {
	st := &lkStats{start: time.Now()}
	mem, err := rtc.Join(ctx, cli, room, info, svc, rtc.IntentAudio, time.Time{}, log) // an Element Call voice client
	if err != nil {
		log.Error().Err(err).Msg("joining the MatrixRTC call failed")
		return 1
	}
	endCall := func(f func(context.Context) error) error {
		lctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return f(lctx)
	}
	leave := func() error { return endCall(mem.Leave) }
	log.Info().Str("state_key", mem.StateKey()).Msg("call.member sent")

	sctx, cancel := context.WithTimeout(ctx, sfuTimeout)
	sfu, err := rtc.GetSFU(sctx, &http.Client{}, cli, svc, room)
	cancel()
	if err != nil {
		log.Error().Err(err).Msg("getting a LiveKit token from lk-jwt failed")
		leave()
		return 1
	}
	log.Info().Str("livekit_url", sfu.URL).Msg("got LiveKit token")

	rec := newRecorder(c.recordDir, log)
	o := lk.Options{URL: sfu.URL, Token: sfu.JWT, Log: log.With().Str("mod", "lk").Logger(), OnAudio: rec.start, OnAudioEnd: rec.end}
	var cameraEvents <-chan struct{}
	if c.camera != nil {
		o.OnCamera, cameraEvents = c.camera.event, c.camera.signal
	}
	lkRoom, err := lk.Join(ctx, o)
	if err != nil {
		log.Error().Err(err).Msg("joining the LiveKit room failed (websocket to the SFU, or ICE to its UDP port: " +
			"in Docker try --network host)")
		leave()
		return 1
	}
	if err := lkRoom.Publish(ctx, "rtc-bridge tone", media.NewClip(toneLoop(c.tone), true), media.RealClock{}); err != nil {
		log.Error().Err(err).Msg("publishing our track failed")
		leave()
		lkRoom.Close()
		return 1
	}
	if c.camera != nil {
		c.camera.room = lkRoom
	}
	log.Info().Int("tone_hz", c.tone).Msg("in the call: join it from Element in the room (audio is enough); you " +
		"should hear a steady tone. Talk for ~20 s, then Ctrl+C")

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	deadline := time.NewTimer(c.maxDur)
	defer deadline.Stop()
	bound, warned := lkRoom.Bound(), false
	var reason string
loop:
	for {
		select {
		case <-ctx.Done():
			reason = "interrupted"
			break loop
		case <-deadline.C:
			reason = "max duration reached"
			break loop
		case <-lkRoom.Done():
			reason = "livekit: " + lkRoom.Reason()
			break loop
		case <-bound:
			bound = nil
			st.markBound(time.Now())
			log.Info().Dur("after_s", time.Since(st.start)).Msg("our track is bound: audio flowing")
		case <-cameraEvents:
			c.camera.events(time.Now())
		case now := <-tick.C:
			s, ms := lkRoom.Take(), mem.Take()
			st.add(now, s, ms)
			mxbot.LogLKInterval(log, s, ms, rec.ringStats)
			if c.camera != nil {
				c.camera.second(now, s.RemoteCameras)
			}
			if st.bound.IsZero() && !warned && now.Sub(st.start) > maxSetup {
				warned = true
				log.Warn().Msg("our track is still not bound: no audio can flow")
			}
		}
	}
	stopSignals() // a second Ctrl+C now kills a hanging teardown
	log.Info().Str("reason", reason).Msg("leaving the call")
	var leaveErr error
	if lkRoom.Superseded() {
		// Another instance on our device joined: it shares our call.member state key,
		// so leaving would remove it from Element.
		log.Warn().Msg("another instance with this device took over the call; leaving the membership to it")
		if leaveErr = endCall(mem.Abandon); leaveErr != nil {
			log.Error().Err(leaveErr).Msg("cancelling our delayed leave failed; when it fires, the other instance rejoins")
		}
	} else if leaveErr = leave(); leaveErr != nil {
		log.Error().Err(leaveErr).Msgf("leaving the MatrixRTC call failed; the delayed leave removes the bot within %.0f s",
			rtc.DelayedLeave.Seconds())
	}
	lkRoom.Close()
	end := time.Now()
	last := lkRoom.Take()
	st.finish(end, last, mem.Take())

	v := st.verdict(end, rec.recordings())
	if c.camera != nil {
		c.camera.total.Add(last.RemoteCameras)
		v = append(v, c.camera.verdict()...)
	}
	v = append(v, probe.Check{Info: true, Name: "end reason", What: reason})
	if leaveErr != nil {
		v = append(v, probe.Check{Info: true, Name: "leave", What: leaveErr.Error()})
	}
	v.Print(os.Stdout, "lk-test result",
		"Still confirm by ear: Element played the tone, and the recordings contain your voice.")
	if !v.OK() {
		return 1
	}
	return 0
}

// toneLoop is one second of a sine at hz: a whole number of periods, so it loops
// without a click (media.Tones fades segment edges, which would dip every second).
func toneLoop(hz int) []float32 {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = 0.3 * float32(math.Sin(2*math.Pi*float64(hz)*float64(i)/media.SampleRate))
	}
	return s
}

// recorder records each remote track to a WAV file. The audio goes through a ring
// pulled at real time, as the bridge will play it into WhatsApp, so the file sounds
// like what the WhatsApp side would hear, underruns included.
type recorder struct {
	dir string
	log zerolog.Logger

	mu    sync.Mutex
	seen  map[string]int                  // recordings per file-name identity
	live  map[lk.RemoteTrack][]*recording // oldest first
	files map[lk.RemoteTrack][]string     // every recording, for the verdict
}

type recording struct {
	path string
	ring *media.Ring
	wav  *media.WAVWriter
	stop context.CancelFunc
	done chan struct{}
}

func newRecorder(dir string, log zerolog.Logger) *recorder {
	return &recorder{dir: dir, log: log, seen: map[string]int{},
		live: map[lk.RemoteTrack][]*recording{}, files: map[lk.RemoteTrack][]string{}}
}

// start is lk.Options.OnAudio.
func (r *recorder) start(t lk.RemoteTrack) media.Sink {
	log := r.log.With().Str("identity", t.Identity).Str("track_sid", t.TrackSID).Logger()
	r.mu.Lock()
	defer r.mu.Unlock()
	name := fileIdentity(t.Identity)
	r.seen[name]++
	path := filepath.Join(r.dir, fmt.Sprintf("rx-%s-%d.wav", name, r.seen[name]))
	wav, err := media.CreateWAV(path)
	if err != nil {
		log.Error().Err(err).Msg("cannot record remote track; ignoring it")
		return nil
	}
	ctx, stop := context.WithCancel(context.Background())
	rc := &recording{path: path, ring: media.NewRing(media.Samples(wa.DefaultRing.Prefill), media.Samples(wa.DefaultRing.Max)),
		wav: wav, stop: stop, done: make(chan struct{})}
	go func() {
		defer close(rc.done)
		media.Pump(ctx, media.RealClock{}, media.FrameSamples, rc.ring, rc.wav)
	}()
	r.live[t] = append(r.live[t], rc)
	r.files[t] = append(r.files[t], path)
	log.Info().Str("record", path).Msg("remote audio track started")
	return rc.ring
}

// end is lk.Options.OnAudioEnd. The same track can start again (SDK restart) before
// the old reader saw EOF, so it ends the oldest recording of that track.
func (r *recorder) end(t lk.RemoteTrack) {
	r.mu.Lock()
	rcs := r.live[t]
	if len(rcs) == 0 {
		r.mu.Unlock()
		return
	}
	rc := rcs[0]
	if r.live[t] = rcs[1:]; len(r.live[t]) == 0 {
		delete(r.live, t)
	}
	r.mu.Unlock()
	rc.stop()
	<-rc.done
	log := r.log.With().Str("identity", t.Identity).Str("record", rc.path).Logger()
	if err := rc.wav.Close(); err != nil {
		log.Error().Err(err).Msg("finishing recording")
	}
	log.Info().Float64("recorded_s", media.Duration(rc.wav.Samples()).Seconds()).Msg("remote audio track ended")
}

// ringStats sums the interval stats of the track's live recordings (normally one).
func (r *recorder) ringStats(t lk.RemoteTrack) media.RingStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	var s media.RingStats
	for _, rc := range r.live[t] {
		x := rc.ring.Take()
		s.Fill += x.Fill
		s.Underruns += x.Underruns
	}
	return s
}

func (r *recorder) recordings() map[lk.RemoteTrack][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[lk.RemoteTrack][]string, len(r.files))
	for t, f := range r.files {
		out[t] = append([]string(nil), f...)
	}
	return out
}

// fileIdentity makes an lk-jwt identity ("@user:server:DEVICE") safe as part of a file
// name: anything but letters, digits, '.', '-' and '_' becomes '_', the '@' is dropped.
func fileIdentity(identity string) string {
	s := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
			return r
		}
		return '_'
	}, strings.TrimPrefix(identity, "@"))
	if s == "" || s[0] == '.' {
		s = "_" + s
	}
	return s
}
