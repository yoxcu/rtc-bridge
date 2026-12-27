//go:build e2e

package lk

// E11's audio half (m7-plan D35, S3) against the harness's livekit-server: our Room as the
// bot and a plain SDK room as the human, joined the way Element Call joins
// (auto-subscribe), each sending a tone. Simulate(NodeFailure) and Simulate(Migration)
// on the bot make its SDK restart without OnRestarting (S0d: the human's audio never
// came back): it must be back at the bot within 5 s, and ours at the human. The human's
// own restart gives the bot a new track: the old one's reader must end with it, not at
// Close. The camera (S6) joins the re-assert: TestE2EReassertCamera. The harness script
// /home/vscode/.cache/m0-local/tests/m7/lk-reassert.sh runs both.

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// TestE2EReassertCamera: our Room receives e2evideo's Publisher's camera as matrixCall
// will (SubscribeCamera from the camera event); Simulate(NodeFailure) on the bot loses
// that subscription as it loses the audio's. The frames must be back within 5 s, from a
// new reader (the old one ended) whose first frame is a key frame, MEDIUM's within 1.5 s,
// with no camera event in between (the same SID stays published).
func TestE2EReassertCamera(t *testing.T) {
	sfu := harnessSFU(t, "m7/lk-reassert.sh")
	_, token := sfu.room(t, "reassert-camera")
	var mu sync.Mutex
	var events []CameraEvent
	var frames []media.VideoFrame
	bot, err := Join(t.Context(), Options{URL: sfu.url, Token: token("@bot:hs:BOT"), Log: sfu.log.With().Str("leg", "bot").Logger(),
		OnCamera: func(ev CameraEvent) { mu.Lock(); events = append(events, ev); mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	defer bot.Close()
	e2evideo.Publish(t, sfu.url, token("@human:hs:HUMAN"), sfu.log.With().Str("leg", "publisher").Logger())
	locked := func(f func()) { mu.Lock(); defer mu.Unlock(); f() }
	e2evideo.Wait(t, "the camera event", 10*time.Second, func() (ok bool) { locked(func() { ok = len(events) > 0 }); return })
	bot.SubscribeCamera(events[0].SID, func(f media.VideoFrame) { locked(func() { frames = append(frames, f) }) })
	e2evideo.Wait(t, "a second of frames", 10*time.Second, func() (ok bool) { locked(func() { ok = len(frames) >= 20 }); return })

	trigger := time.Now()
	bot.lk.Simulate(lksdk.SimulateNodeFailure)
	var perSecond []int
	for range 10 {
		time.Sleep(time.Second)
		perSecond = append(perSecond, bot.Take().RemoteCameras.Frames)
	}
	mu.Lock()
	defer mu.Unlock()
	var gap time.Duration
	after := 0 // the first frame after the longest gap since the trigger
	for i := 1; i < len(frames); i++ {
		if d := frames[i].At.Sub(frames[i-1].At); frames[i].At.After(trigger) && d > gap {
			gap, after = d, i
		}
	}
	medium := slices.IndexFunc(frames[after:], func(f media.VideoFrame) bool { w, h, key := f.Size(); return key && w == 640 && h == 360 })
	w0, h0, _ := frames[0].Size()
	wa, ha, keyed := frames[after].Size()
	t.Logf("frames a second after the trigger %v; the first frame %dx%d; the longest gap %v, then a key frame %v %dx%d, "+
		"MEDIUM %d frames later", perSecond, w0, h0, gap, keyed, wa, ha, medium)
	if s := back(perSecond, 15); s > e2eBack {
		t.Errorf("the camera at the bot: back after %v, want ≤ %v", s, e2eBack)
	}
	if !keyed {
		t.Errorf("the first frame after the gap is no key frame")
	}
	// The SFU may start a new downtrack on the highest layer it has seen until MEDIUM's
	// next key frame (its opportunistic allocation; m7-plan, review row S6).
	if medium < 0 || frames[after+medium].At.Sub(frames[after].At) > time.Second+time.Second/2 ||
		slices.ContainsFunc(frames[after+medium:], func(f media.VideoFrame) bool { w, _, key := f.Size(); return key && w != 640 }) {
		t.Errorf("not MEDIUM within 1.5 s of the new reader's first frame, and from then on")
	}
	if len(events) != 1 {
		t.Errorf("camera events %+v, want only the publication", events)
	}
	bot.mu.Lock()
	cams := slices.DeleteFunc(slices.Clone(bot.readers), func(rd *reader) bool { _, ok := rd.stream.(*media.VP8Assembler); return !ok || rd.ended })
	bot.mu.Unlock()
	if len(cams) != 1 {
		t.Errorf("%d camera readers live at the end, want one", len(cams))
	}
}

const (
	// e2eBack is how soon after the trigger the audio has to flow again (E11).
	e2eBack = 5 * time.Second
	// e2eFlowing is the packets a second (of 50) that count as audio flowing.
	e2eFlowing = 40
)

func TestE2EReassert(t *testing.T) {
	sfu := harnessSFU(t, "m7/lk-reassert.sh")
	for _, c := range []struct {
		name     string
		scenario lksdk.SimulateScenario
		peer     bool // the human restarts, not the bot
	}{
		{"node failure", lksdk.SimulateNodeFailure, false},
		{"migration", lksdk.SimulateMigration, false},
		{"peer restart", lksdk.SimulateNodeFailure, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, token := sfu.room(t, "reassert")
			log := sfu.log.With().Str("case", c.name).Logger()
			bot, err := Join(t.Context(), Options{URL: sfu.url, Token: token("@bot:hs:BOT"),
				Log: log.With().Str("leg", "bot").Logger(), OnAudio: func(RemoteTrack) media.Sink { return discard{} }})
			if err != nil {
				t.Fatal(err)
			}
			defer bot.Close()
			if err := bot.Publish(t.Context(), "bot", media.NewClip(tone(440), true), media.RealClock{}); err != nil {
				t.Fatal(err)
			}
			human := joinHuman(t, sfu.url, token("@human:hs:HUMAN"), log.With().Str("leg", "human").Logger())

			var oldSID string
			for deadline := time.Now().Add(10 * time.Second); ; {
				time.Sleep(time.Second)
				st := bot.Take()
				if rx, n := packets(st), human.take(); rx >= e2eFlowing && n >= e2eFlowing {
					oldSID = st.Tracks[0].TrackSID
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("audio does not flow both ways before the trigger")
				}
			}

			trigger := time.Now()
			if c.peer {
				human.room.Simulate(c.scenario)
			} else {
				bot.lk.Simulate(c.scenario)
			}
			var toBot, toHuman []int
			var oldEnded time.Duration = -1
			var live map[string]bool
			for range 12 {
				time.Sleep(time.Second)
				st := bot.Take()
				toBot, toHuman = append(toBot, packets(st)), append(toHuman, human.take())
				live = map[string]bool{}
				for _, tr := range st.Tracks {
					if tr.Ended && tr.TrackSID == oldSID && oldEnded < 0 {
						oldEnded = time.Since(trigger)
					}
					if !tr.Ended {
						live[tr.TrackSID] = true
					}
				}
			}
			t.Logf("packets a second after the trigger: human → bot %v, bot → human %v; tracks live at the end %v",
				toBot, toHuman, live)
			if s := back(toBot, e2eFlowing); s > e2eBack {
				t.Errorf("the human's audio at the bot: back after %v, want ≤ %v", s, e2eBack)
			}
			if s := back(toHuman, e2eFlowing); s > e2eBack {
				t.Errorf("the bot's audio at the human: back after %v, want ≤ %v", s, e2eBack)
			}
			if len(live) != 1 {
				t.Errorf("the bot reads %d tracks at the end, want one", len(live))
			}
			if c.peer && (live[oldSID] || oldEnded < 0 || oldEnded > e2eBack) {
				t.Errorf("the human's old track %s: live at the end %v, its reader ended %v after the trigger (want ≤ %v)",
					oldSID, live[oldSID], oldEnded, e2eBack)
			}
		})
	}
}

// back is the first second after which every second has at least flowing packets or
// frames: when the media was back (an hour if never).
func back(perSecond []int, flowing int) time.Duration {
	for i := range perSecond {
		ok := true
		for _, n := range perSecond[i:] {
			ok = ok && n >= flowing
		}
		if ok {
			return time.Duration(i+1) * time.Second
		}
	}
	return time.Hour
}

// packets sums the packets of every remote track in st.
func packets(st Stats) int {
	n := 0
	for _, tr := range st.Tracks {
		n += tr.Packets
	}
	return n
}

type discard struct{}

func (discard) WritePCM([]float32) {}

// tone is one second of a sine at hz, a whole number of periods, so it loops cleanly.
func tone(hz int) []float32 {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = 0.3 * float32(math.Sin(2*math.Pi*float64(hz)*float64(i)/media.SampleRate))
	}
	return s
}

// e2eHuman is the human's client in Element Call's way of joining (auto-subscribe, the
// SDK's own reconnect handling): it sends a tone and counts the RTP packets it receives.
type e2eHuman struct {
	room *lksdk.Room
	rx   atomic.Int64
	last int64
}

func joinHuman(t *testing.T, url, token string, log zerolog.Logger) *e2eHuman {
	t.Helper()
	h := &e2eHuman{}
	h.room = lksdk.NewRoom(&lksdk.RoomCallback{ParticipantCallback: lksdk.ParticipantCallback{
		OnTrackSubscribed: func(tr *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
			go func() {
				for {
					if _, _, err := tr.ReadRTP(); err != nil {
						return
					}
					h.rx.Add(1)
				}
			}()
		},
	}})
	if err := h.room.JoinWithToken(url, token); err != nil {
		t.Fatalf("human: %v", err)
	}
	t.Cleanup(h.room.Disconnect)
	track, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.room.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{
		Name: "human", Source: livekit.TrackSource_MICROPHONE, DisableDTX: true}); err != nil {
		t.Fatal(err)
	}
	enc, err := media.NewOpusEncoder(txBitrate)
	if err != nil {
		t.Fatal(err)
	}
	go media.Pump(t.Context(), media.RealClock{}, media.FrameSamples, media.NewClip(tone(660), true),
		newEncoderSink(enc, track, log))
	return h
}

// take is the packets received since the previous take.
func (h *e2eHuman) take() int {
	n := h.rx.Load()
	d := n - h.last
	h.last = n
	return int(d)
}
