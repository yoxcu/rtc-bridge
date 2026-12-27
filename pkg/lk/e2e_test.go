//go:build e2e

package lk

// The live check of m6-plan S2 against the harness's livekit-server (1.13.10, default
// codecs): our Room publishes the microphone and the camera as ConnectMedia will, and an
// in-process subscriber in Element Call's single-PeerConnection mode (e2evideo.Subscriber,
// shared with pkg/bridge's and pkg/portal's e2e) watches. It pins
// D15's two SFU facts: (a) a bound camera track without RTP is shown to no one, (b) once
// frames flow it appears, unmuted at the first written key frame, labelled 42e01f
// packetization-mode 1, and carries the clip's access units unchanged. No Matrix: the
// test makes its own room and tokens with the server's key (harnessSFU). The harness
// script /home/vscode/.cache/m0-local/tests/m6/lk-camera.sh runs it.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// e2eSFU is the harness's livekit-server, as its scripts pass it:
//
//	WA_RTC_E2E_LK_URL     the SFU's signalling URL (ws://127.0.0.1:7880)
//	WA_RTC_E2E_LK_KEY     LIVEKIT_KEY of the harness
//	WA_RTC_E2E_LK_SECRET  LIVEKIT_SECRET of the harness
type e2eSFU struct {
	url, key, secret string
	rs               *lksdk.RoomServiceClient
	log              zerolog.Logger
}

// harnessSFU reads the environment, or skips the test with the name of the script that
// sets it.
func harnessSFU(t *testing.T, script string) e2eSFU {
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s not set: run /home/vscode/.cache/m0-local/tests/%s", k, script)
		}
		return v
	}
	s := e2eSFU{url: get("WA_RTC_E2E_LK_URL"), key: get("WA_RTC_E2E_LK_KEY"), secret: get("WA_RTC_E2E_LK_SECRET")}
	s.rs = lksdk.NewRoomServiceClient(strings.Replace(s.url, "ws", "http", 1), s.key, s.secret)
	s.log = zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}).With().Timestamp().Logger()
	SetSDKLogger(s.log.Level(zerolog.WarnLevel))
	return s
}

// room creates a LiveKit room for one test (the harness has auto_create off), deleted at
// its end, and returns its name and a token maker for it.
func (s e2eSFU) room(t *testing.T, prefix string) (name string, token func(identity string) string) {
	name = fmt.Sprintf("wa-rtc-e2e-%s-%d", prefix, time.Now().UnixNano())
	if _, err := s.rs.CreateRoom(t.Context(), &livekit.CreateRoomRequest{Name: name, EmptyTimeout: 30}); err != nil {
		t.Fatalf("create room: %v", err)
	}
	t.Cleanup(func() { s.rs.DeleteRoom(context.Background(), &livekit.DeleteRoomRequest{Room: name}) })
	return name, func(identity string) string {
		at := auth.NewAccessToken(s.key, s.secret)
		at.SetVideoGrant(&auth.VideoGrant{RoomJoin: true, Room: name}).SetIdentity(identity).SetValidFor(time.Hour)
		jwt, err := at.ToJWT()
		if err != nil {
			t.Fatal(err)
		}
		return jwt
	}
}

func TestE2ECamera(t *testing.T) {
	sfu := harnessSFU(t, "m6/lk-camera.sh")
	url, rs, log := sfu.url, sfu.rs, sfu.log
	clip := mainClip(t)
	ctx := t.Context()
	name, token := sfu.room(t, "camera")

	bot, err := Join(ctx, Options{URL: url, Token: token("bot"), Log: log.With().Str("leg", "bot").Logger()})
	if err != nil {
		t.Fatal(err)
	}
	defer bot.Close()
	if err := bot.Publish(ctx, "rtc-bridge", media.NewClip(nil, false), media.RealClock{}); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	sink, err := bot.PublishVideo("rtc-bridge camera", media.H264, func() { requests.Add(1) })
	if err != nil {
		t.Fatal(err)
	}

	sub := e2evideo.Join(t, url, token("human"), log.With().Str("leg", "human").Logger())

	// (a) Bound, muted, no RTP: invisible for 10 s.
	var bound bool
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		bound = bound || bot.Take().OurCamera.Bound
	}
	if !bound {
		t.Fatal("(a) camera track not bound within 10 s")
	}
	if ev := sub.VideoEvents(); len(ev) > 0 {
		t.Fatalf("(a) the subscriber saw the frameless camera: %v", ev)
	}
	if kinds := botTracks(t, rs, name); !slices.Equal(kinds, []string{"AUDIO"}) {
		t.Fatalf("(a) the bot's ParticipantInfo lists tracks %v, want only its microphone", kinds)
	}
	t.Logf("(a) PASS: bound, and for 10 s neither the subscriber nor ParticipantInfo saw the camera; events %v", sub.Events())

	// (b) The clip at 15 fps, looped, as WhatsApp's leg will write it.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	start := time.Now()
	go func() {
		defer wg.Done()
		tick := time.NewTicker(time.Second / 15)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case at := <-tick.C:
				sink.WriteVideo(media.VideoFrame{AU: clip[i%len(clip)], RTPTime: uint32(90_000 + 6000*i), At: at})
			}
		}
	}()
	defer func() { close(stop); wg.Wait() }()

	e2evideo.Wait(t, "the subscriber gets the camera", 5*time.Second, func() bool { tr, _, _ := sub.Camera(); return tr != nil })
	t.Logf("camera at the subscriber %v after the first frame", time.Since(start).Round(time.Millisecond))
	tr, _, _ := sub.Camera()
	if c := tr.Codec(); !strings.EqualFold(c.MimeType, webrtc.MimeTypeH264) ||
		!strings.Contains(c.SDPFmtpLine, "packetization-mode=1") || !strings.Contains(c.SDPFmtpLine, "profile-level-id=42e01f") {
		t.Fatalf("(b) codec %s %q", c.MimeType, c.SDPFmtpLine)
	}
	e2evideo.Wait(t, "the camera unmuted at the subscriber", 3*time.Second, func() bool { return !sub.Muted() })
	e2evideo.Wait(t, "3 s of access units", 8*time.Second, func() bool { return len(sub.Units()) >= 45 })

	units := sub.Units()
	first := slices.IndexFunc(clip, func(au []byte) bool { return bytes.Equal(au, units[0].Data) })
	if first < 0 || !media.KeyFrame(units[0].Data) || !media.HasParameterSets(units[0].Data) {
		t.Fatalf("(b) the first access unit (NAL types %v) is not one of the clip's key frames with SPS+PPS",
			media.NALTypes(units[0].Data))
	}
	for i, u := range units {
		if want := clip[(first+i)%len(clip)]; !bytes.Equal(u.Data, want) {
			t.Fatalf("(b) access unit %d differs from clip unit %d (%d vs %d bytes)", i, (first+i)%len(clip), len(u.Data), len(want))
		}
		if i > 0 && u.RTP-units[i-1].RTP != 6000 {
			t.Fatalf("(b) RTP delta %d at unit %d, want 6000", u.RTP-units[i-1].RTP, i)
		}
	}
	st := bot.Take().OurCamera
	if st.Muted || !st.Subscribed || st.Errors != 0 {
		t.Fatalf("(b) bot camera stats %+v", st)
	}
	t.Logf("(b) PASS: %d access units equal to the clip from unit %d, deltas 6000, codec %q; subscriber events %v; "+
		"bot: %d PLI/FIR from the SFU, %d keyframe requests in all", len(units), first, tr.Codec().SDPFmtpLine,
		sub.VideoEvents(), st.KeyframeRequests, requests.Load())
}

// botTracks lists the types of the tracks ParticipantInfo has for the bot.
func botTracks(t *testing.T, rs *lksdk.RoomServiceClient, room string) []string {
	res, err := rs.ListParticipants(t.Context(), &livekit.ListParticipantsRequest{Room: room})
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, p := range res.Participants {
		if p.Identity == "bot" {
			for _, tr := range p.Tracks {
				kinds = append(kinds, tr.Type.String())
			}
		}
	}
	return kinds
}
