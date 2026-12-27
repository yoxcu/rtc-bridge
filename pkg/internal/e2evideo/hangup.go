package e2evideo

import (
	"sync"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// HangUp makes token's identity leave its LiveKit room on purpose: it joins with a silent
// microphone, disconnects once the bridge listens to it, or after 3 s if there is none. The bridge tells a hangup from a lost
// connection by that (D75), so a test whose human has a membership only hangs up with this
// and then the leave. The microphone matters: LiveKit tells the others at once of someone
// who publishes, but only every 3 s of someone who does not, and of a visit in between
// nothing at all.
func HangUp(t testing.TB, url, token string) {
	t.Helper()
	heard := make(chan struct{})
	var once sync.Once
	room := lksdk.NewRoom(&lksdk.RoomCallback{
		OnLocalTrackSubscribed: func(*lksdk.LocalTrackPublication, *lksdk.LocalParticipant) { once.Do(func() { close(heard) }) },
	})
	defer room.Disconnect()
	if err := room.JoinWithToken(url, token, lksdk.WithAutoSubscribe(false)); err != nil {
		t.Errorf("hanging up in LiveKit: %v", err)
		return
	}
	mic, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2})
	if err == nil {
		_, err = room.LocalParticipant.PublishTrack(mic, &lksdk.TrackPublicationOptions{Name: "hangup"})
	}
	if err != nil {
		t.Errorf("hanging up in LiveKit: %v", err)
		return
	}
	silence := media.Sample{Data: []byte{0xf8, 0xff, 0xfe}, Duration: 20 * time.Millisecond} // one Opus frame
	for range 3 * time.Second / silence.Duration {
		mic.WriteSample(silence, nil)
		select {
		case <-heard:
			return
		case <-time.After(silence.Duration):
		}
	}
}
