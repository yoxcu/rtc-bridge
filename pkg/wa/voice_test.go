package wa

import (
	"math"
	"testing"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/mlow"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// What a 1:1 call's contact says is held back by one ring and nothing else (D80): at
// regular 60 ms packets, whatever the reader's phase, a sample waits less than 80 ms
// beyond the packet it came in: the prefill's two packets, less the one that is playing,
// and up to one 20 ms tick.
func TestVoiceDelay(t *testing.T) {
	const ms = media.SampleRate / 1000
	for phase := range 20 {
		l, f := newFakeLeg()
		l.receive()
		out, played, most := make([]float32, media.FrameSamples), 0, 0
		for now := range 3000 { // ms
			if now%60 == 0 {
				pcm := make([]float32, meowcaller.FrameSamples)
				for i := range pcm {
					pcm[i] = float32(now+i/ms) / 10000 // when it would play with no wait at all
				}
				f.onVoice(meowcaller.ParticipantAudioFrame{Device: memberLID, SequenceNumber: uint16(now / 60), PCM: pcm})
			}
			if now%20 == phase && l.AudioOut().ReadPCM(out) {
				played++
				most = max(most, now-int(out[0]*10000+0.5))
			}
		}
		if played < 140 || most >= 80 {
			t.Errorf("phase %d: %d frames played, up to %d ms held back", phase, played, most)
		}
		l.finish("test over")
	}
}

// A 1:1 call that others were added to is heard as one: every device, mixed, whoever it
// belongs to. A repeated packet is heard once, and the call's end counts it.
func TestVoiceOfTwoDevices(t *testing.T) {
	var logs syncBuffer
	l, f := newFakeCallLeg(&fakeCall{}, zerolog.New(&logs))
	l.receive()
	for seq := range uint16(2) {
		for range 2 {
			f.onVoice(meowcaller.ParticipantAudioFrame{Device: memberLID, SequenceNumber: seq, PCM: level60(0.1)})
		}
		f.onVoice(meowcaller.ParticipantAudioFrame{Device: peerLID, SequenceNumber: seq + 500, PCM: level60(0.2)})
	}
	hears(t, "both", l.AudioOut(), 0.3)
	if rx, _ := l.Stats(); rx.In != 4*meowcaller.FrameSamples {
		t.Errorf("rx %+v", rx)
	}
	l.finish("over")
	if l := infoLines(t, &logs, "whatsapp call ended"); len(l) != 1 || l[0]["late_packets"] != 2.0 {
		t.Errorf("end line %v", l)
	}
}

// speaker is a group member who says a tone, from the MLow payloads their phone sends to
// the voice that a tile plays.
type speaker struct {
	device types.JID
	hz     int
	enc    *mlow.MlowEncoder
	dec    *mlow.MlowDecoder
	n      int    // packets sent
	last   []byte // the frame before, which RED repeats
}

func newSpeaker(user types.JID, hz int) *speaker {
	return &speaker{device: deviceOf(user, 1), hz: hz, enc: mlow.NewMlowEncoder(), dec: mlow.NewMlowDecoder()}
}

// frame is s's next packet as meowcaller delivers it: a bare MLow frame (payload type 120),
// or in the RED layer (121) with a copy of the frame before it.
func (s *speaker) frame(t *testing.T, red bool) meowcaller.ParticipantAudioFrame {
	t.Helper()
	pcm := make([]float32, meowcaller.FrameSamples)
	for i := range pcm {
		at := s.n*meowcaller.FrameSamples + i
		pcm[i] = float32(0.5 * math.Sin(2*math.Pi*float64(s.hz*at)/media.SampleRate))
	}
	main, err := s.enc.Encode(pcm)
	if err != nil {
		t.Fatal(err)
	}
	payload := main
	if red {
		payload = append([]byte{0x86, byte(len(s.last)), 0x00}, s.last...)
		if payload, err = mlow.SplitRedMain(append(payload, main...)); err != nil {
			t.Fatal(err)
		}
	}
	s.n++
	s.last = main
	return meowcaller.ParticipantAudioFrame{Sender: s.device.ToNonAD(), Device: s.device,
		SequenceNumber: uint16(s.n), PCM: s.dec.Decode(payload)}
}

// toneLevel is the amplitude of hz in pcm.
func toneLevel(pcm []float32, hz int) float64 {
	var re, im float64
	for i, x := range pcm {
		sin, cos := math.Sincos(2 * math.Pi * float64(hz*i) / media.SampleRate)
		re, im = re+float64(x)*cos, im+float64(x)*sin
	}
	return 2 * math.Hypot(re, im) / float64(len(pcm))
}

// Each of two people is heard in their own taken voice, whole and alone, while the second
// one joins and leaves: their phones send bare frames with one of them connected and the
// RED layer with both. That meowcaller picks the form by the payload type and hands on
// every packet's 60 ms is its own tests' part (TestRedPayloadTypeIsOneStream,
// TestTwoRedundantSendersAreHeard): its receiver has no exported way in.
func TestTwoVoicesAsOneJoinsAndLeaves(t *testing.T) {
	const packets = 20
	pt := newPeopleTest(t)
	peer, member := newSpeaker(peerLID, 440), newSpeaker(memberLID, 1000)
	peerIn, memberIn := participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "connected", 2)

	voices := map[*speaker]media.Source{}
	// talk has the speakers talk at once, each voice read at its pace, and checks each.
	talk := func(what string, red bool, speakers ...*speaker) {
		t.Helper()
		heard, frame := map[*speaker][]float32{}, make([]float32, media.FrameSamples)
		for range packets {
			for _, s := range speakers {
				pt.f.onVoice(s.frame(t, red))
			}
			for range meowcaller.FrameSamples / media.FrameSamples {
				for s, voice := range voices {
					if voice.ReadPCM(frame) {
						heard[s] = append(heard[s], frame...)
					}
				}
				if pt.l.AudioOut().ReadPCM(frame) {
					t.Fatalf("%s: a taken voice is in AudioOut too", what)
				}
			}
		}
		for _, s := range speakers {
			pcm := heard[s]
			delete(heard, s)
			if len(pcm) < (packets-2)*meowcaller.FrameSamples { // but for the prefill
				t.Errorf("%s: %d samples of the %d Hz voice for %d packets", what, len(pcm), s.hz, packets)
				continue
			}
			pcm = pcm[len(pcm)/2:]
			other := peer.hz + member.hz - s.hz
			if own, foreign := toneLevel(pcm, s.hz), toneLevel(pcm, other); own < 0.2 || foreign > own/20 {
				t.Errorf("%s: the %d Hz voice has its tone at %.3f, the other's at %.3f", what, s.hz, own, foreign)
			}
		}
		for s, pcm := range heard {
			t.Errorf("%s: %d samples of the %d Hz voice, who is not there", what, len(pcm), s.hz)
		}
	}

	pt.roster(peerIn, participant(memberLID, memberPN, "invited"))
	voices[peer] = pt.connected("one", true, peerLID)[0].Take()
	talk("one", false, peer)
	pt.roster(peerIn, memberIn)
	voices[member] = pt.connected("two", true, peerLID, memberLID)[1].Take()
	talk("two", true, peer, member)
	pt.roster(peerIn)
	pt.connected("one again", true, peerLID)
	talk("one again", false, peer)
	pt.roster(peerIn, memberIn)
	pt.connected("two again", true, peerLID, memberLID)
	talk("two again", true, peer, member)
}
