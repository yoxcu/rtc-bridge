package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// voiceTest is a table fed in virtual time: two accounts, watchLID (also by its number,
// watchPN) and otherLID.
type voiceTest struct {
	*voices
	record string
}

var otherLID = types.NewJID("223456789012345", types.HiddenUserServer)

func newVoiceTest(t *testing.T) *voiceTest {
	t.Helper()
	lid := func(j types.JID) types.JID {
		if j = j.ToNonAD(); j == watchPN {
			return watchLID
		} else if j.Server == types.DefaultUserServer {
			return types.EmptyJID // no LID known
		}
		return j
	}
	record := filepath.Join(t.TempDir(), "rx-m8-2b.wav")
	return &voiceTest{newVoices(record, t0, lid, func(j types.JID) string { return wa.MaskJID(j, types.EmptyJID) }, zerolog.Nop()), record}
}

// say is packet seq of device (60 ms, level, its RTP clock at seq), come ms after the answer.
func (v *voiceTest) say(device types.JID, seq, ms int, level float32) {
	pcm := make([]float32, meowcaller.FrameSamples)
	for i := range pcm {
		pcm[i] = level
	}
	v.packet(t0.Add(time.Duration(ms)*time.Millisecond), meowcaller.ParticipantAudioFrame{
		Sender: device.ToNonAD(), Device: device, SequenceNumber: uint16(seq), RTPTimestamp: uint32(seq * meowcaller.FrameSamples), PCM: pcm})
}

func (v *voiceTest) line(t *testing.T, name, want string) {
	t.Helper()
	if c := find(v.close(wa.Roster{MaxConnected: 2}), name); !c.Info || c.What != want {
		t.Errorf("%s: %q\nwant %q", name, c.What, want)
	}
}

func device(user types.JID, n uint16) types.JID {
	user.Device = n
	return user
}

// The table: one line per person in the order heard, a device named by phone number and a
// second device of the same account under one person; the peak tells a silent member; a
// mute, which the RTP clock runs through, is a gap but no stall; late and repeated packets
// are counted apart, a sequence number that wraps or starts again is neither.
func TestVoicesTable(t *testing.T) {
	v := newVoiceTest(t)
	for i := range 10 { // sent every 60 ms; the seventh is 200 ms late, the sequence wraps
		ms := 60 * (i + 1)
		if i >= 6 {
			ms += 200
		}
		v.say(device(watchLID, 3), 65530+i, ms, 0.5)
	}
	v.say(device(watchLID, 3), 65530+8, 810, 1) // repeated
	v.say(device(watchLID, 3), 65530+2, 820, 1) // late
	// Muted for 40 packets: 2.4 s of the sender's clock.
	v.say(device(watchLID, 3), 65530+50, 3260, 0.5)
	// The same account answers on another device, named by its number.
	v.say(device(watchPN, 5), 9000, 3300, 0.25)
	v.say(device(watchPN, 5), 9001, 3360, 0.25)
	v.say(device(watchPN, 5), 12, 3420, 0.25) // its stream starts again
	// A member who sends only digital silence.
	v.say(device(otherLID, 0), 1, 1000, 0)
	v.say(device(otherLID, 0), 2, 1060, 0)

	v.line(t, "people heard", "2, on 3 devices; members' devices connected at most 2")
	base := strings.TrimSuffix(v.record, ".wav")
	v.line(t, "person 1", watchLID.String()+": 14 packets, 0.8 s of audio from +0.1 s to +3.4 s, peak -6.0 dBFS; "+
		"longest gap 2.46 s, longest stall 0.20 s, late or repeated 2; devices 2; "+base+"-p1.wav")
	v.line(t, "person 2", otherLID.String()+": 2 packets, 0.1 s of audio from +1.0 s to +1.1 s, peak -99.0 dBFS; "+
		"longest gap 0.06 s, longest stall 0.00 s, late or repeated 0; devices 1; "+base+"-p2.wav")
	// The call over, a last packet changes nothing.
	v.say(device(otherLID, 0), 3, 4000, 1)
	if c := find(v.close(wa.Roster{}), "person 2"); !strings.Contains(c.What, ": 2 packets") {
		t.Errorf("after the end: %q", c.What)
	}
}

// Each WAV holds one person's voice alone, on the call's time axis: silence before a late
// joiner and through a mute, no late or repeated packet.
func TestVoicesWAV(t *testing.T) {
	v := newVoiceTest(t)
	a, b := device(watchLID, 0), device(otherLID, 0)
	for i := range 20 {
		v.say(a, i, 60*(i+1), 0.5)
	}
	v.say(a, 3, 1210, 1)      // late
	v.say(a, 50, 60*51, 0.5)  // after a mute
	v.say(b, 1000, 60*30, -1) // joins at 1.74 s
	v.close(wa.Roster{})
	read := func(n string) []float32 {
		pcm, err := media.ReadWAVFile(strings.TrimSuffix(v.record, ".wav") + n)
		if err != nil {
			t.Fatal(err)
		}
		return pcm
	}
	check := func(name string, pcm []float32, want func(ms int) float32, ms int) {
		if got := media.Duration(len(pcm)); got != time.Duration(ms)*time.Millisecond {
			t.Errorf("%s: %s, want %d ms", name, got, ms)
			return
		}
		for i, s := range pcm {
			if w := want(i / 16); math.Abs(float64(s-w)) > 0.001 {
				t.Errorf("%s: %.2f at %d ms, want %.2f", name, s, i/16, w)
				return
			}
		}
	}
	check("person 1", read("-p1.wav"), func(ms int) float32 {
		if ms < 1200 || ms >= 3000 {
			return 0.5
		}
		return 0
	}, 3060)
	check("person 2", read("-p2.wav"), func(ms int) float32 {
		if ms >= 1740 {
			return -1
		}
		return 0
	}, 1800)
}

// A stranger whose number has no known LID is named by its pseudonym; a WAV that cannot
// be created costs only the WAV.
func TestVoicesNamesAndNoWAV(t *testing.T) {
	v := newVoiceTest(t)
	if err := os.Mkdir(strings.TrimSuffix(v.record, ".wav")+"-p1.wav", 0o700); err != nil {
		t.Fatal(err)
	}
	stranger := types.NewJID("4915112345678", types.DefaultUserServer)
	v.say(device(stranger, 1), 1, 60, 0.5)
	v.say(device(stranger, 1), 2, 120, 0.5)
	c := find(v.close(wa.Roster{}), "person 1")
	if !strings.HasPrefix(c.What, wa.MaskJID(stranger, types.EmptyJID)+": 2 packets") || strings.Contains(c.What, stranger.User) ||
		!strings.HasSuffix(c.What, "; not recorded") {
		t.Errorf("%q", c.What)
	}
}
