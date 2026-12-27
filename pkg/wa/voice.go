package wa

import (
	"sync"

	"github.com/purpshell/meowcaller"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// seqRestart is how far a sequence number must jump back to be a restarted sender rather
// than a late packet (RFC 3550's MAX_MISORDER).
const seqRestart = 100

// LatePacket reports whether an audio packet numbered seq comes late or repeated after
// one numbered last of the same device; OnParticipantAudio delivers those too.
func LatePacket(last, seq uint16) bool {
	step := int16(seq - last)
	return step > -seqRestart && step <= 0
}

// voice is received audio: of one person of a group call, or all of a 1:1 call's. Every
// device has a ring of its own, and the voice is their mix, a media.Source. The rings are
// the only buffer: the packets come from meowcaller's OnParticipantAudio, before its own
// playout, which would hold back one more packet (D80). Its lock is taken before a
// mixer's and never by a reader.
type voice struct {
	*media.Mixer
	rx RingConfig // of each device's ring

	mu      sync.Mutex
	devices map[types.JID]*voiceDevice
	gone    media.RingStats // of the rings dropped since the last stats
	late    int             // late or repeated packets, dropped
}

// voiceDevice is one device's audio.
type voiceDevice struct {
	ring   *media.Ring
	remove func() // out of the voice
	seq    uint16 // the last packet's
}

func newVoice(rx RingConfig) *voice {
	return &voice{Mixer: media.NewMixer(), rx: rx, devices: map[types.JID]*voiceDevice{}}
}

// packet puts f into its device's ring; false if it was late or repeated, and dropped.
func (v *voice) packet(f meowcaller.ParticipantAudioFrame) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	d := v.devices[f.Device]
	if d == nil {
		d = &voiceDevice{ring: v.rx.new()}
		d.remove = v.Add(d.ring)
		v.devices[f.Device] = d
	} else if LatePacket(d.seq, f.SequenceNumber) {
		v.late++
		return false
	}
	d.seq = f.SequenceNumber
	d.ring.WritePCM(f.PCM)
	return true
}

// drop forgets the devices with what they have buffered; they start anew if they come back.
func (v *voice) drop() {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, d := range v.devices {
		d.remove()
		v.gone = v.gone.Add(d.ring.Take())
	}
	v.gone.Fill = 0
	clear(v.devices)
}

// stats sums the rings' counters since the previous call, dropped ones' included.
func (v *voice) stats() media.RingStats {
	v.mu.Lock()
	defer v.mu.Unlock()
	s := v.gone
	v.gone = media.RingStats{}
	for _, d := range v.devices {
		s = s.Add(d.ring.Take())
	}
	return s
}

// dropped is how many packets came late or repeated.
func (v *voice) dropped() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.late
}
