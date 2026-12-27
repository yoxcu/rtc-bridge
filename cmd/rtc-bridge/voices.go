package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// wa-test -dial-group's and -answer-group's view of each person (m8b-plan T1): who was heard, how regularly
// their packets came, and their voice alone in a WAV. The call's own recording is the mix
// of everyone, in which a silent member does not show.

// voices is the table of a call's people, by account, fed by the Leg's OnParticipantAudio.
type voices struct {
	record string                    // the call's WAV, which names theirs
	start  time.Time                 // where every WAV starts and the table counts from
	user   func(types.JID) types.JID // a sender's account: one JID for its LID and its number
	name   func(types.JID) string    // LogJID
	log    zerolog.Logger

	mu      sync.Mutex
	people  []*person // in the order they were first heard
	devices map[types.JID]*personDevice
	closed  bool
}

// person is one account's audio, of all its devices.
type person struct {
	name        string
	devices     int
	packets     int
	samples     int
	late        int // late or repeated packets: in no other count and not in the WAV
	first, last time.Time
	gap         time.Duration // the longest between two packets
	stall       time.Duration // the most a packet came later than its RTP timestamp said
	peak        float32
	path        string
	wav         *media.WAVWriter // nil if it could not be created
}

// personDevice is where a device's packet stream is.
type personDevice struct {
	*person
	seq uint16
	ts  uint32
	at  time.Time
}

// newVoices is the table of a call answered at start whose own recording is record.
func newVoices(record string, start time.Time, user func(types.JID) types.JID, name func(types.JID) string, log zerolog.Logger) *voices {
	return &voices{record: record, start: start, user: user, name: name, log: log, devices: map[types.JID]*personDevice{}}
}

// listen starts the table of leg's people, answered at start.
func listen(sess *wa.Session, leg *wa.Leg, record string, start time.Time, log zerolog.Logger) *voices {
	bctx := sess.WA.BackgroundEventCtx
	v := newVoices(record, start, func(j types.JID) types.JID { return sess.LID(bctx, j) },
		func(j types.JID) string { return sess.LogJID(bctx, j) }, log)
	leg.OnParticipantAudio(func(f meowcaller.ParticipantAudioFrame) { v.packet(time.Now(), f) })
	return v
}

// first is when anyone was first heard; zero if nobody was.
func (v *voices) first() time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.people) == 0 {
		return time.Time{}
	}
	return v.people[0].first
}

// packet takes one packet that came at now. It runs on meowcaller's relay goroutine.
func (v *voices) packet(now time.Time, f meowcaller.ParticipantAudioFrame) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return
	}
	d := v.devices[f.Device]
	if d == nil {
		d = &personDevice{person: v.person(f.Sender)}
		d.devices++
		v.devices[f.Device] = d
	} else if wa.LatePacket(d.seq, f.SequenceNumber) {
		d.late++
		return
	} else if int16(f.SequenceNumber-d.seq) > 0 {
		d.stall = max(d.stall, now.Sub(d.at)-media.Duration(int(int32(f.RTPTimestamp-d.ts))))
	}
	d.seq, d.ts, d.at = f.SequenceNumber, f.RTPTimestamp, now

	p := d.person
	if p.packets == 0 {
		p.first = now
	} else {
		p.gap = max(p.gap, now.Sub(p.last))
	}
	p.last = now
	p.packets++
	p.samples += len(f.PCM)
	for _, s := range f.PCM {
		p.peak = max(p.peak, s, -s)
	}
	if p.wav == nil {
		return
	}
	// On the call's time axis: silence where nothing came, beyond a ring's jitter.
	if behind := media.Samples(now.Sub(v.start)) - len(f.PCM) - p.wav.Samples(); behind > media.Samples(media.RingPrefill) {
		p.wav.WritePCM(make([]float32, behind))
	}
	p.wav.WritePCM(f.PCM)
}

// person is the account sender belongs to, new (with its WAV) if it was not heard before.
func (v *voices) person(sender types.JID) *person {
	user := v.user(sender)
	if user.IsEmpty() {
		user = sender.ToNonAD()
	}
	name := v.name(user)
	for _, p := range v.people {
		if p.name == name {
			return p
		}
	}
	ext := filepath.Ext(v.record)
	p := &person{name: name, path: fmt.Sprintf("%s-p%d%s", strings.TrimSuffix(v.record, ext), len(v.people)+1, ext)}
	v.people = append(v.people, p)
	wav, err := media.CreateWAV(p.path)
	if err != nil {
		v.log.Error().Err(err).Msg("cannot record this person")
		p.path = "not recorded"
	}
	p.wav = wav
	v.log.Info().Str("person", name).Str("record", p.path).Msg("first audio from this person")
	return p
}

// close finishes the WAVs and returns the table, r being the Leg's last roster. Its lines
// never fail: the M1 checks judge the call.
func (v *voices) close(r wa.Roster) probe.Verdict {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed = true
	out := probe.Verdict{{Info: true, Name: "people heard", What: fmt.Sprintf("%d, on %d devices; members' devices connected at most %d",
		len(v.people), len(v.devices), r.MaxConnected)}}
	for i, p := range v.people {
		if p.wav != nil {
			if err := p.wav.Close(); err != nil {
				v.log.Error().Err(err).Str("record", p.path).Msg("finishing recording")
			}
		}
		out = append(out, probe.Check{Info: true, Name: fmt.Sprintf("person %d", i+1), What: fmt.Sprintf(
			"%s: %d packets, %.1f s of audio from +%.1f s to +%.1f s, peak %.1f dBFS; longest gap %.2f s, longest stall %.2f s, "+
				"late or repeated %d; devices %d; %s",
			p.name, p.packets, media.Duration(p.samples).Seconds(), p.first.Sub(v.start).Seconds(), p.last.Sub(v.start).Seconds(),
			probe.DBFS(p.peak), p.gap.Seconds(), p.stall.Seconds(), p.late, p.devices, p.path)})
	}
	return out
}
