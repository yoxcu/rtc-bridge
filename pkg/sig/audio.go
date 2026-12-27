package sig

import (
	"context"
	"crypto/rand"
	"encoding/binary"

	"github.com/pion/rtp"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// playDelay is how long Play's audio was in the bridge when it is pulled, for the sender
// reports: the Matrix mixer's ring holds 100, 120 or 140 ms before a pull of AudioFrame,
// by the phase of its 20 ms writes; this is the middle.
const playDelay = media.RingPrefill + AudioFrame/3

// audioSender is our audio (SD15): every 60 ms media.Pump pulls 960 samples from the
// call's Play source, and each frame becomes one Opus RTP packet. It runs only after
// the accept.
type audioSender struct {
	p     *pionConn
	enc   *media.OpusEncoder
	out   []byte
	ssrc  uint32
	seq   uint16
	ts    uint32
	first bool
	src   countingSource
}

func newAudioSender(p *pionConn) (*audioSender, error) {
	enc, err := media.NewOpusEncoderFrame(audioBitrate, AudioFrame)
	if err != nil {
		return nil, err
	}
	var r [6]byte
	_, _ = rand.Read(r[:])
	s := &audioSender{p: p, enc: enc, out: make([]byte, media.MaxOpusBytes), first: true,
		seq: binary.BigEndian.Uint16(r[:2]), ts: binary.BigEndian.Uint32(r[2:]),
		ssrc: p.localAudioSSRC(), src: countingSource{src: p.cc.play, p: p}}
	return s, nil
}

func (s *audioSender) run(ctx context.Context) {
	media.Pump(ctx, s.p.cc.clock, media.Samples(AudioFrame), &s.src, s)
}

// WritePCM implements media.Sink for the pump: one 60 ms frame.
func (s *audioSender) WritePCM(frame []float32) {
	n, err := s.enc.Encode(frame, s.out)
	if err != nil {
		s.p.log.Warn().Err(err).Msg("signal opus encode")
		return
	}
	h := rtp.Header{PayloadType: opusPT, SSRC: s.ssrc, SequenceNumber: s.seq, Timestamp: s.ts, Marker: s.first}
	s.seq++
	s.ts += audioTicks48
	s.first = false
	if err := s.p.sendRTP(h, s.out[:n]); err != nil {
		s.p.log.Debug().Err(err).Msg("signal audio packet not sent")
		return
	}
	s.p.sr.sent(h.Timestamp, s.p.cc.clock.Now().Add(-playDelay), 1, n)
	s.p.count(func(st *Stats) { st.TxPackets++ })
}

// countingSource counts the pulls where the call's source had nothing (TxSilent).
type countingSource struct {
	src media.Source
	p   *pionConn
}

func (c *countingSource) ReadPCM(dst []float32) bool {
	if c.src != nil && c.src.ReadPCM(dst) {
		return true
	}
	c.p.count(func(st *Stats) { st.TxSilent++ })
	return false
}
