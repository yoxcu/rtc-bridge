package sig

import (
	"cmp"
	"math"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
)

// RTCP (SD16): inbound SRTCP is counted by packet type and the caller's sender reports
// kept; with RTCPReceiverReports we send a receiver report about its audio every 5 s
// after the accept (libwebrtc's audio interval). No SR. With video, whatever the mode,
// connVideo adds its feedback, the reports cover the peer's video and go every second, and
// ours are sender reports, by which the peer plays our audio and video in step.

// rtcpType is a packet's RTCP type (SR 200, RR 201, SDES 202, BYE 203, APP 204,
// RTPFB 205, PSFB 206, XR 207).
func rtcpType(p rtcp.Packet) uint8 {
	if h, ok := p.(interface{ Header() rtcp.Header }); ok {
		return uint8(h.Header().Type)
	}
	switch p.(type) {
	case *rtcp.SenderReport:
		return uint8(rtcp.TypeSenderReport)
	case *rtcp.ReceiverReport:
		return uint8(rtcp.TypeReceiverReport)
	case *rtcp.TransportLayerCC: // its Header is a field
		return uint8(rtcp.TypeTransportSpecificFeedback)
	}
	return 0
}

// rrState is RFC 3550's receiver statistics of the peer's audio (A.3, A.8).
type rrState struct {
	kHz           int64 // the RTP clock; 0 = audio's 48
	mu            sync.Mutex
	started       bool
	baseSeq       uint32
	maxSeq        uint16
	cycles        uint32
	received      uint32
	expectedPrior uint32
	receivedPrior uint32
	transit       int64
	haveTransit   bool
	jitter        float64 // in RTP ticks
	lsr           uint32  // the middle 32 bits of the last SR's NTP time
	lsrAt         time.Time
}

// update takes one inbound audio packet that arrived at at.
func (r *rrState) update(h rtp.Header, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.started {
		r.started, r.baseSeq, r.maxSeq = true, uint32(h.SequenceNumber), h.SequenceNumber
	} else if d := h.SequenceNumber - r.maxSeq; d != 0 && d < 0x8000 {
		if h.SequenceNumber < r.maxSeq {
			r.cycles += 1 << 16
		}
		r.maxSeq = h.SequenceNumber
	}
	r.received++
	arrival := at.UnixMicro() * cmp.Or(r.kHz, 48) / 1000
	transit := arrival - int64(h.Timestamp)
	if r.haveTransit {
		// The difference wraps with the 32-bit timestamp; fold it back.
		d := float64(int32(transit - r.transit))
		r.jitter += (math.Abs(d) - r.jitter) / 16
	}
	r.transit, r.haveTransit = transit, true
}

func (r *rrState) senderReport(sr *rtcp.SenderReport, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lsr, r.lsrAt = uint32(sr.NTPTime>>16), at
}

// now is the interarrival jitter as it stands.
func (r *rrState) now() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Duration(r.jitter / float64(cmp.Or(r.kHz, 48)) * float64(time.Millisecond))
}

// arrivals is the read loop's note of when the peer's audio came.
type arrivals struct {
	last time.Time // zero before the first packet
	base int64     // the first packet's arrival less its RTP time, in ticks
}

// take counts one packet of ticks48 that arrived at at.
func (a *arrivals) take(s *Stats, ts uint32, ticks48 int, at time.Time) {
	transit := at.UnixMicro()*48/1000 - int64(ts)
	if a.last.IsZero() {
		a.base = transit
	} else {
		s.ArrivalGap = max(s.ArrivalGap, at.Sub(a.last))
	}
	a.last = at
	// The difference wraps with the 32-bit timestamp; fold it back.
	delay := time.Duration(int32(transit-a.base)) * time.Millisecond / 48
	if len(s.Frames) == 0 {
		s.Frames = map[int]int{}
		s.DelayMin, s.DelayMax = delay, delay
	}
	s.DelayMin, s.DelayMax = min(s.DelayMin, delay), max(s.DelayMax, delay)
	s.Frames[ticks48/48]++
}

// peerReport takes what the peer reports about our audio.
func (s *Stats) peerReport(ours uint32, reports []rtcp.ReceptionReport) {
	for _, r := range reports {
		if r.SSRC == ours {
			s.PeerLoss = max(s.PeerLoss, float64(r.FractionLost)/256)
			s.PeerJitter = max(s.PeerJitter, time.Duration(r.Jitter)*time.Millisecond/48)
		}
	}
}

// report is the reception report for ssrc at now, and moves the interval on; false
// before the first packet.
func (r *rrState) report(ssrc uint32, now time.Time) (rtcp.ReceptionReport, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.started {
		return rtcp.ReceptionReport{}, false
	}
	extMax := r.cycles + uint32(r.maxSeq)
	expected := extMax - r.baseSeq + 1
	lost := int64(expected) - int64(r.received)
	expInt := expected - r.expectedPrior
	recInt := r.received - r.receivedPrior
	r.expectedPrior, r.receivedPrior = expected, r.received
	var fraction uint8
	if lostInt := int64(expInt) - int64(recInt); expInt > 0 && lostInt > 0 {
		fraction = uint8(min(255, lostInt<<8/int64(expInt)))
	}
	rep := rtcp.ReceptionReport{
		SSRC:               ssrc,
		FractionLost:       fraction,
		TotalLost:          uint32(max(-0x800000, min(0x7fffff, lost))) & 0xffffff,
		LastSequenceNumber: extMax,
		Jitter:             uint32(r.jitter),
		LastSenderReport:   r.lsr,
	}
	if !r.lsrAt.IsZero() {
		rep.Delay = uint32(now.Sub(r.lsrAt) * 65536 / time.Second)
	}
	return rep, true
}

// srState is what a sender report of ours needs: the last frame's RTP time and when its
// media reached the bridge. The peer aligns our streams by these times, so a delay of the
// bridge's own, which only audio has, must not count into them.
type srState struct {
	kHz     int64 // as rrState's
	mu      sync.Mutex
	started bool
	rtp     uint32
	at      time.Time
	packets uint32
	octets  uint32 // payload only
}

// sent takes one sent frame whose media reached the bridge at at.
func (s *srState) sent(rtp uint32, at time.Time, packets, octets int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started, s.rtp, s.at = true, rtp, at
	s.packets += uint32(packets)
	s.octets += uint32(octets)
}

// report is the sender report for ssrc at now, the RTP time carried on from the last
// frame's, as libwebrtc's (rtcp_sender.cc:355-375); false before the first frame.
func (s *srState) report(ssrc uint32, now time.Time) (*rtcp.SenderReport, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		return nil, false
	}
	return &rtcp.SenderReport{SSRC: ssrc, NTPTime: ntpTime(now),
		RTPTime:     s.rtp + uint32(now.Sub(s.at).Microseconds()*cmp.Or(s.kHz, 48)/1000),
		PacketCount: s.packets, OctetCount: s.octets}, true
}

// ntpTime is t as RFC 3550's 64-bit NTP timestamp: seconds since 1900 and their fraction.
func ntpTime(t time.Time) uint64 {
	const to1970 = 2_208_988_800
	return uint64(t.Unix()+to1970)<<32 | uint64(t.Nanosecond())<<32/uint64(time.Second)
}

// sendReports sends our reports every interval while the call has media.
func (p *pionConn) sendReports() {
	interval := p.cc.timers.rtcpInterval
	if p.video != nil {
		interval = p.cc.timers.videoReports
	}
	t := p.cc.clock.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-t.C():
			if err := p.sendRTCP(p.reports(p.cc.clock.Now())); err != nil {
				p.log.Debug().Err(err).Msg("signal RTCP report not sent")
				continue
			}
			p.count(func(s *Stats) { s.RTCPOut++ })
		}
	}
}

// reports is our compound report at now: our audio's receiver report or, with video and
// once audio went out, its sender report, and our video's sender report from its first
// frame on, also while the camera is off: the times stay right (media.VideoClock).
func (p *pionConn) reports(now time.Time) []rtcp.Packet {
	local := p.localAudioSSRC()
	var blocks []rtcp.ReceptionReport
	if p.cc.rtcp == RTCPReceiverReports {
		if rep, ok := p.rr.report(p.remoteAudioSSRC(), now); ok {
			blocks = append(blocks, rep)
		}
	}
	v := p.video
	if v == nil {
		return []rtcp.Packet{&rtcp.ReceiverReport{SSRC: local, Reports: blocks}}
	}
	if rep, ok := v.rr.report(v.remoteSSRC, now); ok {
		blocks = append(blocks, rep)
	}
	var out []rtcp.Packet
	if sr, ok := p.sr.report(local, now); ok {
		sr.Reports = blocks
		out = append(out, sr)
	} else {
		out = append(out, &rtcp.ReceiverReport{SSRC: local, Reports: blocks})
	}
	if sr, ok := v.sr.report(v.localSSRC, now); ok {
		out = append(out, sr)
	}
	return out
}
