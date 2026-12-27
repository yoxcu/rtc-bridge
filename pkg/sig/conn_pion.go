package sig

import (
	"context"
	"crypto/ecdh"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The fixed RTP parameters of a RingRTC 1:1 call: the caller's SSRCs are 1xxx and the
// callee's 2xxx, audio is +2 (rffi/peer_connection.cc:726-731); Opus is PT 102
// (rffi/peer_connection.cc:756-777); RTP data is PT 101 on SSRC 0xD both ways
// (rr/core/connection.rs:88-89).
const (
	callerAudioSSRC = 1002
	calleeAudioSSRC = 2002
	opusPT          = 102
	dataPT          = 101
	dataSSRC        = 0xD
)

// AudioFrame is the audio of one RTP packet on the wire, both ways (SD15): 60 ms Opus
// packets, ptime 60 in RingRTC's SDP. Stats.TxPackets counts packets of this length.
const AudioFrame = 60 * time.Millisecond

// The rest of the audio on the wire: the SDP's maxaveragebitrate; the RTP clock is
// 48 kHz whatever the codec rate.
const (
	audioBitrate  = 32000
	audioTicks48  = 2880 // RTP timestamp step per packet
	audioLatency  = 60 * time.Millisecond
	audioWindow   = 64        // pkg/lk's audioWindow: ~3.8 s of 60 ms packets
	maxBitrateBps = 2_000_000 // DataMode::Normal (rr/common/mod.rs:838-845)
	// maxDataSize is RingRTC's RTP data limit, 2 × size_of::<rtp_data::Message>()
	// (rr/core/connection.rs:1976-1985): 120 bytes for prost's struct of five
	// optional parts [I: the Rust layout], so 240; a real message is under 40.
	maxDataSize = 240
)

// pionConn is the real connection: a pion ICE agent, SRTP on its packets, RTP data and
// Opus audio.
type pionConn struct {
	cc     connConfig
	log    zerolog.Logger
	agent  *ice.Agent
	key    *ecdh.PrivateKey
	params ConnParams // our V4

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	conn   *ice.Conn // set by start, before the read loop
	wire   io.Writer // where protected packets go: conn (a capture in tests)

	// The send path: one function under one mutex owns the tx context, so its
	// rollover counters stay consistent (srtp/context.go:88).
	txMu  sync.Mutex
	tx    *srtp.Context
	txBuf []byte

	// RTP data (SD10, SD11): the accumulated state and the shared seq/ts counter.
	dataMu    sync.Mutex
	data      dataMessage
	dataCount uint32

	watch *iceWatch

	started  atomic.Bool // start ran
	media    atomic.Bool // the accept: audio flows both ways
	closed   atomic.Bool
	ready    atomic.Bool
	closeErr sync.Once

	sr srState // our audio's

	// The read loop's own.
	rx         *srtp.Context
	diag       keyDiagnosis
	diagBuf    [][]byte
	decrypted  bool // any packet authenticated
	lastDataTS uint32
	reorder    *media.Reorder
	stream     *media.OpusStream
	rr         rrState
	arrived    arrivals
	sound      bool       // the stream has just decoded its first sound
	video      *connVideo // nil = no video

	mu sync.Mutex // guards st
	st Stats
}

func newPionConn(cc connConfig) (connection, error) {
	shared := cc.local != nil && cc.local.key != nil
	key := (*ecdh.PrivateKey)(nil)
	if shared {
		key = cc.local.key
	} else {
		var err error
		if key, err = newKeyPair(); err != nil {
			return nil, err
		}
	}
	watch := newICEWatch()
	agent, err := newAgent(cc, &watch.sends)
	if err != nil {
		return nil, err
	}
	p := &pionConn{cc: cc, log: cc.log, agent: agent, key: key, watch: watch, reorder: media.NewReorder(audioLatency, audioWindow)}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	if p.stream, err = media.NewOpusStream(cc.audioOut); err != nil {
		_ = agent.Close()
		return nil, err
	}
	p.stream.OnSound = func() { p.sound = true }
	if cc.video != nil {
		p.video = newConnVideo(p, cc.video)
	}
	if shared {
		// newAgent set the shared credentials.
		p.params = cc.local.params
	} else {
		ufrag, pwd, err := agent.GetLocalUserCredentials()
		if err != nil {
			_ = agent.Close()
			return nil, err
		}
		// Every list carries VP8, so neither RingRTC's asymmetric nor its legacy path finds
		// an empty one (SR24); we send and take no video.
		p.params = ConnParams{PublicKey: key.PublicKey().Bytes(), Ufrag: ufrag, Pwd: pwd,
			Codecs: []VideoCodec{VP8}, Encode: []VideoCodec{VP8}, Decode: []VideoCodec{VP8}, MaxBitrate: maxBitrateBps}
	}

	err = errors.Join(
		agent.OnCandidate(func(c ice.Candidate) {
			defer guard.Recover(p.log, p.panicked)
			if c != nil && !p.closed.Load() {
				p.watch.local(c)
				p.log.Debug().Str("type", candidateKind(c)).Msg("signal local candidate")
				cc.events(connEvent{kind: evCandidate, opaque: marshalCandidate(c)})
			}
		}),
		agent.OnConnectionStateChange(func(s ice.ConnectionState) {
			defer guard.Recover(p.log, p.panicked)
			if st := mapICEState(s); st != 0 && st != iceClosed && !p.closed.Load() {
				p.iceChanged(st)
				cc.events(connEvent{kind: evICE, state: st})
			}
		}),
		agent.OnSelectedCandidatePairChange(func(l, r ice.Candidate) {
			defer guard.Recover(p.log, p.panicked)
			if !p.closed.Load() {
				cc.events(connEvent{kind: evPair, local: candidateKind(l), remote: candidateKind(r)})
			}
		}),
		agent.GatherCandidates(),
	)
	if err != nil {
		_ = agent.Close()
		return nil, fmt.Errorf("sig: ICE: %w", err)
	}
	if cc.local != nil && !shared {
		// The first connection of an outgoing call: its key and credentials are the call's.
		cc.local.key, cc.local.params = key, p.params
	}
	return p, nil
}

func (p *pionConn) local() ConnParams { return p.params }

// identities orders our and the peer's identity keys as the KDF takes them, the caller's
// first: the callee passes the offer's sender as the caller, the caller the answer's
// (rr/core/connection.rs:770-772, :870-872).
func (r role) identities(own, peer IdentityKey) (caller, callee IdentityKey) {
	if r == roleCaller {
		return own, peer
	}
	return peer, own
}

func (p *pionConn) start(remote ConnParams, peer IdentityKey) error {
	shared, err := sharedSecret(p.key, remote.PublicKey)
	if err != nil {
		return err
	}
	caller, callee := p.cc.role.identities(p.cc.identity, peer)
	offer, answer, err := expandKeys(shared, caller, callee)
	if err != nil {
		clear(shared)
		return err
	}
	tx, rx := p.cc.role.txRx(offer, answer)
	defer func() { offer.clear(); answer.clear(); tx.clear(); rx.clear() }()
	if p.tx, err = newTxContext(tx); err != nil {
		return err
	}
	if p.rx, err = newRxContext(rx); err != nil {
		return err
	}
	p.diag = keyDiagnosis{shared: shared, caller: caller, callee: callee, role: p.cc.role}

	if p.cc.role == roleCaller {
		p.conn, err = p.agent.StartDial(remote.Ufrag, remote.Pwd)
	} else {
		p.conn, err = p.agent.StartAccept(remote.Ufrag, remote.Pwd)
	}
	if err != nil {
		return fmt.Errorf("sig: ICE: %w", err)
	}
	p.wire = p.conn
	p.started.Store(true)
	p.spawn(p.readLoop)
	p.spawn(p.resendData)
	p.spawn(p.watchPairs)
	return nil
}

// spawn runs f on a goroutine that close waits for. Its panic ends the call.
func (p *pionConn) spawn(f func()) {
	p.wg.Go(func() {
		defer guard.Recover(p.log, p.panicked)
		f()
	})
}

// panicked tells the call of a panic on one of the connection's goroutines or pion's.
func (p *pionConn) panicked() { p.cc.events(connEvent{kind: evPanic}) }

func (p *pionConn) addRemote(c Candidate) error {
	pc, err := ice.UnmarshalCandidate(c.Line)
	if err != nil {
		return err
	}
	p.watch.remote(pc)
	return p.agent.AddRemoteCandidate(pc)
}

// accept is the callee's accept: {accepted, senderStatus, seqnum} by RTP data, then
// media both ways (SD10). The sender status is a voice client's natural state [I].
func (p *pionConn) accept() error {
	id := ptr(uint64(p.cc.callID))
	p.updateData(func(m *dataMessage) {
		m.accepted = &dataAccepted{id: id}
		m.senderStatus = &senderStatus{id: id, video: ptr(false), audio: ptr(true)}
	})
	p.startMedia()
	return nil
}

func (p *pionConn) hangup(t HangupType, device DeviceID) {
	h := &dataHangup{id: ptr(uint64(p.cc.callID)), typ: ptr(int32(t))}
	if t != HangupNormal {
		h.device = ptr(uint32(device))
	}
	p.updateData(func(m *dataMessage) { m.hangup = h })
}

// startMedia opens the inbound audio gate and starts our sender: the callee's at its
// accept, the caller's once the peer's accepted came.
func (p *pionConn) startMedia() {
	if p.media.Swap(true) {
		return
	}
	snd, err := newAudioSender(p)
	if err != nil {
		p.log.Error().Err(err).Msg("signal audio sender")
		return
	}
	p.spawn(func() { snd.run(p.ctx) })
	if p.video != nil {
		p.spawn(p.video.feedback)
	}
	if p.cc.rtcp == RTCPReceiverReports || p.video != nil {
		p.spawn(p.sendReports)
	}
}

func (p *pionConn) close() {
	if p.closed.Swap(true) {
		return
	}
	p.cancel()
	p.watch.stop()
	// Graceful: it waits for pion's callback goroutines, which never block on a call
	// that takes no more input.
	if err := p.agent.GracefulClose(); err != nil {
		p.log.Debug().Err(err).Msg("signal ICE close")
	}
	p.wg.Wait()
	p.diag.clear()
	p.key = nil // our pointer only; a shared key's other holders keep theirs (SD58)
}

func (p *pionConn) stats() Stats {
	s := p.takeStats()
	s.Jitter = p.rr.now()
	s.Reorder = p.reorder.Take()
	s.Stream = p.stream.Take()
	if p.video != nil {
		s.Video.Rx = p.video.asm.Take()
		ro := p.video.reorder.Take()
		s.Video.Rx.Filled, s.Video.Rx.Dup = ro.Filled, ro.Dup
	}
	return s
}

func (p *pionConn) takeStats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.st
	p.st = Stats{}
	return s
}

func (p *pionConn) count(f func(s *Stats)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f(&p.st)
}

// sendRTP protects and sends one RTP packet; errors before ICE has a pair are normal.
func (p *pionConn) sendRTP(h rtp.Header, payload []byte) error {
	h.Version = 2
	raw, err := (&rtp.Packet{Header: h, Payload: payload}).Marshal()
	if err != nil {
		return err
	}
	p.txMu.Lock()
	defer p.txMu.Unlock()
	if p.tx == nil {
		return errors.New("sig: no SRTP context yet")
	}
	p.txBuf, err = p.tx.EncryptRTP(p.txBuf[:0], raw, nil)
	if err != nil {
		return err
	}
	_, err = p.wire.Write(p.txBuf)
	return err
}

// sendRTCP protects and sends one compound RTCP packet.
func (p *pionConn) sendRTCP(pkts []rtcp.Packet) error {
	raw, err := rtcp.Marshal(pkts)
	if err != nil {
		return err
	}
	p.txMu.Lock()
	defer p.txMu.Unlock()
	p.txBuf, err = p.tx.EncryptRTCP(p.txBuf[:0], raw, nil)
	if err != nil {
		return err
	}
	_, err = p.wire.Write(p.txBuf)
	return err
}

// readLoop demultiplexes what ICE delivers (STUN never reaches it: pion consumes it).
// The read deadline is the Reorders' earlier one, so a held packet is released on time when
// nothing else arrives, as in pkg/lk's reader.
func (p *pionConn) readLoop() {
	buf := make([]byte, 1500)
	for {
		dl, held := p.reorder.Deadline()
		if p.video != nil {
			if v, ok := p.video.reorder.Deadline(); ok && (!held || v.Before(dl)) {
				dl = v
			}
		}
		_ = p.conn.SetReadDeadline(dl)
		n, err := p.conn.Read(buf)
		var ne net.Error
		switch {
		case err == nil:
		case errors.As(err, &ne) && ne.Timeout():
			now := time.Now()
			p.writeAudio(p.reorder.Expire(now))
			if p.video != nil {
				p.video.write(p.video.reorder.Expire(now), now)
			}
			continue
		default:
			return // the agent closed
		}
		pkt := buf[:n]
		// RFC 7983: 128-191 is RTP or RTCP; RFC 5761 §4: RTCP if the PT byte is 192-223.
		if n < 12 || pkt[0] < 128 || pkt[0] > 191 {
			continue
		}
		if pkt[1] >= 192 && pkt[1] <= 223 {
			p.readRTCP(pkt)
		} else {
			p.readRTP(pkt)
		}
	}
}

func (p *pionConn) localAudioSSRC() uint32 {
	if p.cc.role == roleCaller {
		return callerAudioSSRC
	}
	return calleeAudioSSRC
}

func (p *pionConn) remoteAudioSSRC() uint32 {
	if p.cc.role == roleCaller {
		return calleeAudioSSRC
	}
	return callerAudioSSRC
}

func (p *pionConn) readRTP(pkt []byte) {
	var h rtp.Header
	plain, err := p.rx.DecryptRTP(nil, pkt, &h)
	if err != nil {
		if errors.Is(err, srtp.ErrFailedToVerifyAuthTag) {
			p.count(func(s *Stats) { s.SRTPFail++ })
			p.collectForDiagnosis(h, pkt)
		}
		return // duplicates and malformed packets go silently
	}
	p.decrypted = true
	var rp rtp.Packet
	if err := rp.Unmarshal(plain); err != nil {
		return
	}
	stream := Stream{SSRC: h.SSRC, PT: h.PayloadType}
	p.count(func(s *Stats) {
		if s.In == nil {
			s.In = map[Stream]int{}
		}
		s.In[stream]++
	})
	switch {
	case h.SSRC == p.remoteAudioSSRC() && h.PayloadType == opusPT:
		p.readAudio(rp)
	case h.SSRC == dataSSRC && h.PayloadType == dataPT:
		p.readData(rp)
	case p.video != nil && p.video.owns(h.SSRC):
		p.video.read(rp, time.Now())
	}
}

// collectForDiagnosis keeps the first failed packets of the streams we expect; if all
// of them fail, SD13 runs once on them.
func (p *pionConn) collectForDiagnosis(h rtp.Header, pkt []byte) {
	if p.decrypted || p.diag.shared == nil || (h.SSRC != p.remoteAudioSSRC() && h.SSRC != dataSSRC) {
		return
	}
	p.diagBuf = append(p.diagBuf, append([]byte(nil), pkt...))
	if len(p.diagBuf) < diagnosisPackets {
		return
	}
	text := p.diag.run(p.diagBuf)
	p.diagBuf = nil
	p.diag.clear()
	p.cc.events(connEvent{kind: evDiagnosis, text: text})
}

func (p *pionConn) readAudio(rp rtp.Packet) {
	now := time.Now()
	p.rr.update(rp.Header, now)
	if !p.media.Load() {
		// RingRTC's callee plays nothing before its accept (rr/core/connection.rs:931).
		p.count(func(s *Stats) { s.EarlyAudio++ })
		return
	}
	pl := rp.Payload
	p.count(func(s *Stats) {
		if s.OpusMin == 0 || len(pl) < s.OpusMin {
			s.OpusMin = len(pl)
		}
		s.OpusMax = max(s.OpusMax, len(pl))
		p.arrived.take(s, rp.Timestamp, media.OpusPacketTicks48(pl), now)
		if media.OpusHasLBRR(pl) {
			s.LBRR++
		}
		// Code 3 (TOC & 3) with the padding flag in the frame count byte (RFC 6716 §3.2.5).
		if len(pl) >= 2 && pl[0]&3 == 3 && pl[1]&0x40 != 0 {
			s.Padded++
		}
	})
	// The payload aliases the read buffer, and the Reorder may hold it.
	pkt := media.RTPPacket{Seq: rp.SequenceNumber, TS: rp.Timestamp, Payload: append([]byte(nil), pl...)}
	p.writeAudio(p.reorder.Push(pkt, now))
}

func (p *pionConn) writeAudio(out []media.Ordered) {
	for _, o := range out {
		p.stream.Write(o)
		if len(o.Payload) > 0 && !p.ready.Swap(true) {
			p.cc.events(connEvent{kind: evReady})
		}
		if p.sound {
			p.sound = false
			p.cc.events(connEvent{kind: evSound})
		}
	}
}

// readData applies RingRTC's receive rules to an RTP data packet: a timestamp lower
// than the last is dropped, an equal one kept (old clients repeat it), and so are empty
// or oversized payloads (rr/core/connection.rs:2362-2389, :1976-1985).
func (p *pionConn) readData(rp rtp.Packet) {
	if rp.Timestamp < p.lastDataTS {
		return
	}
	p.lastDataTS = rp.Timestamp
	if len(rp.Payload) == 0 || len(rp.Payload) > maxDataSize {
		p.count(func(s *Stats) { s.DataErrors++ })
		return
	}
	m, err := decodeDataMessage(rp.Payload)
	if err != nil {
		p.count(func(s *Stats) { s.DataErrors++ })
		return
	}
	p.count(func(s *Stats) { s.DataIn++ })
	p.cc.events(connEvent{kind: evData, data: m})
}

func (p *pionConn) readRTCP(pkt []byte) {
	plain, err := p.rx.DecryptRTCP(nil, pkt, nil)
	if err != nil {
		if errors.Is(err, srtp.ErrFailedToVerifyAuthTag) {
			p.count(func(s *Stats) { s.SRTCPFail++ })
		}
		return
	}
	pkts, err := rtcp.Unmarshal(plain)
	if err != nil {
		return
	}
	now := time.Now()
	p.count(func(s *Stats) {
		if s.RTCPIn == nil {
			s.RTCPIn = map[uint8]int{}
		}
		for _, r := range pkts {
			s.RTCPIn[rtcpType(r)]++
			switch r := r.(type) {
			case *rtcp.SenderReport:
				s.peerReport(p.localAudioSSRC(), r.Reports)
			case *rtcp.ReceiverReport:
				s.peerReport(p.localAudioSSRC(), r.Reports)
			}
		}
	})
	for _, r := range pkts {
		if sr, ok := r.(*rtcp.SenderReport); ok && sr.SSRC == p.remoteAudioSSRC() {
			p.rr.senderReport(sr, now)
		}
		if p.video != nil {
			p.video.readRTCP(r, now)
		}
	}
}

// updateData merges a change into the accumulated RTP data state, bumps its seqnum and
// sends it (rr/core/connection.rs:1537-1555).
func (p *pionConn) updateData(f func(m *dataMessage)) {
	p.sendData(p.dataState(func(m *dataMessage) {
		f(m)
		m.seqnum = ptr(valueOr(m.seqnum) + 1)
	}))
}

// dataState is the accumulated state on the wire after f changed it; nil while it is empty.
func (p *pionConn) dataState(f func(m *dataMessage)) []byte {
	p.dataMu.Lock()
	defer p.dataMu.Unlock()
	f(&p.data)
	if p.data == (dataMessage{}) {
		return nil
	}
	return p.data.encode()
}

func valueOr(v *uint64) uint64 {
	if v == nil {
		return 0
	}
	return *v
}

// sendData sends one RTP data packet. Its sequence number and timestamp are one counter
// from 1, the "heartbeat ticks" (rr/core/connection.rs:1571-1605); no marker. A failed
// send is not an error: the state goes again within a second.
func (p *pionConn) sendData(payload []byte) {
	if !p.started.Load() {
		return
	}
	p.dataMu.Lock()
	p.dataCount++
	n := p.dataCount
	p.dataMu.Unlock()
	h := rtp.Header{PayloadType: dataPT, SSRC: dataSSRC, SequenceNumber: uint16(n), Timestamp: n}
	if err := p.sendRTP(h, payload); err != nil {
		p.log.Debug().Err(err).Msg("signal RTP data not sent")
		return
	}
	p.count(func(s *Stats) { s.DataOut++ })
}

// resendData re-sends the accumulated state every second while it is not empty
// (rr/core/connection.rs:65-72, send_latest_rtp_data_message).
func (p *pionConn) resendData() {
	t := p.cc.clock.NewTicker(p.cc.timers.dataResend)
	defer t.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-t.C():
			if payload := p.dataState(func(*dataMessage) {}); payload != nil {
				p.sendData(payload)
			}
		}
	}
}
