package sig

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/pion/interceptor/pkg/twcc"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Video (SG6): VP8 both ways, encoded, never decoded. RingRTC's SDP has both video
// m-lines in every call, so a camera needs no renegotiation: the sender's packets and
// its SenderStatus are enough (p2p-protocol §4.3). We list only VP8, so the peer sends
// it. Config.Video switches all of this on; without it a call ignores video, as before.

// The fixed video parameters (rffi/peer_connection.cc:726-731, constants.h:14-29): video
// is the side's base SSRC +3 and its retransmissions +13.
const (
	callerVideoSSRC = 1003
	calleeVideoSSRC = 2003
	callerRTXSSRC   = 1013
	calleeRTXSSRC   = 2013

	vp8PT    = 108
	vp8RTXPT = 118
	redPT    = 120
	redRTXPT = 121
	ulpfecPT = 122

	extTransportCC = 1
	extOrientation = 4 // CVO
)

const (
	// videoPayload is the VP8 bytes per packet of ours: with the headers, the SRTP tag
	// and a TURN channel's overhead it stays under a 1280-byte path.
	videoPayload = 1100
	// videoHistory is how many of our packets stay for retransmission: about 4 s at
	// 2 Mbit/s.
	videoHistory = 1024
	// maxNACKGap: a larger jump of the sequence is a restart, not a loss.
	maxNACKGap = media.VP8Window
	// maxNACKSeqs is how many packets one NACK round asks for; a longer list means the
	// stream is lost, and the assembler's PLI repairs it.
	maxNACKSeqs = 256
	// resendAfter is how long a packet we sent again is not sent once more: libwebrtc's
	// one round trip (rtp_packet_history.cc VerifyRtt), without an estimate of it.
	resendAfter = 50 * time.Millisecond
)

// The limits of what a side sends, beside the data modes' (rr/core/connection.rs:259-263).
const (
	minSendBps     = 30_000
	relayedSendBps = 1_000_000
)

// VideoHandler is where a call's video events go. Frame and KeyRequest run on the call's
// read goroutine, Camera on the call's own; Bitrate runs on both and in SetVideo. One runs
// at a time. They must not block or call back into the Call, but for RequestKeyframe.
type VideoHandler struct {
	Frame      func(media.VideoFrame) // the peer's frames, whole, from a key frame on
	KeyRequest func()                 // the peer wants a key frame of ours
	// Camera is the peer's camera going on or off by its SenderStatus: each change, the
	// first from off. A handler set later is not told the state.
	Camera func(on bool)
	// Bitrate is the most we should send, all media together, in bit/s, by our data mode,
	// the peer's stated limit and a relay, not by its REMBs: called when the handler is set
	// and at each change. Nothing here enforces it.
	Bitrate func(bps int)
}

// videoHooks holds a call's VideoHandler, which may come after its connections, and what
// it is told: the peer's camera and the send limit.
type videoHooks struct {
	mu     sync.Mutex // held across a call, so a replaced handler is never called again
	h      VideoHandler
	fresh  bool // h has had no frame yet: its first must be a key frame
	camera bool // the peer's camera is on
	limit  sendLimit
	told   int // the limit h knows; 0 = none
}

// sendLimit is what bounds our bitrate, as RingRTC's BandwidthController takes it: the
// stated limits only. A REMB is a measurement of what already comes (VideoStats.REMB).
type sendLimit struct {
	remote  *uint64 // the peer's V4 max_bitrate_bps, then its latest ReceiverStatus; nil = not stated
	relayed bool    // the selected pair has a relay candidate
}

// bps is the least of our own data mode's rate and the limits that apply.
func (l sendLimit) bps() int {
	n := uint64(maxBitrateBps)
	if l.remote != nil {
		n = min(n, *l.remote)
	}
	if l.relayed {
		n = min(n, relayedSendBps)
	}
	return int(max(n, minSendBps))
}

func (v *videoHooks) set(h VideoHandler) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.h, v.fresh, v.told = h, true, 0
	v.tell()
}

// setLimit changes the send limit. Not under Call.mu, which the handler may take.
func (v *videoHooks) setLimit(f func(l *sendLimit)) {
	v.mu.Lock()
	defer v.mu.Unlock()
	f(&v.limit)
	v.tell()
}

func (v *videoHooks) tell() {
	if bps := v.limit.bps(); v.h.Bitrate != nil && bps != v.told {
		v.told = bps
		v.h.Bitrate(bps)
	}
}

func (v *videoHooks) deliver(f media.VideoFrame) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.h.Frame == nil || v.fresh && !f.Key() {
		return false // the assembler asks for a key frame
	}
	v.fresh = false
	v.h.Frame(f)
	return true
}

// setCamera takes the peer's camera state. Not under Call.mu, as setLimit.
func (v *videoHooks) setCamera(on bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if on == v.camera {
		return
	}
	v.camera = on
	if v.h.Camera != nil {
		v.h.Camera(on)
	}
}

func (v *videoHooks) paused() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.h.Frame == nil
}

func (v *videoHooks) keyRequest() {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.h.KeyRequest != nil {
		v.h.KeyRequest()
	}
}

// The errors of the video methods.
var (
	ErrNoVideo     = errors.New("sig: the endpoint has no video (Config.Video)")
	ErrNotAccepted = errors.New("sig: the call is not accepted")
)

// SetVideo sets where the call's video goes; the zero handler drops it.
func (c *Call) SetVideo(h VideoHandler) { c.videoIO.set(h) }

// SetCamera tells the peer that our camera is on or off (SenderStatus): its client shows
// our video only while it is on.
func (c *Call) SetCamera(on bool) error {
	conn, err := c.videoConn()
	if err != nil {
		return err
	}
	conn.setCamera(on)
	return nil
}

// SendVideo sends one VP8 frame of ours. Its RTPTime is the 90 kHz time on the wire (any
// base). At, when it reached the bridge (zero = now), is for lip sync: the sender reports
// align it with our audio by it. Orientation is not sent. One sender at a time.
func (c *Call) SendVideo(f media.VideoFrame) error {
	conn, err := c.videoConn()
	if err != nil {
		return err
	}
	return conn.sendVideo(f)
}

// RequestKeyframe asks the peer for a key frame, with its next packet. Never blocks.
func (c *Call) RequestKeyframe() {
	if conn, err := c.videoConn(); err == nil {
		conn.requestKeyframe()
	}
}

// videoConn is the accepted call's connection.
func (c *Call) videoConn() (connection, error) {
	if !c.cfg.Video {
		return nil, ErrNoVideo
	}
	select {
	case <-c.stopped:
		return nil, ErrEnded
	default:
	}
	select {
	case <-c.accepted:
	default:
		return nil, ErrNotAccepted
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statConn, nil
}

// VideoStats are a call's video counters since the previous Stats call.
type VideoStats struct {
	Rx          media.VP8RxStats // the peer's video, assembled
	RxBytes     int              // VP8 payload received, retransmissions included
	RED, FEC    int              // packets in RED, and those that were ULPFEC (ignored)
	RTX         int              // retransmitted packets received
	Unknown     int              // packets of another payload type or an unreadable RED
	NACKed      int              // packets we asked for, repeats included
	TWCC        int              // transport-wide feedback packets sent
	Orientation int              // the last frame's

	TxFrames, TxPackets, TxBytes int
	TxRTX                        int // our packets sent again on a NACK
	TxMissed                     int // NACKed packets we no longer had
	KeyRequests                  int // PLIs and FIRs from the peer
	// REMB is the peer's latest estimate for our video, in bit/s; 0 = none came. We send no
	// transport-cc extension, so its libwebrtc estimates from what it receives, and the
	// value follows what we send: it is no limit.
	REMB int
}

// Add folds b, a later interval's, into s.
func (s *VideoStats) Add(b VideoStats) {
	s.Rx.Add(b.Rx)
	s.RxBytes += b.RxBytes
	s.RED += b.RED
	s.FEC += b.FEC
	s.RTX += b.RTX
	s.Unknown += b.Unknown
	s.NACKed += b.NACKed
	s.TWCC += b.TWCC
	if b.Rx.Frames > 0 {
		s.Orientation = b.Orientation
	}
	s.TxFrames += b.TxFrames
	s.TxPackets += b.TxPackets
	s.TxBytes += b.TxBytes
	s.TxRTX += b.TxRTX
	s.TxMissed += b.TxMissed
	s.KeyRequests += b.KeyRequests
	if b.REMB > 0 {
		s.REMB = b.REMB
	}
}

// connVideo is a connection's video. The receive path belongs to the read loop; mu
// guards what the feedback goroutine shares with it.
type connVideo struct {
	p     *pionConn
	hooks *videoHooks

	localSSRC, localRTX   uint32
	remoteSSRC, remoteRTX uint32

	reorder *media.Reorder
	asm     *media.VP8Assembler
	rr      rrState
	sr      srState        // our video's
	cvo     map[uint32]int // by RTP timestamp: the rotation of frames not handed on yet

	mu    sync.Mutex
	began time.Time
	twcc  *twcc.Recorder
	nack  nackList

	tx videoTx
}

func newConnVideo(p *pionConn, hooks *videoHooks) *connVideo {
	v := &connVideo{p: p, hooks: hooks, reorder: media.NewReorder(media.VP8Latency, media.VP8Window),
		asm: media.NewVP8Assembler(), cvo: map[uint32]int{}, began: time.Now(), rr: rrState{kHz: 90}, sr: srState{kHz: 90},
		localSSRC: calleeVideoSSRC, localRTX: calleeRTXSSRC, remoteSSRC: callerVideoSSRC, remoteRTX: callerRTXSSRC}
	if p.cc.role == roleCaller {
		v.localSSRC, v.localRTX, v.remoteSSRC, v.remoteRTX = v.remoteSSRC, v.remoteRTX, v.localSSRC, v.localRTX
	}
	v.twcc = twcc.NewRecorder(v.localSSRC)
	v.asm.Deliver, v.asm.Paused = v.deliver, hooks.paused
	v.asm.Repairing = func() bool { _, held := v.reorder.Deadline(); return held }
	v.asm.PLI = func() error {
		return p.sendRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{SenderSSRC: v.localSSRC, MediaSSRC: v.remoteSSRC}})
	}
	v.asm.Log, v.asm.Name = p.log, "signal video"
	v.tx.init()
	return v
}

// locked runs f under mu, which a panic in it leaves unlocked: the call's end waits for the
// goroutines that take it.
func (v *connVideo) locked(f func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	f()
}

// owns reports whether ssrc is the peer's video or its retransmissions.
func (v *connVideo) owns(ssrc uint32) bool { return ssrc == v.remoteSSRC || ssrc == v.remoteRTX }

// read takes one authenticated video packet. Before the accept it only acknowledges it,
// as audio is dropped then.
func (v *connVideo) read(rp rtp.Packet, now time.Time) {
	if ext := rp.GetExtension(extTransportCC); len(ext) == 2 {
		// One counter over the stream and its retransmissions. libwebrtc's sender takes
		// packets without this feedback as still on their way and throttles (SR5).
		v.locked(func() { v.twcc.Record(rp.SSRC, binary.BigEndian.Uint16(ext), now.Sub(v.began).Microseconds()) })
	}
	if !v.p.media.Load() {
		return
	}
	if v.asm.Since.IsZero() {
		v.asm.Since = now
	}
	pt, seq, pl := rp.PayloadType, rp.SequenceNumber, rp.Payload
	if rp.SSRC == v.remoteRTX {
		// RFC 4588: the original sequence number, then the original payload. A probe is
		// padding only.
		if len(pl) < 2 {
			return
		}
		seq, pl = binary.BigEndian.Uint16(pl), pl[2:]
		switch pt {
		case vp8RTXPT:
			pt = vp8PT
		case redRTXPT:
			pt = redPT
		}
		v.p.count(func(s *Stats) { s.Video.RTX++ })
	} else {
		v.rr.update(rp.Header, now)
	}
	red, fec, unknown := pt == redPT, false, false
	if red && len(pl) > 0 {
		// RFC 2198; libwebrtc's video sender puts one block in a packet, whose header is
		// its payload type alone.
		if pl[0]&0x80 != 0 {
			pt = 0
		} else {
			pt, pl = pl[0], pl[1:]
		}
	}
	switch {
	case len(pl) == 0: // padding
	case pt == ulpfecPT:
		// FEC shares the stream's sequence, so it counts as received, without a payload.
		fec, pl = true, nil
	case pt != vp8PT:
		unknown, pl = true, nil
	}
	v.p.count(func(s *Stats) {
		s.Video.RxBytes += len(pl)
		s.Video.RED += count(red)
		s.Video.FEC += count(fec)
		s.Video.Unknown += count(unknown)
	})
	if len(pl) > 0 && rp.Marker {
		// libwebrtc puts CVO on a frame's last packet, and leaves it out for upright
		// (rtp_sender_video.cc:395-402).
		if ext := rp.GetExtension(extOrientation); len(ext) == 1 && ext[0]&3 != 0 {
			if len(v.cvo) > maxNACKGap {
				clear(v.cvo) // frames that were never handed on
			}
			v.cvo[rp.Timestamp] = int(ext[0] & 3)
		}
	}
	var lost []uint16
	v.locked(func() { lost = v.nack.received(seq, now) })
	v.sendNACK(lost)
	v.write(v.reorder.Push(media.RTPPacket{Seq: seq, TS: rp.Timestamp, Marker: rp.Marker, Payload: slices.Clone(pl)}, now), now)
}

func count(b bool) int {
	if b {
		return 1
	}
	return 0
}

// write hands on what the Reorder released. If the next frame it holds follows the last
// one, the hole before it held no video: a lost ULPFEC packet, which libwebrtc never
// retransmits (ulpfec_generator.cc), so the frame does not wait for it.
func (v *connVideo) write(out []media.Ordered, now time.Time) {
	for {
		for _, o := range out {
			v.asm.Write(o)
		}
		head, ok := v.reorder.FirstHeld()
		if !ok || !v.asm.Continues(head.Payload) {
			return
		}
		v.locked(func() { v.nack.skip(head.Seq) })
		out = v.reorder.Release(head.Seq, now)
	}
}

// deliver is the assembler's: it adds the frame's rotation.
func (v *connVideo) deliver(f media.VideoFrame) bool {
	f.Orientation = v.cvo[f.RTPTime]
	delete(v.cvo, f.RTPTime)
	v.p.count(func(s *Stats) { s.Video.Orientation = f.Orientation })
	return v.hooks.deliver(f)
}

// feedback sends the transport-wide feedback and repeats the NACKs every interval while
// the call has media.
func (v *connVideo) feedback() {
	t := v.p.cc.clock.NewTicker(v.p.cc.timers.videoFeedback)
	defer t.Stop()
	for {
		select {
		case <-v.p.ctx.Done():
			return
		case <-t.C():
		}
		var fb []rtcp.Packet
		var lost []uint16
		v.locked(func() { fb, lost = v.twcc.BuildFeedbackPacket(), v.nack.again(time.Now()) })
		if len(fb) > 0 {
			if err := v.p.sendRTCP(fb); err != nil {
				v.p.log.Debug().Err(err).Msg("signal transport feedback not sent")
			} else {
				v.p.count(func(s *Stats) { s.Video.TWCC += len(fb) })
			}
		}
		v.sendNACK(lost)
	}
}

func (v *connVideo) sendNACK(seqs []uint16) {
	if len(seqs) == 0 {
		return
	}
	err := v.p.sendRTCP([]rtcp.Packet{&rtcp.TransportLayerNack{SenderSSRC: v.localSSRC, MediaSSRC: v.remoteSSRC,
		Nacks: rtcp.NackPairsFromSequenceNumbers(seqs)}})
	if err != nil {
		v.p.log.Debug().Err(err).Msg("signal NACK not sent")
		return
	}
	v.p.count(func(s *Stats) { s.Video.NACKed += len(seqs) })
}

// readRTCP takes the peer's feedback on our video and its sender reports.
func (v *connVideo) readRTCP(pkt rtcp.Packet, now time.Time) {
	wantKey := false
	switch r := pkt.(type) {
	case *rtcp.SenderReport:
		if r.SSRC == v.remoteSSRC {
			v.rr.senderReport(r, now)
		}
	case *rtcp.TransportLayerNack:
		if r.MediaSSRC == v.localSSRC {
			for _, n := range r.Nacks {
				for _, seq := range n.PacketList() {
					v.resend(seq, now)
				}
			}
		}
	case *rtcp.ReceiverEstimatedMaximumBitrate:
		// Not from a device that did not accept.
		if v.p.media.Load() && slices.Contains(r.SSRCs, v.localSSRC) {
			bps := int(min(r.Bitrate, maxBitrateBps))
			v.p.count(func(s *Stats) { s.Video.REMB = bps })
		}
	case *rtcp.PictureLossIndication:
		wantKey = r.MediaSSRC == v.localSSRC
	case *rtcp.FullIntraRequest:
		wantKey = slices.ContainsFunc(r.FIR, func(e rtcp.FIREntry) bool { return e.SSRC == v.localSSRC })
	}
	if wantKey {
		v.p.count(func(s *Stats) { s.Video.KeyRequests++ })
		v.hooks.keyRequest()
	}
}

// missing is a packet that has not come.
type missing struct {
	seq         uint16
	since, last time.Time // when its hole was seen, and when it was NACKed last
}

// nackList is the holes of the peer's video that a retransmission may still fill: each
// is asked for at once, then every nackRepeat, until the Reorder gives it up.
type nackList struct {
	started bool
	highest uint16
	open    []missing
	stale   int // consecutive packets far behind highest
}

// nackRepeat is the time a retransmission gets before it is asked for again.
const nackRepeat = 100 * time.Millisecond

// received takes the next packet's sequence number and returns the ones it shows to be
// missing.
func (n *nackList) received(seq uint16, now time.Time) []uint16 {
	d := seq - n.highest
	if d >= 0x8000 && -d >= maxNACKGap {
		n.stale++
	} else {
		n.stale = 0
	}
	switch {
	case !n.started || d < 0x8000 && d > maxNACKGap || n.stale >= media.StaleResync:
		// The Reorder takes a sequence that restarts behind after as many packets.
		n.started, n.highest, n.open, n.stale = true, seq, nil, 0
		return nil
	case d == 0:
		return nil
	case d >= 0x8000:
		n.open = slices.DeleteFunc(n.open, func(m missing) bool { return m.seq == seq })
		return nil
	}
	var lost []uint16
	for s := n.highest + 1; s != seq; s++ {
		n.open = append(n.open, missing{seq: s, since: now, last: now})
		lost = append(lost, s)
	}
	n.highest = seq
	return lost[:min(len(lost), maxNACKSeqs)]
}

// skip forgets the holes before seq, which held no video.
func (n *nackList) skip(seq uint16) {
	n.open = slices.DeleteFunc(n.open, func(m missing) bool { return seq-m.seq < 0x8000 })
}

// again returns the ones to ask for again at now, and forgets those the Reorder has
// given up.
func (n *nackList) again(now time.Time) []uint16 {
	n.open = slices.DeleteFunc(n.open, func(m missing) bool { return now.Sub(m.since) >= media.VP8Latency })
	var lost []uint16
	for i := range n.open {
		if m := &n.open[i]; now.Sub(m.last) >= nackRepeat && len(lost) < maxNACKSeqs {
			m.last = now
			lost = append(lost, m.seq)
		}
	}
	return lost
}

// videoTx is our video's send state.
type videoTx struct {
	mu        sync.Mutex
	seq, rtx  uint16
	pictureID uint16
	sent      [videoHistory]sentPacket // by sequence number
}

type sentPacket struct {
	header  rtp.Header
	payload []byte    // nil = never used
	resent  time.Time // the last retransmission
}

func (t *videoTx) init() {
	var r [6]byte
	_, _ = rand.Read(r[:])
	t.seq, t.rtx, t.pictureID = binary.BigEndian.Uint16(r[:]), binary.BigEndian.Uint16(r[2:]), binary.BigEndian.Uint16(r[4:])
}

// vp8Payloads splits a frame into payloads of at most size bytes of it, each with a
// descriptor (RFC 7741 §4.2) that carries the 15-bit PictureID. pion's VP8Payloader
// leaves it out of its first frame, and libwebrtc then finds no reference for the second.
func vp8Payloads(frame []byte, pictureID uint16, size int) [][]byte {
	var out [][]byte
	for first := true; len(frame) > 0; first = false {
		n := min(size, len(frame))
		pl := make([]byte, 4, 4+n)
		pl[0], pl[1] = 0x80, 0x80 // X; I
		if first {
			pl[0] |= 0x10 // S: the partition's start
		}
		binary.BigEndian.PutUint16(pl[2:], 0x8000|pictureID)
		out = append(out, append(pl, frame[:n]...))
		frame = frame[n:]
	}
	return out
}

func (p *pionConn) sendVideo(f media.VideoFrame) error {
	v := p.video
	if v == nil {
		return ErrNoVideo
	}
	v.tx.mu.Lock()
	defer v.tx.mu.Unlock()
	pls := vp8Payloads(f.AU, v.tx.pictureID&0x7fff, videoPayload)
	if len(pls) == 0 {
		return nil
	}
	v.tx.pictureID++
	var failed error
	bytes := 0
	for i, pl := range pls {
		h := rtp.Header{PayloadType: vp8PT, SSRC: v.localSSRC, SequenceNumber: v.tx.seq, Timestamp: f.RTPTime,
			Marker: i == len(pls)-1}
		v.tx.sent[v.tx.seq%videoHistory] = sentPacket{header: h, payload: pl}
		v.tx.seq++
		// A failed packet is a loss to the peer: the rest of the frame goes on, and the
		// peer NACKs it.
		failed = errors.Join(failed, p.sendRTP(h, pl))
		bytes += len(pl)
	}
	at := f.At
	if at.IsZero() {
		at = p.cc.clock.Now()
	}
	v.sr.sent(f.RTPTime, at, len(pls), bytes)
	p.count(func(s *Stats) {
		s.Video.TxFrames++
		s.Video.TxPackets += len(pls)
		s.Video.TxBytes += bytes
	})
	return failed
}

// resend sends our packet seq again as a retransmission, unless it just did: a peer
// repeats its NACK while the last one is still on its way.
func (v *connVideo) resend(seq uint16, now time.Time) {
	v.tx.mu.Lock()
	defer v.tx.mu.Unlock()
	s := &v.tx.sent[seq%videoHistory]
	if s.payload == nil || s.header.SequenceNumber != seq {
		v.p.count(func(s *Stats) { s.Video.TxMissed++ })
		return
	}
	if now.Sub(s.resent) < resendAfter {
		return
	}
	s.resent = now
	h := s.header
	h.PayloadType, h.SSRC, h.SequenceNumber = vp8RTXPT, v.localRTX, v.tx.rtx
	v.tx.rtx++
	if err := v.p.sendRTP(h, append(binary.BigEndian.AppendUint16(nil, seq), s.payload...)); err == nil {
		v.p.count(func(s *Stats) { s.Video.TxRTX++ })
	}
}

func (p *pionConn) requestKeyframe() {
	if p.video != nil {
		p.video.asm.WantKey.Store(true)
	}
}

// setCamera changes our SenderStatus; a caller, which sends none for voice, gets its
// first one here.
func (p *pionConn) setCamera(on bool) {
	id := ptr(uint64(p.cc.callID))
	p.updateData(func(m *dataMessage) { m.senderStatus = &senderStatus{id: id, video: ptr(on), audio: ptr(true)} })
}
