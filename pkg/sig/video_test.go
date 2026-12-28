package sig

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// vp8Frame is a VP8 frame of n bytes; a key frame is 640×360.
func vp8Frame(key bool, n int, fill byte) []byte { return vp8test.Frame(key, 640, 360, n, fill) }

// frames collects a VideoHandler's frames and key frame requests.
type frames struct {
	mu   sync.Mutex
	got  []media.VideoFrame
	keys atomic.Int64
}

func (f *frames) handler() VideoHandler {
	return VideoHandler{Frame: func(v media.VideoFrame) {
		f.mu.Lock()
		f.got = append(f.got, v)
		f.mu.Unlock()
	}, KeyRequest: func() { f.keys.Add(1) }}
}

func (f *frames) all() []media.VideoFrame {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.got)
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(8 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timeout: %s", what)
		}
	}
}

// lossy drops the first transmission of every nth video packet it is written (by the
// clear SSRC in the header); retransmissions pass.
type lossy struct {
	w       io.Writer
	ssrc    uint32
	n       int
	seen    int
	dropped int
}

func (l *lossy) Write(b []byte) (int, error) {
	if len(b) > 12 && binary.BigEndian.Uint32(b[8:]) == l.ssrc && b[1]&0x7f == vp8PT {
		if l.seen++; l.seen%l.n == 0 {
			l.dropped++
			return len(b), nil
		}
	}
	return l.w.Write(b)
}

func (p *pionConn) lose(ssrc uint32, n int) *lossy {
	p.txMu.Lock()
	defer p.txMu.Unlock()
	l := &lossy{w: p.wire, ssrc: ssrc, n: n}
	p.wire = l
	return l
}

func acceptedLoop(t *testing.T, o loopOpts) (*loop, *Call) {
	t.Helper()
	l := newLoop(t, o)
	c := <-l.call
	if err := errors.Join(c.Proceed(), c.Accept()); err != nil {
		t.Fatal(err)
	}
	// Our accept reaches the caller before the call counts as accepted here.
	for _, side := range []<-chan struct{}{l.gotAccept, c.Accepted()} {
		select {
		case <-side:
		case <-time.After(10 * time.Second):
			t.Fatal("not accepted")
		}
	}
	return l, c
}

// Video both ways over a real connection that loses every seventh packet once: NACKs
// bring them back, and every frame arrives as it was sent, in order.
func TestLoopbackVideo(t *testing.T) {
	theirs, ours := &frames{}, &frames{}
	hooks := &videoHooks{}
	hooks.set(theirs.handler())
	l, c := acceptedLoop(t, loopOpts{video: hooks})
	c.SetVideo(ours.handler())
	lostIn, lostOut := l.caller.lose(callerVideoSSRC, 7), c.statConn.(*pionConn).lose(calleeVideoSSRC, 7)

	const n = 60
	var sent [][]byte
	for i := range n + 3 { // the last ones show the loss of the n-th's last packet
		size := 2500 + i
		if i == 0 {
			size = 20000
		}
		sent = append(sent, vp8Frame(i == 0, size, byte(i+2)))
		f := media.VideoFrame{Codec: media.VP8, AU: sent[i], RTPTime: uint32(1000 + 3000*i)}
		if err := errors.Join(l.caller.sendVideo(f), c.SendVideo(f)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for name, f := range map[string]*frames{"the caller's": ours, "ours": theirs} {
		waitFor(t, name+" frames", func() bool { return len(f.all()) >= n })
		for i, g := range f.all()[:n] {
			if !bytes.Equal(g.AU, sent[i]) || g.RTPTime != uint32(1000+3000*i) || g.Key() != (i == 0) {
				t.Fatalf("%s frame %d differs: %d bytes, ts %d, key %v", name, i, len(g.AU), g.RTPTime, g.Key())
			}
		}
	}
	if w, h, _ := ours.all()[0].Size(); w != 640 || h != 360 {
		t.Errorf("size %dx%d", w, h)
	}
	s, theirS := c.Stats().Video, l.caller.stats().Video
	t.Logf("lost in %d, out %d; ours %+v; the caller's %+v", lostIn.dropped, lostOut.dropped, s, theirS)
	if lostIn.dropped == 0 || lostOut.dropped == 0 || s.RTX < lostIn.dropped-1 || theirS.RTX < lostOut.dropped-1 || s.TxRTX == 0 {
		t.Error("the losses were not repaired by retransmissions")
	}
	if s.TxFrames != n+3 || s.Rx.Frames < n || s.Rx.KeyFrames != 1 || s.Rx.Lost != 0 {
		t.Errorf("counters: %+v", s)
	}
}

// What libwebrtc's sender adds: VP8 in RED, ULPFEC between the frames, CVO on the last
// packet and the transport-wide sequence number, which we acknowledge.
func TestLoopbackVideoLibwebrtc(t *testing.T) {
	ours := &frames{}
	l, c := acceptedLoop(t, loopOpts{video: &videoHooks{}})
	c.SetVideo(ours.handler())
	seq := uint16(65530) // it wraps
	send := func(pt uint8, ts uint32, marker bool, cvo byte, pl []byte) {
		h := rtp.Header{Version: 2, PayloadType: pt, SSRC: callerVideoSSRC, SequenceNumber: seq, Timestamp: ts, Marker: marker}
		if err := h.SetExtension(extTransportCC, binary.BigEndian.AppendUint16(nil, seq+100)); err != nil {
			t.Fatal(err)
		}
		if cvo != 0 {
			if err := h.SetExtension(extOrientation, []byte{cvo}); err != nil {
				t.Fatal(err)
			}
		}
		seq++
		if err := l.caller.sendRTP(h, pl); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 6 {
		pls := vp8Payloads(vp8Frame(i == 0, 2500, byte(i+2)), uint16(i), videoPayload)
		cvo := byte(0)
		if i >= 3 {
			cvo = 1 | 8 // 90°, the back camera
		}
		for j, pl := range pls {
			last := j == len(pls)-1
			rot := cvo
			if !last {
				rot = 0
			}
			send(redPT, uint32(3000*i), last, rot, append([]byte{vp8PT}, pl...))
		}
		send(redPT, uint32(3000*i), false, 0, append([]byte{ulpfecPT}, 1, 2, 3))
	}
	waitFor(t, "frames", func() bool { return len(ours.all()) == 6 })
	for i, f := range ours.all() {
		want := 0
		if i >= 3 {
			want = 1
		}
		if f.Orientation != want || !bytes.Equal(f.AU, vp8Frame(i == 0, 2500, byte(i+2))) {
			t.Errorf("frame %d: orientation %d, want %d; %d bytes", i, f.Orientation, want, len(f.AU))
		}
	}
	var s Stats
	waitFor(t, "transport feedback", func() bool { s.Add(c.Stats()); return s.Video.TWCC > 0 })
	if v := s.Video; v.FEC != 6 || v.RED != 24 || v.NACKed != 0 || v.Rx.PLIs != 0 || v.Orientation != 1 {
		t.Errorf("counters: %+v", v)
	}
	var theirs Stats
	waitFor(t, "feedback at the caller", func() bool { theirs.Add(l.caller.stats()); return theirs.RTCPIn[205] > 0 && theirs.RTCPIn[200] > 0 })
}

// The camera's state and the key frame requests, both ways; a stream that starts without
// a key frame is asked for one.
func TestLoopbackVideoSignals(t *testing.T) {
	theirs, ours := &frames{}, &frames{}
	hooks := &videoHooks{}
	hooks.set(theirs.handler())
	l, c := acceptedLoop(t, loopOpts{video: hooks})
	var peer atomic.Bool
	h := ours.handler()
	h.Camera = peer.Store
	c.SetVideo(h)
	video := func() string {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, m := range slices.Backward(l.dataIn) {
			if m.senderStatus != nil {
				return onOff(m.senderStatus.video) + "/" + onOff(m.senderStatus.audio)
			}
		}
		return ""
	}
	for _, on := range []bool{true, false} {
		if err := c.SetCamera(on); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "camera status", func() bool { return video() == onOff(&on)+"/on" })
		l.caller.setCamera(on)
		waitFor(t, "the caller's camera", func() bool { return peer.Load() == on })
	}
	_ = l.caller.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(false, 300, 2), RTPTime: 1})
	waitFor(t, "our PLI", func() bool { return theirs.keys.Load() == 1 })
	_ = l.caller.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 300, 3), RTPTime: 2})
	waitFor(t, "the key frame", func() bool { return len(ours.all()) == 1 })
	c.RequestKeyframe()
	_ = l.caller.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(false, 300, 4), RTPTime: 3})
	waitFor(t, "the PLI we asked for", func() bool { return theirs.keys.Load() == 2 })
	_ = c.SendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(false, 300, 5), RTPTime: 1})
	waitFor(t, "their PLI", func() bool { return ours.keys.Load() == 1 })
}

func TestVideoErrors(t *testing.T) {
	l, c := acceptedLoop(t, loopOpts{})
	if err := c.SendVideo(media.VideoFrame{Codec: media.VP8, AU: []byte{1}}); !errors.Is(err, ErrNoVideo) {
		t.Errorf("without Config.Video: %v", err)
	}
	if c.connConfig(&leg{}).video != nil || l.caller.video != nil {
		t.Error("video on without Config.Video")
	}
	l2 := newLoop(t, loopOpts{video: &videoHooks{}})
	c2 := <-l2.call
	if err := c2.SetCamera(true); !errors.Is(err, ErrNotAccepted) {
		t.Errorf("before the accept: %v", err)
	}
	c2.Drop("test")
	<-c2.Done()
	if err := c2.SetCamera(true); !errors.Is(err, ErrEnded) {
		t.Errorf("after the end: %v", err)
	}
}

func TestNACKList(t *testing.T) {
	at := func(ms int) time.Time { return time.Unix(100, 0).Add(time.Duration(ms) * time.Millisecond) }
	var n nackList
	eq := func(what string, got []uint16, want ...uint16) {
		t.Helper()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: %v, want %v", what, got, want)
		}
	}
	eq("first", n.received(65533, at(0)))
	eq("next", n.received(65534, at(0)))
	eq("a hole over the wrap", n.received(1, at(0)), 65535, 0)
	eq("too soon", n.again(at(50)))
	eq("one filled", n.received(65535, at(60)))
	eq("a duplicate", n.received(1, at(60)))
	eq("again", n.again(at(100)), 0)
	eq("and again", n.again(at(200)), 0)
	eq("given up", n.again(at(300)))
	eq("a restart", n.received(20000, at(310)))
	eq("no holes from it", n.again(at(500)))
	if got := n.received(20000+500, at(600)); len(got) != maxNACKSeqs {
		t.Errorf("a long hole asks for %d packets", len(got))
	}
}

// A sequence that restarts behind the old one is followed at its third packet, as the
// Reorder does; a stray old packet is not.
func TestNACKListRestart(t *testing.T) {
	now := time.Unix(100, 0)
	var n nackList
	n.received(40000, now)
	for i, c := range []struct {
		seq  uint16
		want int
	}{{15000, 0}, {15001, 0}, {40001, 0}, {15002, 0}, {15003, 0}, {40003, 1}, {15004, 0}, {15005, 0}, {15006, 0}, {15008, 1}} {
		if got := n.received(c.seq, now); len(got) != c.want {
			t.Errorf("%d: packet %d shows %v missing, want %d", i, c.seq, got, c.want)
		}
	}
	if len(n.open) != 1 || n.open[0].seq != 15007 {
		t.Errorf("holes %+v", n.open)
	}
}

// A lost ULPFEC packet, never retransmitted, delays no frame and is not asked for again.
func TestLoopbackLostFEC(t *testing.T) {
	ours := &frames{}
	l, c := acceptedLoop(t, loopOpts{video: &videoHooks{}})
	c.SetVideo(ours.handler())
	seq := uint16(100)
	send := func(pt uint8, ts uint32, marker bool, pl []byte) {
		h := rtp.Header{PayloadType: redPT, SSRC: callerVideoSSRC, SequenceNumber: seq, Timestamp: ts, Marker: marker}
		if err := l.caller.sendRTP(h, append([]byte{pt}, pl...)); err != nil {
			t.Fatal(err)
		}
	}
	var sent []time.Time
	for i := range 15 {
		sent = append(sent, time.Now())
		pls := vp8Payloads(vp8Frame(i == 0, 2500, byte(i+2)), uint16(i), videoPayload)
		for j, pl := range pls {
			send(vp8PT, uint32(3000*i), j == len(pls)-1, pl)
			seq++
		}
		for j := range 2 {
			if i != 5 || j != 0 { // the first of the two after frame 5 is lost
				send(ulpfecPT, uint32(3000*i), false, []byte{1, 2, 3})
			}
			seq++
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitFor(t, "frames", func() bool { return len(ours.all()) == len(sent) })
	for i, f := range ours.all() {
		if late := f.At.Sub(sent[i]); late > 150*time.Millisecond { // the Reorder waits 300
			t.Errorf("frame %d came after %v", i, late)
		}
	}
	if v := c.Stats().Video; v.NACKed != 1 || v.Rx.Dropped != 0 || v.Rx.PLIs != 0 {
		t.Errorf("counters: %+v", v)
	}
}

// A packet the peer asks for again and again goes out once per resendAfter.
func TestResendOnce(t *testing.T) {
	_, c := acceptedLoop(t, loopOpts{video: &videoHooks{}})
	if err := c.SendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 17*videoPayload, 2), RTPTime: 1}); err != nil {
		t.Fatal(err)
	}
	c.Stats()
	v := c.statConn.(*pionConn).video
	nack := &rtcp.TransportLayerNack{MediaSSRC: v.localSSRC}
	for range 250 {
		nack.Nacks = append(nack.Nacks, rtcp.NackPair{PacketID: v.tx.seq - 17, LostPackets: 0xffff})
	}
	t0 := time.Now()
	for _, s := range []struct {
		after time.Duration
		want  int
	}{{0, 17}, {resendAfter - 1, 0}, {resendAfter, 17}} {
		v.readRTCP(nack, t0.Add(s.after))
		if n := c.Stats().Video.TxRTX; n != s.want {
			t.Errorf("after %v: %d packets sent again, want %d", s.after, n, s.want)
		}
	}
}

// A handler set in the middle of the stream gets no frame before a key frame, which is
// asked for.
func TestLoopbackVideoHandlerReplaced(t *testing.T) {
	theirs, first, second := &frames{}, &frames{}, &frames{}
	hooks := &videoHooks{}
	hooks.set(theirs.handler())
	l, c := acceptedLoop(t, loopOpts{video: hooks})
	c.SetVideo(first.handler())
	n := 0
	send := func(key bool) {
		n++
		if err := l.caller.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(key, 300, byte(n)), RTPTime: uint32(3000 * n)}); err != nil {
			t.Fatal(err)
		}
	}
	send(true)
	send(false)
	waitFor(t, "the first handler's frames", func() bool { return len(first.all()) == 2 })
	c.SetVideo(VideoHandler{})
	c.SetVideo(second.handler())
	send(false)
	send(false)
	waitFor(t, "our PLI", func() bool { return theirs.keys.Load() == 1 })
	send(true)
	send(false)
	waitFor(t, "the second handler's frames", func() bool { return len(second.all()) == 2 })
	if w, _, key := second.all()[0].Size(); !key || w != 640 || len(first.all()) != 2 {
		t.Errorf("the first frame: key %v, width %d; the old handler has %d", key, w, len(first.all()))
	}
}

// limits collects a VideoHandler's bitrate limits.
type limits struct {
	mu  sync.Mutex
	got []int
}

func (l *limits) handler() VideoHandler {
	return VideoHandler{Bitrate: func(bps int) {
		l.mu.Lock()
		l.got = append(l.got, bps)
		l.mu.Unlock()
	}}
}

func (l *limits) want(t *testing.T, what string, want ...int) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Equal(l.got, want) {
		t.Errorf("%s: limits %v, want %v", what, l.got, want)
	}
	l.got = nil
}

func receiverStatusMsg(id CallID, seq, bps uint64) connEvent {
	return connEvent{kind: evData, data: dataMessage{
		receiverStatus: &receiverStatus{id: ptr(uint64(id)), maxBitrate: ptr(bps)}, seqnum: ptr(seq)}}
}

// The send limit is the peer's V4, replaced by its ReceiverStatus, and 1 Mbit/s over a
// relay; the handler hears it when it is set and at each change.
func TestVideoBitrateLimit(t *testing.T) {
	h := newHarness(t, testTimers)
	h.ep.Receive(fromAlice(1), Message{Kind: KindOffer, CallID: 7,
		Opaque: encodeOfferAnswer(ConnParams{PublicKey: make([]byte, 32), Ufrag: "remo", Pwd: "x", MaxBitrate: 1_500_000})})
	c := h.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	f := h.conn()
	var l limits
	c.SetVideo(l.handler())
	l.want(t, "set", 1_500_000)
	emit := func(what string, ev connEvent, want ...int) {
		t.Helper()
		f.emit(ev)
		sync1(t, c)
		l.want(t, what, want...)
	}
	emit("a relay", connEvent{kind: evPair, local: "relay udp4", remote: "host udp4"}, 1_000_000)
	emit("low data mode", receiverStatusMsg(7, 1, 300_000), 300_000)
	emit("the same again", receiverStatusMsg(7, 2, 300_000))
	emit("an old status", receiverStatusMsg(7, 1, 900_000))
	emit("normal again", receiverStatusMsg(7, 3, 2_000_000), 1_000_000)
	emit("direct", connEvent{kind: evPair, local: "host udp4", remote: "srflx udp4"}, 2_000_000)
	emit("no less than RingRTC's floor", receiverStatusMsg(7, 4, 0), 30_000)
	c.SetVideo(l.handler())
	l.want(t, "set again", 30_000)
}

// An outgoing call's limit is the winner's.
func TestVideoBitrateLimitDial(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p := d.dial(7)
	var l limits
	c.SetVideo(l.handler())
	l.want(t, "before the accept", 2_000_000)
	d.answer(7, 1)
	waitHistory(t, p.fakeConn, "start dev1")
	d.ep.Receive(fromAlice(3), Message{Kind: KindAnswer, CallID: 7, Destination: ourDev,
		Opaque: encodeOfferAnswer(ConnParams{PublicKey: make([]byte, 32), Ufrag: "dev3", Pwd: "x", MaxBitrate: 1_200_000})})
	c3 := d.conn()
	waitHistory(t, c3.fakeConn, "start dev3")
	p.emit(connEvent{kind: evPair, local: "relay udp4", remote: "host udp4"})
	c3.emit(connEvent{kind: evPair, local: "host udp4", remote: "relay udp4"})
	p.emit(receiverStatusMsg(7, 1, 100_000))
	sync1(t, c)
	l.want(t, "devices that did not accept")
	c3.emit(connEvent{kind: evICE, state: iceConnected})
	acceptOn(c3, 7)
	waitClosed(t, c.Accepted(), "Accepted")
	l.want(t, "the winner's relay", 1_000_000)
	c3.emit(connEvent{kind: evPair, local: "host udp4", remote: "host udp4"})
	sync1(t, c)
	l.want(t, "the winner's V4", 1_200_000)
}

// cameras collects a VideoHandler's camera states.
type cameras struct {
	mu  sync.Mutex
	got []bool
}

func (s *cameras) add(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, on)
}

func (s *cameras) want(t *testing.T, what string, want ...bool) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(s.got, want) {
		t.Errorf("%s: camera %v, want %v", what, s.got, want)
	}
	s.got = nil
}

// cameraMsg is a SenderStatus; a nil on leaves the camera out.
func cameraMsg(id CallID, seq uint64, on *bool) connEvent {
	return connEvent{kind: evData, data: dataMessage{
		senderStatus: &senderStatus{id: ptr(uint64(id)), audio: ptr(true), video: on}, seqnum: ptr(seq)}}
}

// Camera hears each change of the peer's camera, from off: no repetition, no status
// without the camera, none that is older or another call's.
func TestVideoCamera(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(7)
	var s cameras
	c.SetVideo(VideoHandler{Camera: s.add})
	on, off := ptr(true), ptr(false)
	for _, r := range []struct {
		what string
		ev   connEvent
		want []bool
	}{
		{"off from the start", cameraMsg(7, 1, off), nil},
		{"on", cameraMsg(7, 2, on), []bool{true}},
		{"on again", cameraMsg(7, 3, on), nil},
		{"left out", cameraMsg(7, 4, nil), nil},
		{"on after it was left out", cameraMsg(7, 5, on), nil},
		{"an old off", cameraMsg(7, 1, off), nil},
		{"another call's off", cameraMsg(8, 6, off), nil},
		{"off", cameraMsg(7, 6, off), []bool{false}},
		{"on once more", cameraMsg(7, 7, on), []bool{true}},
	} {
		f.emit(r.ev)
		sync1(t, c)
		s.want(t, r.what, r.want...)
	}
	c.SetVideo(VideoHandler{Camera: s.add})
	s.want(t, "a new handler")
	f.emit(cameraMsg(7, 8, off))
	sync1(t, c)
	s.want(t, "off for the new handler", false)
	c.SetVideo(VideoHandler{})
	f.emit(cameraMsg(7, 9, on)) // no hook: nothing to call
	sync1(t, c)
	s.want(t, "without a handler")
}

// An outgoing call's camera is the winner's: a device that has not accepted, or lost,
// changes nothing.
func TestVideoCameraDial(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p, c3, _ := d.forked(7)
	var s cameras
	c.SetVideo(VideoHandler{Camera: s.add})
	p.emit(cameraMsg(7, 5, ptr(true)))
	c3.emit(cameraMsg(7, 1, ptr(true)))
	sync1(t, c)
	s.want(t, "before the accept")
	c3.emit(connEvent{kind: evICE, state: iceConnected})
	acceptOn(c3, 7)
	waitClosed(t, c.Accepted(), "Accepted")
	c3.emit(cameraMsg(7, 2, ptr(true)))
	sync1(t, c)
	s.want(t, "the winner's on", true)
	p.emit(cameraMsg(7, 6, ptr(false)))
	sync1(t, c)
	s.want(t, "a loser's off")
}

// A status that arrives while a frame is handled waits for it, and the frame's handler
// can still ask for a key frame.
func TestVideoCameraDuringFrame(t *testing.T) {
	h := newHarnessCfg(t, testTimers, zerolog.Nop(), func(cfg *Config) { cfg.Video = true })
	c, f := h.answered(7)
	accepted(t, c, f)
	entered, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var asked atomic.Bool
	var s cameras
	c.SetVideo(VideoHandler{Frame: func(media.VideoFrame) {
		close(entered)
		<-resume
		c.RequestKeyframe()
		asked.Store(true)
	}, Camera: func(on bool) {
		if !asked.Load() {
			t.Error("Camera ran during Frame")
		}
		s.add(on)
	}})
	go func() { // the read goroutine
		defer close(done)
		c.videoIO.deliver(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 300, 1)})
	}()
	<-entered
	f.emit(cameraMsg(7, 1, ptr(true)))
	waitFor(t, "the status", func() bool { return c.Info().PeerStatus != "" })
	time.Sleep(20 * time.Millisecond) // the call's goroutine is at the handler by now
	close(resume)
	waitClosed(t, done, "the frame")
	sync1(t, c)
	s.want(t, "after the frame", true)
	waitHistory(t, f, "keyframe")
}

// A REMB for our video is counted, the latest one, and never moves the send limit; one for
// another stream is not counted.
func TestLoopbackREMB(t *testing.T) {
	l, c := acceptedLoop(t, loopOpts{video: &videoHooks{}})
	var got atomic.Int64
	c.SetVideo(VideoHandler{Bitrate: func(bps int) { got.Store(int64(bps)) }})
	var sum VideoStats
	for _, r := range []struct {
		bps  float32
		ssrc uint32
		want int // the sum's afterwards
	}{{100_000, calleeAudioSSRC, 0}, {400_000, calleeVideoSSRC, 400_000}, {250_000, calleeVideoSSRC, 250_000},
		{100_000, calleeAudioSSRC, 250_000}, {1e12, calleeVideoSSRC, maxBitrateBps}} {
		remb := &rtcp.ReceiverEstimatedMaximumBitrate{SenderSSRC: callerVideoSSRC, Bitrate: r.bps, SSRCs: []uint32{r.ssrc}}
		if err := l.caller.sendRTCP([]rtcp.Packet{remb}); err != nil {
			t.Fatal(err)
		}
		came := 0
		take := func() bool {
			st := c.Stats()
			sum.Add(st.Video)
			came += st.RTCPIn[206]
			return came > 0
		}
		waitFor(t, "the REMB", take)
		time.Sleep(20 * time.Millisecond) // it is counted in RTCPIn before it is read
		take()
		if sum.REMB != r.want {
			t.Errorf("a REMB of %.0f for %d: %d, want %d", r.bps, r.ssrc, sum.REMB, r.want)
		}
		if got.Load() != maxBitrateBps {
			t.Errorf("limit %d after a REMB of %.0f, want %d", got.Load(), r.bps, maxBitrateBps)
		}
	}
}

func TestVP8Payloads(t *testing.T) {
	frame := vp8Frame(true, 2300, 9)
	var got []byte
	pls := vp8Payloads(frame, 5, 1100)
	for i, pl := range pls {
		var vp codecs.VP8Packet
		b, err := vp.Unmarshal(pl)
		if err != nil || vp.I != 1 || vp.PictureID != 5 || vp.PID != 0 || (vp.S == 1) != (i == 0) {
			t.Fatalf("payload %d: %v, %+v", i, err, vp)
		}
		got = append(got, b...)
	}
	if len(pls) != 3 || !bytes.Equal(got, frame) {
		t.Errorf("%d payloads, %d bytes", len(pls), len(got))
	}
	if vp8Payloads(nil, 1, 1100) != nil {
		t.Error("payloads of nothing")
	}
}
