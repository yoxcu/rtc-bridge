package lk

import (
	"errors"
	"io"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

type arrival struct {
	at  time.Duration
	pkt []byte // raw RTP
	err error  // returned with pkt instead of a clean read
}

// fakeSource plays scripted arrivals in virtual time and honours the read deadline
// the way pion's packetio buffer does: a Read past it times out, advancing the clock
// to the deadline. With nothing left and no deadline it reports EOF.
type fakeSource struct {
	t0, now  time.Time
	q        []arrival
	deadline time.Time
	timeouts int
}

func newFakeSource(q []arrival) *fakeSource {
	t0 := time.Unix(1000, 0)
	return &fakeSource{t0: t0, now: t0, q: q}
}

func (f *fakeSource) SetReadDeadline(t time.Time) error { f.deadline = t; return nil }

func (f *fakeSource) Read(b []byte) (int, interceptor.Attributes, error) {
	if len(f.q) == 0 && f.deadline.IsZero() {
		return 0, nil, io.EOF
	}
	if len(f.q) == 0 || (!f.deadline.IsZero() && f.t0.Add(f.q[0].at).After(f.deadline)) {
		if f.deadline.After(f.now) {
			f.now = f.deadline
		}
		f.timeouts++
		return 0, nil, timeoutErr{}
	}
	a := f.q[0]
	f.q = f.q[1:]
	if at := f.t0.Add(a.at); at.After(f.now) {
		f.now = at
	}
	return copy(b, a.pkt), nil, a.err
}

func rtpBytes(t *testing.T, seq uint16, ts uint32, payload []byte) []byte {
	t.Helper()
	p := rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: seq, Timestamp: ts, SSRC: 42}, Payload: payload}
	b, err := p.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// opusPackets encodes n 20 ms frames of a 440 Hz tone.
func opusPackets(t *testing.T, n int) [][]byte {
	t.Helper()
	enc, err := media.NewOpusEncoder(txBitrate)
	if err != nil {
		t.Fatal(err)
	}
	tone := media.Tones(0.3, media.Tone{Hz: 440, Dur: time.Duration(n) * 20 * time.Millisecond})
	out := make([][]byte, n)
	buf := make([]byte, media.MaxOpusBytes)
	for i := range out {
		k, err := enc.Encode(tone[i*media.FrameSamples:][:media.FrameSamples], buf)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = append([]byte(nil), buf[:k]...)
	}
	return out
}

// The whole receive path offline: reordered, lost, duplicated and garbage packets
// across a sequence wrap come out as an exactly timeline-continuous stream.
func TestReaderPipeline(t *testing.T) {
	const n = 50
	pkts := opusPackets(t, n)
	var q []arrival
	for i := range n {
		at := time.Duration(i) * 20 * time.Millisecond
		seq, ts := uint16(65530+i), uint32(4_000_000_000+i*960) // both wrap
		switch i {
		case 10: // swapped with 11
			at += 25 * time.Millisecond
		case 20: // lost
			continue
		}
		q = append(q, arrival{at: at, pkt: rtpBytes(t, seq, ts, pkts[i])})
		if i == 30 { // duplicate
			q = append(q, arrival{at: at + time.Millisecond, pkt: rtpBytes(t, seq, ts, pkts[i])})
		}
		if i == 40 { // not RTP at all
			q = append(q, arrival{at: at + time.Millisecond, pkt: []byte{0x12, 0x34}})
		}
	}
	// pion's Read reorders nothing, so sort by arrival.
	q[10], q[11] = q[11], q[10]

	src := newFakeSource(q)
	ring := media.NewRing(0, 4*n*media.FrameSamples)
	rd, err := newReader(RemoteTrack{Identity: "@a:hs:DEV", TrackSID: "TR_1"}, src, ring)
	if err != nil {
		t.Fatal(err)
	}
	rd.now = func() time.Time { return src.now }
	if err := rd.run(); err != nil {
		t.Fatal(err)
	}

	rs := ring.Take()
	if rs.In != n*media.FrameSamples {
		t.Fatalf("ring got %d samples, want %d (timeline-continuous)", rs.In, n*media.FrameSamples)
	}
	if rs.Peak < 0.2 {
		t.Fatalf("peak %v: tone lost", rs.Peak)
	}
	ss := rd.stream.(*media.OpusStream).Take()
	if ss.Packets != n-1 || ss.Lost != 1 || ss.ConcealedSamples != media.FrameSamples || ss.Resyncs != 0 || ss.DecodeErrors != 0 {
		t.Fatalf("stream stats %+v", ss)
	}
	ro := rd.reorder.Take()
	if ro.Dup != 1 || ro.Late != 0 || ro.Resyncs != 0 || ro.MaxHold != audioLatency {
		t.Fatalf("reorder stats %+v", ro)
	}
	if src.timeouts == 0 {
		t.Fatal("the hole was never expired by a read deadline")
	}
}

// A held packet is released by the deadline even when the sender goes quiet.
func TestReaderExpiresWithoutTraffic(t *testing.T) {
	pkts := opusPackets(t, 3)
	src := newFakeSource([]arrival{
		{at: 0, pkt: rtpBytes(t, 1, 0, pkts[0])},
		{at: 40 * time.Millisecond, pkt: rtpBytes(t, 3, 1920, pkts[2])}, // 2 lost, then silence
	})
	ring := media.NewRing(0, 10*media.FrameSamples)
	rd, err := newReader(RemoteTrack{}, src, ring)
	if err != nil {
		t.Fatal(err)
	}
	rd.now = func() time.Time { return src.now }
	if err := rd.run(); err != nil {
		t.Fatal(err)
	}
	if in := ring.Take().In; in != 3*media.FrameSamples {
		t.Fatalf("ring got %d samples", in)
	}
	if want := src.t0.Add(40*time.Millisecond + audioLatency); !src.now.Equal(want) {
		t.Fatalf("released at %v, want %v", src.now.Sub(src.t0), want.Sub(src.t0))
	}
}

func TestReaderErrors(t *testing.T) {
	pkts := opusPackets(t, 2)
	src := newFakeSource([]arrival{
		{pkt: rtpBytes(t, 1, 0, pkts[0])},
		{pkt: rtpBytes(t, 2, 960, pkts[1]), err: errors.New("unknown payload type")}, // per packet: skipped
		{err: errors.New("stream gone")},                                             // n == 0: fatal
	})
	rd, err := newReader(RemoteTrack{}, src, media.NewRing(0, 10*media.FrameSamples))
	if err != nil {
		t.Fatal(err)
	}
	if err := rd.run(); err == nil || err.Error() != "stream gone" {
		t.Fatalf("run = %v, want stream gone", err)
	}
	if st := rd.stream.(*media.OpusStream).Take(); st.Packets != 1 {
		t.Fatalf("stream saw %d packets, want 1", st.Packets)
	}
}

// An ignored track (no sink) is drained without a deadline until EOF.
func TestReaderDrainsIgnored(t *testing.T) {
	pkts := opusPackets(t, 3)
	var q []arrival
	for i, p := range pkts {
		q = append(q, arrival{at: time.Duration(i) * 20 * time.Millisecond, pkt: rtpBytes(t, uint16(i), uint32(i*960), p)})
	}
	src := newFakeSource(q)
	rd, err := newReader(RemoteTrack{}, src, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := rd.run(); err != nil || len(src.q) != 0 || src.timeouts != 0 {
		t.Fatalf("run = %v, %d left, %d timeouts", err, len(src.q), src.timeouts)
	}
}

// blockingSource blocks in Read until its deadline is due, like a silent track.
type blockingSource struct {
	reading chan struct{}
	wake    chan struct{}
}

func (b *blockingSource) SetReadDeadline(t time.Time) error {
	if !t.IsZero() && !t.After(time.Now()) {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (b *blockingSource) Read([]byte) (int, interceptor.Attributes, error) {
	select {
	case b.reading <- struct{}{}:
	default:
	}
	<-b.wake
	return 0, nil, timeoutErr{}
}

func TestReaderStop(t *testing.T) {
	src := &blockingSource{reading: make(chan struct{}, 1), wake: make(chan struct{}, 1)}
	rd, err := newReader(RemoteTrack{}, src, media.NewRing(0, 10))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error)
	go func() { done <- rd.run() }()
	<-src.reading
	rd.stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop did not end the blocked read")
	}
}

func TestRoomTakeReportsEndedOnce(t *testing.T) {
	live, err := newReader(RemoteTrack{Identity: "a"}, newFakeSource(nil), media.NewRing(0, 10))
	if err != nil {
		t.Fatal(err)
	}
	ended, _ := newReader(RemoteTrack{Identity: "b"}, newFakeSource(nil), media.NewRing(0, 10))
	ended.ended = true
	ignored, _ := newReader(RemoteTrack{Identity: "c"}, newFakeSource(nil), nil)
	ignored.ended = true
	r := &Room{readers: []*reader{live, ended, ignored}, reconnects: 2, heard: make(chan struct{})}
	close(r.heard)

	st := r.Take()
	if len(st.Tracks) != 2 || st.Tracks[0].Identity != "a" || st.Tracks[0].Ended ||
		st.Tracks[1].Identity != "b" || !st.Tracks[1].Ended {
		t.Fatalf("tracks %+v", st.Tracks)
	}
	if st.Reconnects != 2 || !st.RemoteSubscribedToUs {
		t.Fatalf("stats %+v", st)
	}
	st = r.Take()
	if len(st.Tracks) != 1 || st.Tracks[0].Identity != "a" || st.Reconnects != 0 || !st.RemoteSubscribedToUs {
		t.Fatalf("second take %+v", st)
	}
}
