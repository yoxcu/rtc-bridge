package sig

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// capture is a wire that keeps the protected packets.
type capture struct {
	mu   sync.Mutex
	pkts [][]byte
	got  chan struct{}
}

func (c *capture) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.pkts = append(c.pkts, append([]byte(nil), b...))
	c.mu.Unlock()
	select {
	case c.got <- struct{}{}:
	default:
	}
	return len(b), nil
}

// dataConn is a pionConn with only its RTP data send and receive paths: callee keys
// derived for a fixed pair, a captured wire, a fake clock.
func dataConn(t *testing.T) (*pionConn, *capture, *media.FakeClock, *srtp.Context, chan connEvent) {
	t.Helper()
	callerKey, calleeKey := mustKey(t), mustKey(t)
	o, a, err := deriveKeys(calleeKey, callerKey.PublicKey().Bytes(), ident(1), ident(2))
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := roleCallee.txRx(o, a)
	_, callerRx := roleCaller.txRx(o, a)
	txCtx, _ := newTxContext(tx)
	peerRx, _ := newRxContext(callerRx)
	clk := &media.FakeClock{}
	events := make(chan connEvent, 16)
	w := &capture{got: make(chan struct{}, 16)}
	p := &pionConn{cc: connConfig{role: roleCallee, callID: 7, clock: clk, timers: testTimers,
		events: func(ev connEvent) { events <- ev }}, log: zerolog.Nop(), tx: txCtx, wire: w}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.started.Store(true)
	return p, w, clk, peerRx, events
}

func openData(t *testing.T, rx *srtp.Context, pkt []byte) (rtp.Header, dataMessage) {
	t.Helper()
	var h rtp.Header
	plain, err := rx.DecryptRTP(nil, pkt, &h)
	if err != nil {
		t.Fatal(err)
	}
	var rp rtp.Packet
	if err := rp.Unmarshal(plain); err != nil {
		t.Fatal(err)
	}
	m, err := decodeDataMessage(rp.Payload)
	if err != nil {
		t.Fatal(err)
	}
	return h, m
}

func TestRTPDataSend(t *testing.T) {
	p, w, clk, rx, _ := dataConn(t)
	var wg sync.WaitGroup
	wg.Go(p.resendData)
	defer func() { p.cancel(); wg.Wait() }()
	for clk.Tickers() == 0 {
		time.Sleep(time.Millisecond)
	}
	// Nothing to send yet: the resend sends nothing.
	clk.Advance(testTimers.dataResend)
	time.Sleep(20 * time.Millisecond)
	if len(w.pkts) != 0 {
		t.Fatal("an empty state was sent")
	}
	p.media.Store(true) // as if started: this conn has no audio path
	if err := p.accept(); err != nil {
		t.Fatal(err)
	}
	p.hangup(HangupAccepted, 3)
	clk.Advance(testTimers.dataResend)
	for range 3 {
		<-w.got
	}
	w.mu.Lock()
	pkts := append([][]byte(nil), w.pkts...)
	w.mu.Unlock()
	if len(pkts) != 3 {
		t.Fatalf("%d packets", len(pkts))
	}
	var last dataMessage
	for i, pkt := range pkts {
		h, m := openData(t, rx, pkt)
		last = m
		// One counter from 1 for the sequence number and the timestamp; PT 101, SSRC 0xD, no marker.
		if h.SequenceNumber != uint16(i+1) || h.Timestamp != uint32(i+1) || h.PayloadType != 101 || h.SSRC != 0xD || h.Marker {
			t.Fatalf("packet %d header %+v", i, h)
		}
		// The accumulated state: accepted and status from the first, the hangup merged;
		// the resend repeats the last seqnum.
		wantSeq := []uint64{1, 2, 2}[i]
		if m.accepted == nil || *m.accepted.id != 7 || m.senderStatus == nil || *m.seqnum != wantSeq {
			t.Fatalf("packet %d %+v", i, m)
		}
		if (i > 0) != (m.hangup != nil) {
			t.Fatalf("packet %d hangup %+v", i, m.hangup)
		}
	}
	if m := last; *m.hangup.typ != int32(HangupAccepted) || *m.hangup.device != 3 {
		t.Fatalf("%+v", m.hangup)
	}
	if s := p.takeStats(); s.DataOut != 3 {
		t.Fatalf("%+v", s)
	}
}

func TestRTPDataReceiveRules(t *testing.T) {
	p, _, _, _, events := dataConn(t)
	msg := func(seq uint64) []byte { return dataMessage{seqnum: ptr(seq)}.encode() }
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 5}, Payload: msg(1)})
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 5}, Payload: msg(2)}) // equal: kept
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 4}, Payload: msg(3)}) // lower: dropped
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 6}, Payload: nil})    // empty
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 7}, Payload: make([]byte, maxDataSize+1)})
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 8}, Payload: []byte{0x0a, 0x05}}) // broken
	p.readData(rtp.Packet{Header: rtp.Header{Timestamp: 9}, Payload: msg(4)})
	var got []uint64
	for len(events) > 0 {
		ev := <-events
		got = append(got, *ev.data.seqnum)
	}
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 4 {
		t.Fatalf("delivered %v", got)
	}
	if s := p.takeStats(); s.DataIn != 3 || s.DataErrors != 3 {
		t.Fatalf("%+v", s)
	}
}
