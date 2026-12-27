package sig

import (
	"testing"
	"time"

	"github.com/pion/rtp"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

func TestReadAudio(t *testing.T) {
	p, _, _, _, events := dataConn(t)
	ring := media.NewRing(0, media.Samples(time.Second))
	var err error
	p.reorder = media.NewReorder(audioLatency, audioWindow)
	if p.stream, err = media.NewOpusStream(ring); err != nil {
		t.Fatal(err)
	}
	enc, err := media.NewOpusEncoderFrame(audioBitrate, AudioFrame)
	if err != nil {
		t.Fatal(err)
	}
	frame := make([]float32, enc.FrameSamples())
	for i := range frame {
		frame[i] = 0.3 * float32(i%40-20) / 20
	}
	out := make([]byte, media.MaxOpusBytes)
	pkt := func(seq uint16) rtp.Packet {
		n, err := enc.Encode(frame, out)
		if err != nil {
			t.Fatal(err)
		}
		return rtp.Packet{Header: rtp.Header{SequenceNumber: seq, Timestamp: uint32(seq) * audioTicks48}, Payload: append([]byte(nil), out[:n]...)}
	}
	// Before the accept: counted and dropped (RingRTC's callee gate).
	p.readAudio(pkt(1))
	if s := p.takeStats(); s.EarlyAudio != 1 || ring.Take().In != 0 {
		t.Fatalf("%+v", s)
	}
	p.media.Store(true)
	for seq := uint16(2); seq < 6; seq++ {
		p.readAudio(pkt(seq))
	}
	// A code-3 packet with the padding flag (DRED's carrier).
	padded := rtp.Packet{Header: rtp.Header{SequenceNumber: 6, Timestamp: 6 * audioTicks48}, Payload: []byte{0x08<<3 | 3, 0x40 | 3, 1, 0, 0, 0}}
	p.readAudio(padded)
	s := p.takeStats()
	if s.EarlyAudio != 0 || s.OpusMin == 0 || s.OpusMax < s.OpusMin || s.LBRR == 0 || s.Padded != 1 {
		t.Fatalf("%+v", s)
	}
	if ev := <-events; ev.kind != evReady {
		t.Fatalf("%+v", ev)
	}
	if len(events) != 0 {
		t.Fatal("Ready twice")
	}
	if rs := ring.Take(); rs.In < 4*enc.FrameSamples() {
		t.Fatalf("%d samples decoded", rs.In)
	}
}
