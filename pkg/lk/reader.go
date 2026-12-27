package lk

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	// audioLatency is how long an audio packet waits behind a hole before the hole is
	// declared lost. Audio has no NACK (m2-verify livekit §3), so waiting only catches
	// reordering; 60 ms covers the SFU's and the network's without adding much delay.
	audioLatency = 60 * time.Millisecond
	// audioWindow is the audio Reorder's window: 1.28 s of 20 ms packets.
	audioWindow = 64
)

// packetSource is the part of *webrtc.TrackRemote the reader uses, so tests can feed
// it packets offline.
type packetSource interface {
	Read(b []byte) (int, interceptor.Attributes, error)
	SetReadDeadline(t time.Time) error
}

// stream takes a track's packets in sequence order: an OpusStream for audio, an
// VP8Assembler for a camera.
type stream interface{ Write(o media.Ordered) }

// reader is one subscribed track's receive path: RTP → Reorder → stream. A nil stream
// means the track is ignored and only drained until it goes away.
type reader struct {
	rt      RemoteTrack
	src     packetSource
	reorder *media.Reorder
	stream  stream
	now     func() time.Time
	heard   atomic.Int64 // when the publisher's newest packet came (fromPublisher), in Unix ns; 0: never (lost.go)

	mu      sync.Mutex // orders the reader's deadline updates against stop
	stopped bool

	ended bool // guarded by Room.mu
}

// newReader is an audio track's reader into sink, or a drain for a nil sink.
func newReader(rt RemoteTrack, src packetSource, sink media.Sink) (*reader, error) {
	rd := &reader{rt: rt, src: src, now: time.Now}
	if sink != nil {
		s, err := media.NewOpusStream(sink)
		if err != nil {
			return nil, err
		}
		rd.reorder, rd.stream = media.NewReorder(audioLatency, audioWindow), s
	}
	return rd, nil
}

// newCameraReader is a camera track's reader into a. The assembler reads the reader's
// clock and asks its Reorder whether a hole is still waiting for its repair.
func newCameraReader(rt RemoteTrack, src packetSource, a *media.VP8Assembler) *reader {
	rd := &reader{rt: rt, src: src, now: time.Now, reorder: media.NewReorder(media.VP8Latency, media.VP8Window), stream: a}
	a.Now = func() time.Time { return rd.now() }
	a.Repairing = func() bool { _, held := rd.reorder.Deadline(); return held }
	return rd
}

// run reads until the track ends (EOF), the source fails, or stop is called; it
// returns nil for the first and the last. The read deadline is the Reorder's, so a
// held packet is released on time even when nothing else arrives.
func (rd *reader) run() error {
	buf := make([]byte, 1500)
	var p rtp.Packet
	for rd.arm() {
		n, _, err := rd.src.Read(buf)
		var ne net.Error
		switch {
		case err == nil:
		case errors.As(err, &ne) && ne.Timeout():
			if rd.stream != nil {
				rd.write(rd.reorder.Expire(rd.now()))
			}
			continue
		case errors.Is(err, io.EOF):
			return nil
		case n > 0:
			// A per-packet failure (e.g. an unknown payload type); the stream goes on.
			continue
		default:
			return err
		}
		if rd.stream == nil || p.Unmarshal(buf[:n]) != nil {
			continue
		}
		if fromPublisher(p.Payload) {
			rd.heard.Store(rd.now().UnixNano())
		}
		// The payload aliases buf, and the Reorder may hold it past the next Read.
		pkt := media.RTPPacket{Seq: p.SequenceNumber, TS: p.Timestamp, Marker: p.Marker, Payload: bytes.Clone(p.Payload)}
		rd.write(rd.reorder.Push(pkt, rd.now()))
	}
	return nil
}

func (rd *reader) write(out []media.Ordered) {
	for _, o := range out {
		rd.stream.Write(o)
	}
}

// arm sets the read deadline for the next Read, or reports that the reader was
// stopped. The zero deadline (nothing held) blocks until a packet or EOF.
func (rd *reader) arm() bool {
	rd.mu.Lock()
	defer rd.mu.Unlock()
	if rd.stopped {
		return false
	}
	var dl time.Time
	if rd.reorder != nil {
		dl, _ = rd.reorder.Deadline()
	}
	_ = rd.src.SetReadDeadline(dl) // fails only once the stream is gone, and so will Read
	return true
}

// stop makes run return promptly without relying on the SDK: Disconnect closes the
// PeerConnection asynchronously, and only that would deliver EOF.
func (rd *reader) stop() {
	rd.mu.Lock()
	defer rd.mu.Unlock()
	rd.stopped = true
	_ = rd.src.SetReadDeadline(time.Now())
}

// wasStopped tells a stopped reader's end from EOF.
func (rd *reader) wasStopped() bool {
	rd.mu.Lock()
	defer rd.mu.Unlock()
	return rd.stopped
}
