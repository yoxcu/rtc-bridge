package lk

import (
	"context"
	"fmt"
	"sync"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	pmedia "github.com/pion/webrtc/v4/pkg/media"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// txBitrate is our Opus bitrate: plenty for 16 kHz speech with the in-band FEC on top.
const txBitrate = 32000

// Publish publishes one Opus microphone track named name and, from its first bind
// until ctx ends or Close, sends src paced by clk in 20 ms frames. It returns once
// the SFU acknowledged the track (up to 10 s); Bound tells when media can flow. It
// blocks the goroutine that would deliver that ack if called from an SDK callback,
// so it must not be.
func (r *Room) Publish(ctx context.Context, name string, src media.Source, clk media.Clock) error {
	if err := r.claim("publish", &r.published); err != nil {
		return err
	}

	enc, err := media.NewOpusEncoder(txBitrate)
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	// Channels must be 2: pion's Opus codec is opus/48000/2, and with 1 Bind fails
	// while PublishTrack still succeeds, so no audio would ever flow.
	track, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2})
	if err != nil {
		return fmt.Errorf("publish: new track: %w", err)
	}
	// OnBind runs as its own goroutine and, around an SDK restart, may come before the
	// old OnUnbind, so only the first one counts; writes while unbound are dropped.
	track.OnBind(func() { r.boundOnce.Do(func() { close(r.bound) }) })
	if _, err := r.lk.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{
		Name: name, Source: livekit.TrackSource_MICROPHONE, DisableDTX: true,
	}); err != nil {
		return fmt.Errorf("publish track: %w", err)
	}

	sink := newEncoderSink(enc, track, r.o.Log)
	return r.spawn("publish", ctx, func() { r.tx = sink }, func(ctx context.Context) {
		select {
		case <-r.bound:
		case <-ctx.Done():
			return
		}
		// Stop on ctx, not on OnUnbind: the SDK rebinds the same track itself after a
		// restart, and the RTP timestamps must keep running through it.
		media.Pump(ctx, clk, media.FrameSamples, src, sink)
	})
}

// claim takes one of the room's publish-once slots (Publish's, PublishVideo's) for op:
// it fails when the room is closed or the slot was taken before.
func (r *Room) claim(op string, taken *bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.closed:
		return fmt.Errorf("%s: room closed", op)
	case *taken:
		return fmt.Errorf("%s: already published", op)
	}
	*taken = true
	return nil
}

// spawn runs run on a goroutine Close waits for, with a context that ends with parent
// or when Close begins (before it leaves the room). register, if not nil, runs first
// under r.mu, so Take sees what it stores. It fails, running nothing, once the room is
// closed: a track published while Close ran is left to Close's Disconnect.
func (r *Room) spawn(op string, parent context.Context, register func(), run func(ctx context.Context)) error {
	ctx, cancel := context.WithCancel(parent)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		cancel()
		return fmt.Errorf("%s: room closed", op)
	}
	if register != nil {
		register()
	}
	r.stops = append(r.stops, cancel)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer cancel()
		defer guard.Recover(r.o.Log, r.panicked)
		run(ctx)
	}()
	return nil
}

// sampleWriter is the part of *lksdk.LocalTrack the encoder sink uses.
type sampleWriter interface {
	WriteSample(s pmedia.Sample, opts *lksdk.SampleWriteOptions) error
}

// encoderSink encodes each frame the pacer pushes and writes it to the track.
type encoderSink struct {
	enc *media.OpusEncoder
	w   sampleWriter
	log zerolog.Logger
	buf []byte

	mu                  sync.Mutex
	frames, bytes, errs int
	loggedErr           bool
}

func newEncoderSink(enc *media.OpusEncoder, w sampleWriter, log zerolog.Logger) *encoderSink {
	return &encoderSink{enc: enc, w: w, log: log, buf: make([]byte, media.MaxOpusBytes)}
}

// WritePCM implements media.Sink for frames of media.FrameSamples. The sample carries
// a Duration only: a wall-clock Timestamp would push the RTP clock forward on every
// late tick and never pull it back (m2-verify livekit §2). The audio level lets the
// SFU mark us as speaking.
func (s *encoderSink) WritePCM(frame []float32) {
	n, err := s.enc.Encode(frame, s.buf)
	if err == nil {
		lvl := media.AudioLevel(frame)
		err = s.w.WriteSample(pmedia.Sample{Data: s.buf[:n], Duration: media.Duration(len(frame))},
			&lksdk.SampleWriteOptions{AudioLevel: &lvl})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.errs++
		if !s.loggedErr { // 50 a second otherwise; the count is in Stats
			s.loggedErr = true
			s.log.Warn().Err(err).Msg("sending audio frame failed")
		}
		return
	}
	s.frames++
	s.bytes += n
}

func (s *encoderSink) take() (frames, bytes, errs int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames, bytes, errs = s.frames, s.bytes, s.errs
	s.frames, s.bytes, s.errs = 0, 0, 0
	return
}
