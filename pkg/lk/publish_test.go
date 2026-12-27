package lk

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	pmedia "github.com/pion/webrtc/v4/pkg/media"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

type sent struct {
	s   pmedia.Sample
	lvl *uint8
}

type fakeWriter struct {
	delay time.Duration // each write takes this long (a slow SDK)

	mu   sync.Mutex
	got  []sent
	fail error
}

func (w *fakeWriter) WriteSample(s pmedia.Sample, opts *lksdk.SampleWriteOptions) error {
	time.Sleep(w.delay)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fail != nil {
		return w.fail
	}
	s.Data = bytes.Clone(s.Data) // the sink reuses its buffer, as the SDK allows
	var lvl *uint8
	if opts != nil && opts.AudioLevel != nil {
		v := *opts.AudioLevel
		lvl = &v
	}
	w.got = append(w.got, sent{s, lvl})
	return nil
}

func (w *fakeWriter) samples() []sent {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]sent(nil), w.got...)
}

func newTestSink(t *testing.T, w sampleWriter) *encoderSink {
	t.Helper()
	enc, err := media.NewOpusEncoder(txBitrate)
	if err != nil {
		t.Fatal(err)
	}
	return newEncoderSink(enc, w, zerolog.Nop())
}

func TestEncoderSinkFrameToSample(t *testing.T) {
	w := &fakeWriter{}
	s := newTestSink(t, w)
	tone := media.Tones(0.3, media.Tone{Hz: 440, Dur: time.Second})
	var frames [][]float32
	for i := range 10 {
		frames = append(frames, tone[(5+i)*media.FrameSamples:][:media.FrameSamples]) // past the fade-in
	}
	frames = append(frames, make([]float32, media.FrameSamples))
	for _, f := range frames {
		s.WritePCM(f)
	}

	dec, err := media.NewOpusDecoder()
	if err != nil {
		t.Fatal(err)
	}
	got := w.samples()
	if len(got) != 11 {
		t.Fatalf("%d samples written", len(got))
	}
	total := 0
	for i, g := range got {
		if g.s.Duration != 20*time.Millisecond || !g.s.Timestamp.IsZero() || g.s.PacketTimestamp != 0 {
			t.Fatalf("sample %d timing: duration %v timestamp %v packet ts %d; want Duration only",
				i, g.s.Duration, g.s.Timestamp, g.s.PacketTimestamp)
		}
		if ticks := media.OpusPacketTicks48(g.s.Data); ticks != 960 {
			t.Fatalf("sample %d: %d ticks", i, ticks)
		}
		pcm, err := dec.Decode(g.s.Data)
		if err != nil || len(pcm) != media.FrameSamples {
			t.Fatalf("sample %d decodes to %d samples, %v", i, len(pcm), err)
		}
		total += len(g.s.Data)
		// About 13 for the 0.3 sine (a 20 ms slice is not whole periods), 127 for silence.
		if want := media.AudioLevel(frames[i]); g.lvl == nil || *g.lvl != want || (i < 10) != (want < 20) {
			t.Fatalf("sample %d level %v, want %d", i, g.lvl, want)
		}
	}
	if f, b, e := s.take(); f != 11 || b != total || e != 0 {
		t.Fatalf("take = %d frames %d bytes %d errors, want 11 %d 0", f, b, e, total)
	}
	if f, b, e := s.take(); f != 0 || b != 0 || e != 0 {
		t.Fatalf("take did not reset: %d %d %d", f, b, e)
	}
}

func TestEncoderSinkErrors(t *testing.T) {
	w := &fakeWriter{fail: errors.New("closed")}
	s := newTestSink(t, w)
	s.WritePCM(make([]float32, media.FrameSamples))
	s.WritePCM(make([]float32, 100)) // wrong frame size: encoder refuses
	w.fail = nil
	s.WritePCM(make([]float32, media.FrameSamples))
	if f, _, e := s.take(); f != 1 || e != 2 {
		t.Fatalf("take = %d frames %d errors, want 1 and 2", f, e)
	}
}

// The pacer as Publish runs it: one encoded 20 ms sample per clock tick.
func TestEncoderSinkPaced(t *testing.T) {
	w := &fakeWriter{}
	s := newTestSink(t, w)
	clk := &media.FakeClock{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	src := media.NewClip(media.Tones(0.3, media.Tone{Hz: 440, Dur: 60 * time.Millisecond}), false)
	go func() { media.Pump(ctx, clk, media.FrameSamples, src, s); close(done) }()
	defer func() { cancel(); <-done }()
	waitFor(t, func() bool { return clk.Tickers() > 0 })
	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(w.samples()) == 5 })
	for i, g := range w.samples() {
		if want := uint8(127); i >= 3 && *g.lvl != want { // clip over: the pacer sends silence
			t.Fatalf("frame %d level %d, want %d", i, *g.lvl, want)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
	}
}
