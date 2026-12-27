package media

import (
	"errors"
	"fmt"
	"time"

	opus "gopkg.in/hraban/opus.v2"
)

// maxPacketSamples is the longest Opus packet (120 ms) at our rate; the decoder's
// scratch has this size so no legal packet fails with ErrBufferTooSmall.
const maxPacketSamples = maxPacketTicks48 / 3

// concealStep is 2.5 ms, the granularity libopus accepts for PLC and FEC lengths.
const concealStep = SampleRate / 400

// MaxOpusBytes is the largest Opus frame (RFC 6716 §3.2.1), the output size Encode needs.
const MaxOpusBytes = 1275

// OpusEncoder encodes our frames (20 ms unless built by NewOpusEncoderFrame) for the
// outbound leg. It wraps C state: one per stream, not goroutine-safe.
type OpusEncoder struct {
	enc   *opus.Encoder
	frame int // samples per Encode
}

// NewOpusEncoder returns a 16 kHz mono VoIP encoder of 20 ms frames at bitrate b/s with
// in-band FEC. FEC needs a non-zero expected loss, or libopus emits no LBRR at all. DTX
// stays off, matching the published track's DisableDTX: we send a paced frame every
// 20 ms anyway.
func NewOpusEncoder(bitrate int) (*OpusEncoder, error) {
	return NewOpusEncoderFrame(bitrate, 20*time.Millisecond)
}

// NewOpusEncoderFrame is NewOpusEncoder for frames of another Opus frame duration (2.5,
// 5, 10, 20, 40 or 60 ms): a Signal call sends 60 ms packets. hraban has no CBR setter,
// so the encoder is libopus' default VBR.
func NewOpusEncoderFrame(bitrate int, frame time.Duration) (*OpusEncoder, error) {
	switch frame {
	case 2500 * time.Microsecond, 5 * time.Millisecond, 10 * time.Millisecond,
		20 * time.Millisecond, 40 * time.Millisecond, 60 * time.Millisecond:
	default:
		return nil, fmt.Errorf("opus encoder: frame of %v is not an Opus frame duration", frame)
	}
	enc, err := opus.NewEncoder(SampleRate, 1, opus.AppVoIP)
	if err != nil {
		return nil, fmt.Errorf("opus encoder: %w", err)
	}
	if err := errors.Join(
		enc.SetBitrate(bitrate),
		enc.SetInBandFEC(true),
		enc.SetPacketLossPerc(10),
		enc.SetDTX(false),
	); err != nil {
		return nil, fmt.Errorf("opus encoder: %w", err)
	}
	return &OpusEncoder{enc: enc, frame: Samples(frame)}, nil
}

// FrameSamples is the frame length Encode takes.
func (e *OpusEncoder) FrameSamples() int { return e.frame }

// Encode encodes one frame of e.FrameSamples() samples into out, which should hold at
// least MaxOpusBytes, and returns the packet length.
func (e *OpusEncoder) Encode(frame []float32, out []byte) (int, error) {
	if len(frame) != e.frame {
		return 0, fmt.Errorf("opus encode: frame of %d samples, want %d", len(frame), e.frame)
	}
	return e.enc.EncodeFloat32(frame, out)
}

// OpusDecoder decodes one inbound stream at 16 kHz mono (Opus is rate-agnostic, so a
// 48 kHz sender needs no resampling). It wraps C state: one per stream, not
// goroutine-safe.
type OpusDecoder struct {
	dec     *opus.Decoder
	scratch []float32
}

// NewOpusDecoder returns a decoder with room for the longest packet.
func NewOpusDecoder() (*OpusDecoder, error) {
	dec, err := opus.NewDecoder(SampleRate, 1)
	if err != nil {
		return nil, fmt.Errorf("opus decoder: %w", err)
	}
	return &OpusDecoder{dec: dec, scratch: make([]float32, maxPacketSamples)}, nil
}

// Decode decodes one packet; the returned slice aliases scratch and is valid until the
// next call. An empty packet is an error (hraban rejects it before libopus sees it).
func (d *OpusDecoder) Decode(pkt []byte) ([]float32, error) {
	n, err := d.dec.DecodeFloat32(pkt, d.scratch)
	if err != nil {
		return nil, err
	}
	return d.scratch[:n], nil
}

// Conceal synthesises n samples for lost audio: n must be a positive multiple of 40
// (2.5 ms) and at most 1920 (120 ms). With fec set and next (the packet after the
// loss) carrying LBRR that covers its own whole duration within n, libopus PLCs the
// head and recovers the tail from next; otherwise the whole span is PLC. The bool
// reports whether FEC was used, which DecodeFEC itself does not tell. The result
// aliases scratch and is valid until the next call.
func (d *OpusDecoder) Conceal(n int, next []byte, fec bool) ([]float32, bool, error) {
	if n <= 0 || n > len(d.scratch) || n%concealStep != 0 {
		return nil, false, fmt.Errorf("opus conceal: %d samples, want a multiple of %d up to %d", n, concealStep, len(d.scratch))
	}
	// hraban sizes PLC and FEC by cap, not len: without the cap limit it would
	// conceal the whole 120 ms scratch.
	buf := d.scratch[:n:n]
	if fec && OpusHasLBRR(next) && n >= OpusPacketTicks48(next)/3 {
		if err := d.dec.DecodeFECFloat32(next, buf); err != nil {
			return nil, false, err
		}
		return buf, true, nil
	}
	if err := d.dec.DecodePLCFloat32(buf); err != nil {
		return nil, false, err
	}
	return buf, false, nil
}
