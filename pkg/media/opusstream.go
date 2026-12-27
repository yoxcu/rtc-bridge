package media

import (
	"math"
	"sync"
)

// maxGap48 is the longest timestamp gap OpusStream fills (10 s at 48 kHz). Anything
// longer, or a timestamp going backwards, is an SFU resume or a restarted sender, not
// a pause: the stream resyncs instead of writing minutes of silence.
const maxGap48 = 10 * 48000

// maxGapFill is the most zeros one gap (a DTX pause, or the part of a loss PLC does not
// cover) writes, 60 ms like the reorder hold. Packets stop arriving during the gap, so a
// real-time sink further down has already played the rest as underrun silence; writing
// all of it when the next packet comes would only add latency for the following talk
// spurt. A gap of up to maxGapFill, shorter than the sink's fill, stays exactly continuous.
const maxGapFill = 60 * SampleRate / 1000

// StreamStats are an OpusStream's counters since the previous Take.
type StreamStats struct {
	Packets      int // Write calls, including skipped ones
	Lost         int // sequence numbers lost (sum of Ordered.Lost)
	FEC          int // losses whose last packet was recovered from LBRR
	PLCFrames    int // lost packets synthesised by PLC
	DTXPackets   int // payloads of at most 2 bytes (DTX/comfort noise)
	DTXGaps      int // timestamp jumps without sequence loss (pauses)
	Resyncs      int // absurd timestamp gaps that were not filled
	DecodeErrors int // invalid packets and failed decodes (their span becomes zeros)

	Samples          int // all samples written to dst
	DTXSamples       int // time the DTX gaps spanned (at most maxGapFill of each is written, as zeros)
	ConcealedSamples int // time lost packets spanned: PLC/FEC output, then at most maxGapFill of zeros
	Peak             float32
}

// OpusStream turns in-order Opus packets into a 16 kHz stream for a real-time sink: it
// writes as many samples as the RTP timestamps advance, so a jitter buffer further down
// never drifts, except that a gap writes at most maxGapFill of zeros (the sink has
// played the rest as underrun silence while no packets came). Decoded audio passes
// through, lost packets are concealed (FEC when the next packet allows it, else PLC),
// and DTX pauses (a timestamp jump with contiguous sequence numbers) become zeros,
// since PLC there would smear the last syllable over the pause (m2-verify media §2).
type OpusStream struct {
	// OnSound, if set before the first Write, runs once: at the first packet that decodes
	// to more than silence (IsSound).
	OnSound func()

	dst     Sink
	dec     *OpusDecoder
	zeros   []float32
	started bool
	prevTS  uint32 // of the last decoded packet
	prevDur int    // its duration in 48 kHz ticks
	pending int    // lost seqs carried over skipped packets

	mu  sync.Mutex
	acc StreamStats
}

// NewOpusStream returns a stream that writes into dst.
func NewOpusStream(dst Sink) (*OpusStream, error) {
	dec, err := NewOpusDecoder()
	if err != nil {
		return nil, err
	}
	return &OpusStream{dst: dst, dec: dec, zeros: make([]float32, maxPacketSamples)}, nil
}

// Write handles the next packet from the Reorder. Called only from the track reader
// goroutine.
func (s *OpusStream) Write(o Ordered) {
	var st StreamStats
	st.Packets = 1
	st.Lost = o.Lost
	defer s.merge(&st)

	k := s.pending + o.Lost
	dur := OpusPacketTicks48(o.Payload)
	switch {
	case len(o.Payload) == 0:
		// pion strips padding, so this was a padding-only packet: no audio, no loss.
		s.pending = k
		return
	case dur == 0:
		// Its audio is gone like a lost packet's; conceal it with the next one.
		st.DecodeErrors++
		s.pending = k + 1
		return
	}
	s.pending = 0

	if s.started {
		gap := int32(o.TS - (s.prevTS + uint32(s.prevDur)))
		switch {
		case gap > maxGap48 || gap < -int32(dur):
			st.Resyncs++
		case k == 0 && gap <= 0:
			s.continues()
		case k == 0:
			st.DTXGaps++
			st.DTXSamples += int(gap) / 3
			s.writeZeros(&st, min(int(gap)/3, maxGapFill))
		default:
			if int(gap) <= k*s.prevDur { // longer than what is lost: a pause in it
				s.continues()
			}
			s.conceal(&st, k, int(gap), o.Payload)
		}
	}
	s.started, s.prevTS, s.prevDur = true, o.TS, dur

	if len(o.Payload) <= 2 {
		st.DTXPackets++
	}
	pcm, err := s.dec.Decode(o.Payload)
	if err != nil {
		st.DecodeErrors++
		s.writeZeros(&st, dur/3)
		return
	}
	if s.OnSound != nil && IsSound(pcm) {
		s.OnSound()
		s.OnSound = nil
	}
	s.write(&st, pcm)
}

// continues tells a sink that cares (a Ring) that the audio goes on without a pause.
func (s *OpusStream) continues() {
	if c, ok := s.dst.(interface{ Continue() }); ok {
		c.Continue()
	}
}

// conceal fills the k lost packets before next. The timestamp gap says how long they
// were; it is capped at k packets of the previous duration (the rest of a longer gap
// is a DTX pause inside the loss) and at 120 ms (PLC has faded to silence by then); of
// the silence after it at most maxGapFill is written.
func (s *OpusStream) conceal(st *StreamStats, k, gap int, next []byte) {
	span := k * s.prevDur / 3
	missing := span
	if gap > 0 {
		missing = gap / 3
	}
	n := min(missing, span, maxPacketSamples) / concealStep * concealStep
	silence := missing - n
	st.ConcealedSamples += missing
	if n > 0 {
		// FEC only when the concealed span ends right where next begins.
		pcm, fec, err := s.dec.Conceal(n, next, silence == 0)
		switch {
		case err != nil:
			st.DecodeErrors++
			s.writeZeros(st, n)
		case fec:
			st.FEC++
			st.PLCFrames += k - 1
			s.write(st, pcm)
		default:
			st.PLCFrames += k
			s.write(st, pcm)
		}
	}
	s.writeZeros(st, min(silence, maxGapFill))
}

func (s *OpusStream) write(st *StreamStats, pcm []float32) {
	for _, v := range pcm {
		st.Peak = max(st.Peak, float32(math.Abs(float64(v))))
	}
	st.Samples += len(pcm)
	s.dst.WritePCM(pcm)
}

func (s *OpusStream) writeZeros(st *StreamStats, n int) {
	st.Samples += n
	for n > 0 {
		c := min(n, len(s.zeros))
		s.dst.WritePCM(s.zeros[:c])
		n -= c
	}
}

func (s *OpusStream) merge(st *StreamStats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acc.Add(*st)
}

// Add folds b into a, e.g. to sum intervals.
func (a *StreamStats) Add(b StreamStats) {
	a.Packets += b.Packets
	a.Lost += b.Lost
	a.FEC += b.FEC
	a.PLCFrames += b.PLCFrames
	a.DTXPackets += b.DTXPackets
	a.DTXGaps += b.DTXGaps
	a.Resyncs += b.Resyncs
	a.DecodeErrors += b.DecodeErrors
	a.Samples += b.Samples
	a.DTXSamples += b.DTXSamples
	a.ConcealedSamples += b.ConcealedSamples
	a.Peak = max(a.Peak, b.Peak)
}

// Take returns the counters since the previous Take and resets them. Safe to call from
// any goroutine.
func (s *OpusStream) Take() StreamStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.acc
	s.acc = StreamStats{}
	return st
}
