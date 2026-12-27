package sigleg

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

const (
	audioLogStart = 15 * time.Second // every take gets a line this long, from the accept
	audioLogEvery = 30 * time.Second // then one line per this
)

// audioLog logs an answered call's audio from the core's stats takes (one a second): a
// line each at the start, where calls stutter, then a sum now and then and the total.
type audioLog struct {
	log          zerolog.Logger
	began, since time.Time // the first take; the last line
	part, total  sig.Stats
	ended        bool
}

func (a *audioLog) take(s sig.Stats, ended bool) {
	if a.ended {
		return
	}
	now := time.Now()
	if a.began.IsZero() {
		a.began, a.since = now, now
	}
	a.part.Add(s)
	a.total.Add(s)
	if now.Sub(a.began) < audioLogStart || now.Sub(a.since) >= audioLogEvery {
		logAudio(a.log, "signal audio", a.part)
		a.part, a.since = sig.Stats{}, now
	}
	if a.ended = ended; ended {
		logAudio(a.log, "signal audio of the whole call", a.total)
	}
}

// logAudio writes one line: the peer's audio as it came (in_*, and rtp, every stream that
// authenticated), what became of it, and ours as sent and as the peer reports it.
func logAudio(log zerolog.Logger, msg string, s sig.Stats) {
	ms := func(samples int) int64 { return media.Duration(samples).Milliseconds() }
	log.Info().
		Str("in_ms", counts(s.Frames, func(n int) string { return fmt.Sprint(n) })).
		Str("rtp", counts(s.In, func(k sig.Stream) string { return fmt.Sprintf("%d/%d", k.SSRC, k.PT) })).
		Int64("in_gap_ms", s.ArrivalGap.Milliseconds()).
		Int64("in_delay_range_ms", (s.DelayMax-s.DelayMin).Milliseconds()).Int64("in_jitter_ms", s.Jitter.Milliseconds()).
		Int("lost", s.Stream.Lost).Int("late", s.Reorder.Late).Int("dup", s.Reorder.Dup).Int("resync", s.Reorder.Resyncs).
		Int("early", s.EarlyAudio).Int("srtp_fail", s.SRTPFail).
		Int("fec", s.Stream.FEC).Int("plc", s.Stream.PLCFrames).Int("pauses", s.Stream.DTXGaps).Int("bad", s.Stream.DecodeErrors).
		Int("dry", s.Rx.Underruns).Int("dry_late", s.Rx.Late).Int64("cut_ms", ms(s.Rx.Dropped)).
		Int64("buf_ms", ms(s.Rx.Fill)).Int64("buf_extra_ms", ms(s.Rx.Extra)).Uint8("level", level(s.Stream.Peak)).
		Int("tx", s.TxPackets).Int("tx_silent", s.TxSilent).
		Float64("tx_loss", s.PeerLoss).Int64("tx_jitter_ms", s.PeerJitter.Milliseconds()).
		Msg(msg)
}

// level is a peak in -dBFS, 0 loudest to 127 silence.
func level(peak float32) uint8 { return media.AudioLevel([]float32{peak}) }

// counts is "20:3 60:14": m by name, in the keys' printed order.
func counts[K comparable](m map[K]int, name func(K) string) string {
	var out []string
	for k, n := range m {
		out = append(out, fmt.Sprintf("%s:%d", name(k), n))
	}
	slices.SortFunc(out, func(a, b string) int { return cmp.Or(cmp.Compare(len(a), len(b)), strings.Compare(a, b)) })
	return strings.Join(out, " ")
}
