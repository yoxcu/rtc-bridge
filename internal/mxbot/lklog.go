package mxbot

import (
	"math"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

// LogLKInterval logs one interval of the LiveKit leg: a line per remote track (with the
// interval stats of the ring its audio goes through, from rings) and one for our side.
func LogLKInterval(log zerolog.Logger, s lk.Stats, mem rtc.MembershipStats, rings func(lk.RemoteTrack) media.RingStats) {
	ms := func(n int) int64 { return media.Duration(n).Milliseconds() }
	for _, t := range s.Tracks {
		ring := rings(t.RemoteTrack)
		log.Info().Str("identity", t.Identity).
			Int("pkts", t.Packets).Int("lost", t.Lost).Int("fec", t.FEC).Int("plc", t.PLCFrames).
			Int("dtx_pkts", t.DTXPackets).Int("dtx_gaps", t.DTXGaps).Int64("dtx_ms", ms(t.DTXSamples)).Int64("rx_ms", ms(t.Samples)).Float64("peak_dbfs", probe.DBFS(t.Peak)).
			Int("late", t.Reorder.Late).Int("dup", t.Reorder.Dup).
			Int64("ring_fill_ms", ms(ring.Fill)).Int("ring_underruns", ring.Underruns).
			Bool("ended", t.Ended).Msg("media")
	}
	e := log.Info().Int("tx_frames", s.TxFrames).Float64("tx_kb", math.Round(float64(s.TxBytes)/100)/10).
		Int("restarts", mem.Restarts).Int("restart_errors", mem.RestartErrors)
	if s.TxErrors > 0 {
		e = e.Int("tx_errors", s.TxErrors)
	}
	e.Msg("tx")
}
