package mxbot

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The per-second LiveKit lines keep the keys lk-test and run have always logged.
func TestLogLKInterval(t *testing.T) {
	track := lk.RemoteTrack{Identity: "@bob:hs:DEV", TrackSID: "TR_1"}
	s := lk.Stats{TxFrames: 50, TxBytes: 4150, Tracks: []lk.TrackStats{{RemoteTrack: track,
		StreamStats: media.StreamStats{Packets: 50, Lost: 1, Samples: media.SampleRate, Peak: 0.5}}}}
	var buf bytes.Buffer
	LogLKInterval(zerolog.New(&buf), s, rtc.MembershipStats{Restarts: 1},
		func(t lk.RemoteTrack) media.RingStats {
			return media.RingStats{Fill: media.SampleRate / 10, Underruns: 2}
		})
	want := []string{
		`{"level":"info","identity":"@bob:hs:DEV","pkts":50,"lost":1,"fec":0,"plc":0,"dtx_pkts":0,"dtx_gaps":0,` +
			`"dtx_ms":0,"rx_ms":1000,"peak_dbfs":-6,"late":0,"dup":0,"ring_fill_ms":100,"ring_underruns":2,` +
			`"ended":false,"message":"media"}`,
		`{"level":"info","tx_frames":50,"tx_kb":4.2,"restarts":1,"restart_errors":0,"message":"tx"}`,
	}
	if got := strings.Split(strings.TrimSpace(buf.String()), "\n"); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("logged\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
