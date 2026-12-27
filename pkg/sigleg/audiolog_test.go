package sigleg_test

import (
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
)

// The audio line of an answered call: nothing before the accept, one per take at the
// start, and the sum at the end.
func TestAudioLog(t *testing.T) {
	c, log := newOutCall(), &syncBuf{}
	l := sigleg.NewOutbound(c, zerolog.New(log))
	c.stats = sig.Stats{
		In:     map[sig.Stream]int{{SSRC: 2002, PT: 102}: 17, {SSRC: 13, PT: 101}: 1},
		Frames: map[int]int{60: 16, 20: 1}, ArrivalGap: 140 * time.Millisecond, DelayMin: -10 * time.Millisecond, DelayMax: 90 * time.Millisecond,
		SRTPFail: 2, Rx: media.RingStats{Late: 1, Extra: 640}, TxPackets: 16, PeerLoss: 0.25,
	}
	l.Stats()
	if log.String() != "" {
		t.Errorf("before the accept: %s", log)
	}
	close(c.accepted)
	l.Stats()
	l.Stats()
	c.finish(sig.End{Kind: sig.EndRemote})
	l.Stats()
	l.Stats() // after the total
	lines := strings.Split(strings.TrimSpace(log.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("%d lines: %s", len(lines), log)
	}
	for _, want := range []string{`"in_ms":"20:1 60:16"`, `"rtp":"13/101:1 2002/102:17"`, `"in_gap_ms":140`, `"in_delay_range_ms":100`,
		`"srtp_fail":2`, `"dry_late":1`, `"buf_extra_ms":40`, `"tx_loss":0.25`, `"message":"signal audio"`} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("no %s in %s", want, lines[0])
		}
	}
	for _, want := range []string{`"in_ms":"20:3 60:48"`, `"srtp_fail":6`, `"tx":48`, `"message":"signal audio of the whole call"`} {
		if !strings.Contains(lines[3], want) {
			t.Errorf("no %s in %s", want, lines[3])
		}
	}
}
