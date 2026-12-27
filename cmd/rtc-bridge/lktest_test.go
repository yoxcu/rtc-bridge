package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

var alice = lk.RemoteTrack{Identity: "@alice:example.org:ALICEDEV", TrackSID: "TR_a"}

// second is one interval of one remote track.
type second struct {
	pkts, lost int
	ended      bool
}

// simulateLK runs lkStats over one second per entry: the track's packets (reported
// from its first packet on, as lk.Room.Take does for a subscribed track), a restart
// of the membership every 4 s (errs lists the seconds whose restart failed instead),
// and our track bound after boundAfter.
func simulateLK(track []second, peak float32, boundAfter time.Duration, errs ...int) (*lkStats, time.Time) {
	t0 := time.Unix(1000, 0)
	st := &lkStats{start: t0}
	if boundAfter > 0 {
		st.markBound(t0.Add(boundAfter))
	}
	now, seen := t0, false
	for i, s := range track {
		now = now.Add(time.Second)
		var ms rtc.MembershipStats
		if i%4 == 0 {
			ms.Restarts = 1
			for _, e := range errs {
				if e == i {
					ms = rtc.MembershipStats{RestartErrors: 1, LastError: "restart delayed leave: 429"}
				}
			}
		}
		var lks lk.Stats
		if seen = seen || s.pkts > 0; seen {
			lks.Tracks = []lk.TrackStats{{RemoteTrack: alice, Ended: s.ended,
				StreamStats: media.StreamStats{Packets: s.pkts, Lost: s.lost, Samples: s.pkts * media.FrameSamples, Peak: peak},
				Reorder:     media.ReorderStats{MaxHold: time.Duration(i%3) * 20 * time.Millisecond}}}
		}
		lks.TxFrames, lks.TxBytes, lks.RemoteSubscribedToUs = 50, 50*80, true
		st.add(now, lks, ms)
	}
	return st, now
}

func steady(n int) []second {
	s := make([]second, n)
	for i := range s {
		s[i] = second{pkts: 50}
	}
	return s
}

func lkVerdict(st *lkStats, end time.Time) probe.Verdict {
	return st.verdict(end, map[lk.RemoteTrack][]string{alice: {"rx-alice_example.org_ALICEDEV-1.wav"}})
}

func mustPass(t *testing.T, v probe.Verdict) {
	t.Helper()
	if !v.OK() {
		var b strings.Builder
		v.Print(&b, "test", "")
		t.Fatal(b.String())
	}
}

func TestLKVerdictGood(t *testing.T) {
	track := steady(20)
	track[5].lost = 2
	st, end := simulateLK(track, 0.3, 2*time.Second)
	v := lkVerdict(st, end)
	mustPass(t, v)
	if c := find(v, "track 1 loss"); !strings.Contains(c.What, "2 lost (0.2 %") {
		t.Fatal(c.What)
	}
	if c := find(v, "track 1"); c.What != "@alice:example.org:ALICEDEV (TR_a)" {
		t.Fatal(c.What)
	}
	if c := find(v, "track 1 recovery"); !strings.Contains(c.What, "max hold 40 ms") {
		t.Fatal(c.What)
	}
	if c := find(v, "outbound audio"); !strings.Contains(c.What, "1000 frames (20.0 s)") {
		t.Fatal(c.What)
	}
}

func TestLKVerdictDTX(t *testing.T) {
	// Quiet stretches with a DTX packet every 400 ms: 2-3 per second keep the gap at 0.
	track := steady(5)
	for range 10 {
		track = append(track, second{pkts: 2})
	}
	st, end := simulateLK(append(track, steady(5)...), 0.3, time.Second)
	mustPass(t, lkVerdict(st, end))
}

func TestLKVerdictLoss(t *testing.T) {
	track := steady(20)
	track[3].lost = 60 // 60 of 1060 ≈ 5.7 %
	st, end := simulateLK(track, 0.3, time.Second)
	if c := find(lkVerdict(st, end), "track 1 loss"); c.Pass {
		t.Fatalf("5.7 %% loss passed: %s", c.What)
	}
}

func TestLKVerdictStall(t *testing.T) {
	track := append(append(steady(5), second{}, second{}, second{}), steady(10)...)
	st, end := simulateLK(track, 0.3, time.Second)
	if c := find(lkVerdict(st, end), "track 1 packets kept arriving"); c.Pass || !strings.Contains(c.What, "3 s") {
		t.Fatalf("3 s stall passed: %s", c.What)
	}
}

func TestLKVerdictStoppedLiveTrack(t *testing.T) {
	// Packets stop but the track never ends: the silence up to the end counts.
	st, end := simulateLK(steady(5), 0.3, time.Second)
	end = end.Add(5 * time.Second)
	if c := find(lkVerdict(st, end), "track 1 packets kept arriving"); c.Pass {
		t.Fatalf("stopped track passed: %s", c.What)
	}
}

func TestLKVerdictStalledUntilClose(t *testing.T) {
	// Close reports every track as ended; that must not excuse a sender that went quiet.
	st, end := simulateLK(steady(5), 0.3, time.Second)
	end = end.Add(5 * time.Second)
	st.finish(end, lk.Stats{Tracks: []lk.TrackStats{{RemoteTrack: alice, Ended: true}}}, rtc.MembershipStats{})
	if c := find(lkVerdict(st, end), "track 1 packets kept arriving"); c.Pass {
		t.Fatalf("stall hidden by Close: %s", c.What)
	}
}

func TestLKVerdictEndedTrack(t *testing.T) {
	// The sender goes quiet, then leaves (EOF comes with the renegotiation): not a stall.
	track := append(steady(10), second{}, second{}, second{}, second{ended: true})
	st, end := simulateLK(track, 0.3, time.Second)
	mustPass(t, lkVerdict(st, end.Add(30*time.Second)))
}

func TestLKVerdictSilent(t *testing.T) {
	st, end := simulateLK(steady(10), 0, time.Second)
	if c := find(lkVerdict(st, end), "track 1 audio not silent"); c.Pass {
		t.Fatal("silent track passed")
	}
}

func TestLKVerdictNoTrack(t *testing.T) {
	st, end := simulateLK(make([]second, 10), 0, time.Second)
	v := lkVerdict(st, end)
	if c := find(v, "remote audio tracks"); c.Pass || v.OK() {
		t.Fatalf("no track passed: %s", c.What)
	}
}

func TestLKVerdictSetup(t *testing.T) {
	st, end := simulateLK(steady(20), 0.3, 11*time.Second)
	if c := find(lkVerdict(st, end), "joined and publishing"); c.Pass {
		t.Fatalf("11 s setup passed: %s", c.What)
	}
	st, end = simulateLK(steady(20), 0.3, 0)
	if c := find(lkVerdict(st, end), "joined and publishing"); c.Pass {
		t.Fatalf("never bound passed: %s", c.What)
	}
}

func TestLKVerdictMembership(t *testing.T) {
	st, end := simulateLK(steady(20), 0.3, time.Second, 8)
	c := find(lkVerdict(st, end), "membership kept alive")
	if !c.Pass || !strings.Contains(c.What, "1 errors") || !strings.Contains(c.What, "recovered; last: restart delayed leave: 429") {
		t.Fatalf("recovered error: %+v", c)
	}
	st, end = simulateLK(steady(20), 0.3, time.Second, 16)
	if c := find(lkVerdict(st, end), "membership kept alive"); c.Pass || !strings.Contains(c.What, "not recovered") {
		t.Fatalf("error at the end: %+v", c)
	}
}

func TestFileIdentity(t *testing.T) {
	for in, want := range map[string]string{
		"@alice:example.org:ALICEDEV": "alice_example.org_ALICEDEV",
		"@a/b:hs:../X":                "a_b_hs_.._X",
		"..":                          "_..",
		"":                            "_",
	} {
		if got := fileIdentity(in); got != want {
			t.Errorf("fileIdentity(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestToneLoopSeamless(t *testing.T) {
	s := toneLoop(440)
	// The sample after the last one is the first again: the loop has no step.
	next := 0.3 * math.Sin(2*math.Pi*440*float64(len(s))/media.SampleRate)
	if len(s) != media.SampleRate || math.Abs(next-float64(s[0])) > 1e-6 {
		t.Fatalf("len %d, wrap %v vs %v", len(s), next, s[0])
	}
	var peak float32
	for _, x := range s {
		peak = max(peak, x)
	}
	if math.Abs(float64(peak)-0.3) > 1e-3 {
		t.Fatalf("peak %v", peak)
	}
}

func TestRecorder(t *testing.T) {
	dir := t.TempDir()
	r := newRecorder(dir, zerolog.Nop())
	other := lk.RemoteTrack{Identity: alice.Identity, TrackSID: "TR_b"}
	s1, s2 := r.start(alice), r.start(other)
	if s1 == nil || s2 == nil {
		t.Fatal("no sink")
	}
	s1.WritePCM(make([]float32, media.FrameSamples))
	if st := r.ringStats(alice); st.Fill != media.FrameSamples {
		t.Fatalf("ring fill %d", st.Fill)
	}
	r.end(alice)
	r.end(other)
	r.end(other) // no recording left: a no-op
	rec := r.recordings()
	want := map[lk.RemoteTrack]string{alice: "rx-alice_example.org_ALICEDEV-1.wav", other: "rx-alice_example.org_ALICEDEV-2.wav"}
	for rt, name := range want {
		if len(rec[rt]) != 1 || rec[rt][0] != filepath.Join(dir, name) {
			t.Fatalf("%s: %v", rt.TrackSID, rec[rt])
		}
		if _, err := media.ReadWAVFile(rec[rt][0]); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if len(r.live) != 0 {
		t.Fatalf("live recordings left: %v", r.live)
	}
	if _, err := os.Stat(filepath.Join(dir, "rx-alice_example.org_ALICEDEV-3.wav")); err == nil {
		t.Fatal("unexpected third recording")
	}
}
