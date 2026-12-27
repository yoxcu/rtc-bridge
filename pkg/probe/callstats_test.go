package probe

import (
	"strings"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// simulate feeds CallStats one interval per second: rxMs/txMs of audio in each.
func simulate(rxMs, txMs []int, peak float32) (*CallStats, time.Time) {
	t0 := time.Unix(1000, 0)
	st := &CallStats{Answered: t0, Engine: "meowcaller", ReadyEvent: "OnReady"}
	st.MarkReady(t0.Add(800 * time.Millisecond))
	now := t0
	for i := range max(len(rxMs), len(txMs)) {
		now = now.Add(time.Second)
		var rx, tx media.RingStats
		if i < len(rxMs) {
			rx = media.RingStats{In: media.Samples(time.Duration(rxMs[i]) * time.Millisecond), Writes: rxMs[i] / 60, Peak: peak}
		}
		if i < len(txMs) {
			tx = media.RingStats{Out: media.Samples(time.Duration(txMs[i]) * time.Millisecond)}
		}
		st.Add(now, rx, tx)
	}
	return st, now
}

func repeat(v, n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = v
	}
	return s
}

func find(v Verdict, name string) Check {
	c, ok := v.Find(name)
	if !ok {
		panic("no check " + name)
	}
	return c
}

func print(v Verdict) string {
	var b strings.Builder
	v.Print(&b, "test", "Listen.")
	return b.String()
}

func TestCallVerdictGoodCall(t *testing.T) {
	rx := append([]int{200}, repeat(1000, 19)...) // audio starts 0.8 s in
	st, end := simulate(rx, repeat(1000, 20), 0.3)
	if v := st.Verdict(end); !v.OK() {
		t.Fatal(print(v))
	}
}

// TestCallVerdictGolden pins the block wa-test prints for the same checks.
func TestCallVerdictGolden(t *testing.T) {
	rx := append([]int{200}, repeat(1000, 19)...)
	st, end := simulate(rx, repeat(1000, 20), 0.3)
	want := "\n===== test =====\n" +
		"[PASS] call long enough to judge            20.0 s answered (need ≥ 10 s)\n" +
		"[PASS] inbound media started                0.8 s after answering (need ≤ 5 s)\n" +
		"[PASS] inbound packets kept arriving        longest gap 0 s (need ≤ 2 s)\n" +
		"[INFO] inbound audio coverage               19.2 s over 19.2 s (100 %), 307 packets; well under 100 % is DTX while you are quiet\n" +
		"[PASS] inbound audio not silent             peak -10.5 dBFS (need > -40; speak into the phone)\n" +
		"[PASS] outbound audio taken by meowcaller   20.0 s over 20.0 s (100 %, need ≥ 90 %)\n" +
		"[INFO] buffer events                        rx underruns 0, rx overflows 0, tx underruns 0\n" +
		"OVERALL: PASS (machine checks). Listen.\n" +
		strings.Repeat("=", 48) + "\n"
	if got := print(st.Verdict(end)); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestCallVerdictTruncatedInbound(t *testing.T) {
	// meowcaller #36 shape: ~7 packets of audio, then nothing.
	st, end := simulate([]int{420}, repeat(1000, 20), 0.3)
	v := st.Verdict(end)
	if v.OK() {
		t.Fatal("truncated inbound audio passed")
	}
	if c := find(v, "inbound packets kept arriving"); c.Pass {
		t.Fatalf("gap check passed: %s", c.What)
	}
	if !st.LastAudio(end).Equal(time.Unix(1001, 0)) {
		t.Fatalf("LastAudio %v", st.LastAudio(end))
	}
}

func TestCallVerdictDTX(t *testing.T) {
	// rx_ms per second from the first real call on the test server (2026-10-28): full rate
	// while talking, one comfort-noise packet every ~400 ms while quiet. 45 % coverage.
	rx := []int{360, 1020, 960, 600, 180, 120, 180, 120, 120, 180, 900, 480, 900, 960, 480, 1020, 300,
		960, 420, 960, 720, 960, 360, 1020, 360, 1020, 120, 540, 840, 120, 180, 300, 120, 180, 240,
		240, 120, 180, 120, 120, 180, 120, 180, 120}
	st, end := simulate(rx, repeat(1000, len(rx)), 0.9)
	if v := st.Verdict(end); !v.OK() {
		t.Fatal(print(v))
	}
}

func TestCallVerdictStalledInbound(t *testing.T) {
	// Packets stop for 3 s in the middle, then resume.
	rx := append(append(repeat(1000, 5), 0, 0, 0), repeat(1000, 10)...)
	st, end := simulate(rx, repeat(1000, len(rx)), 0.3)
	if c := find(st.Verdict(end), "inbound packets kept arriving"); c.Pass {
		t.Fatalf("3 s stall passed: %s", c.What)
	}
}

func TestCallVerdictSilentInbound(t *testing.T) {
	// meowcaller #22 shape: packets arrive but decode to digital silence.
	st, end := simulate(repeat(1000, 20), repeat(1000, 20), 0)
	if c := find(st.Verdict(end), "inbound audio not silent"); c.Pass {
		t.Fatal("silent inbound passed")
	}
}

func TestCallVerdictNoMedia(t *testing.T) {
	t0 := time.Unix(1000, 0)
	st := &CallStats{Answered: t0, Engine: "meowcaller", ReadyEvent: "OnReady"}
	v := st.Verdict(t0.Add(30 * time.Second))
	if v.OK() || find(v, "inbound media started").Pass {
		t.Fatal("no-media call passed")
	}
	if c := find(v, "inbound media started"); c.What != "meowcaller never decoded an inbound packet (OnReady)" {
		t.Fatalf("%q", c.What)
	}
	if c := find(v, "outbound audio taken by meowcaller"); c.What != "meowcaller never pulled a frame" {
		t.Fatalf("%q", c.What)
	}
	st.Engine, st.ReadyEvent = "pkg/sig", ""
	if c := find(st.Verdict(t0), "inbound media started"); c.What != "pkg/sig never decoded an inbound packet" {
		t.Fatalf("%q", c.What)
	}
}

func TestCallVerdictReadyBeforeAccept(t *testing.T) {
	// An outgoing call's media runs from the offer ack: the callee's first packet may
	// be decoded before the accept.
	st, end := simulate(repeat(1000, 20), repeat(1000, 20), 0.3)
	st.ready = st.Answered.Add(-3 * time.Second)
	if c := find(st.Verdict(end), "inbound media started"); !c.Pass || !strings.HasPrefix(c.What, "0.0 s") {
		t.Fatalf("ready before the accept: %+v", c)
	}
}

// An outgoing call's stats include the ringing: a few packets from the callee's
// phone, then nothing until the accept. Only gaps after the answer count.
func TestCallVerdictGapBeforeAccept(t *testing.T) {
	rx := append(append([]int{120}, repeat(0, 10)...), repeat(1000, 20)...)
	st, end := simulate(rx, repeat(1000, len(rx)), 0.3)
	st.Answered = time.Unix(1011, 0) // the end of the last silent interval
	if c := find(st.Verdict(end), "inbound packets kept arriving"); !c.Pass {
		t.Fatalf("ringing gap failed the answered call: %s", c.What)
	}
	// The same gap straddling the answer counts from it.
	st.Answered = time.Unix(1008, 0)
	if g := st.RxGaps(end); len(g) != 2 || g[0] != (RxGap{st.Answered, time.Unix(1011, 0)}) || g[1] != (RxGap{end, end}) {
		t.Fatalf("gaps %v", g)
	}
	if c := find(st.Verdict(end), "inbound packets kept arriving"); c.Pass {
		t.Fatalf("3 s gap after the answer passed: %s", c.What)
	}
}
