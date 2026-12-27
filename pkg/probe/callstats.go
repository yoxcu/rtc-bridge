package probe

import (
	"fmt"
	"slices"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// CallStats accumulates per-second ring stats into what an audio call is judged on
// (M1's checks).
type CallStats struct {
	// Answered is when the call was answered; set it before the first Add.
	Answered time.Time
	// Engine names the call stack in the verdict ("meowcaller", "pkg/sig"); ReadyEvent
	// the signal MarkReady stands for, shown when it never came ("OnReady"; "" for none).
	Engine, ReadyEvent string

	ready      time.Time // first inbound packet decoded
	firstRx    time.Time // first second with inbound samples
	lastRx     time.Time // last second with inbound samples
	prev       time.Time // the previous interval's end
	rxGaps     []RxGap   // runs of intervals without an inbound packet, after the first, closed by one
	firstTx    time.Time // first second the call stack took outbound audio
	rxSamples  int
	rxPackets  int
	rxPeak     float32
	txSamples  int
	rxUnder    int
	rxOverflow int
	txUnder    int
}

// RxGap is a run of intervals without inbound packets: from the end of the last one
// with packets to the end of the last one without.
type RxGap struct{ From, To time.Time }

// MarkReady records the first decoded inbound packet; later calls are ignored.
func (s *CallStats) MarkReady(t time.Time) {
	if s.ready.IsZero() {
		s.ready = t
	}
}

// Add folds in one interval ending at now: rx is the inbound ring's stats, tx the
// outbound's.
func (s *CallStats) Add(now time.Time, rx, tx media.RingStats) {
	if rx.In > 0 {
		if s.firstRx.IsZero() {
			s.firstRx = now.Add(-media.Duration(rx.In)) // interval granularity: good enough
		}
		if !s.lastRx.IsZero() && s.prev.After(s.lastRx) {
			s.rxGaps = append(s.rxGaps, RxGap{s.lastRx, s.prev})
		}
		s.lastRx = now
	}
	s.prev = now
	if tx.Out > 0 && s.firstTx.IsZero() {
		s.firstTx = now.Add(-media.Duration(tx.Out))
	}
	s.rxSamples += rx.In
	s.rxPackets += rx.Writes
	s.rxPeak = max(s.rxPeak, rx.Peak)
	s.txSamples += tx.Out
	s.rxUnder += rx.Underruns
	s.rxOverflow += rx.Overflows
	s.txUnder += tx.Underruns
}

// LastAudio is when inbound audio last arrived (the answer time if it never did).
func (s *CallStats) LastAudio(now time.Time) time.Time {
	if s.lastRx.IsZero() {
		return s.Answered
	}
	return s.lastRx
}

// RxGaps is the inbound gaps of a call that ended at end, the one up to end last (empty
// or negative if the last stats landed at or after it); none if no audio ever came. Only
// the time after the answer counts: an outgoing call's stats include the ringing, when
// the callee's phone may send a few packets and then nothing.
func (s *CallStats) RxGaps(end time.Time) []RxGap {
	if s.lastRx.IsZero() {
		return nil
	}
	var gaps []RxGap
	for _, g := range append(slices.Clip(s.rxGaps), RxGap{s.lastRx, end}) {
		if g.To.After(s.Answered) {
			if g.From.Before(s.Answered) {
				g.From = s.Answered
			}
			gaps = append(gaps, g)
		}
	}
	return gaps
}

// Outbound is the audio the call stack took, in samples, and how many of its pulls found
// none to take.
func (s *CallStats) Outbound() (samples, underruns int) { return s.txSamples, s.txUnder }

// Verdict judges the call. Thresholds: inbound audio must start within 5 s of
// answering, never pause for more than MaxRxGap, and not be digital silence; the
// truncated/silent inbound bugs (meowcaller #22 #24 #36 #37 #43) fail this.
func (s *CallStats) Verdict(end time.Time) Verdict {
	var v Verdict
	callDur := end.Sub(s.Answered)
	v = append(v, Check{Pass: callDur >= 10*time.Second, Name: "call long enough to judge",
		What: fmt.Sprintf("%.1f s answered (need ≥ 10 s)", callDur.Seconds())})

	if s.ready.IsZero() {
		what := s.Engine + " never decoded an inbound packet"
		if s.ReadyEvent != "" {
			what += " (" + s.ReadyEvent + ")"
		}
		v = append(v, Check{Name: "inbound media started", What: what})
	} else {
		d := max(0, s.ready.Sub(s.Answered)) // an outgoing call's media may start before the accept
		v = append(v, Check{Pass: d <= 5*time.Second, Name: "inbound media started",
			What: fmt.Sprintf("%.1f s after answering (need ≤ 5 s)", d.Seconds())})
	}

	if s.firstRx.IsZero() {
		v = append(v, Check{Name: "inbound packets kept arriving", What: "no inbound audio at all"})
	} else {
		var gap time.Duration
		for _, g := range s.RxGaps(end) {
			gap = max(gap, g.To.Sub(g.From))
		}
		v = append(v, GapCheck("inbound packets kept arriving", gap))
		rxDur := media.Duration(s.rxSamples)
		span := end.Sub(s.firstRx)
		v = append(v, Check{Info: true, Name: "inbound audio coverage",
			What: fmt.Sprintf("%.1f s over %.1f s (%.0f %%), %d packets; well under 100 %% is DTX while you are quiet",
				rxDur.Seconds(), span.Seconds(), 100*rxDur.Seconds()/span.Seconds(), s.rxPackets)})
	}
	v = append(v, PeakCheck("inbound audio not silent", s.rxPeak, "speak into the phone"))

	name := "outbound audio taken by " + s.Engine
	if s.firstTx.IsZero() {
		v = append(v, Check{Name: name, What: s.Engine + " never pulled a frame"})
	} else {
		span := end.Sub(s.firstTx)
		pct := 100 * media.Duration(s.txSamples).Seconds() / span.Seconds()
		v = append(v, Check{Pass: pct >= 90, Name: name,
			What: fmt.Sprintf("%.1f s over %.1f s (%.0f %%, need ≥ 90 %%)",
				media.Duration(s.txSamples).Seconds(), span.Seconds(), pct)})
	}
	v = append(v, Check{Info: true, Name: "buffer events",
		What: fmt.Sprintf("rx underruns %d, rx overflows %d, tx underruns %d", s.rxUnder, s.rxOverflow, s.txUnder)})
	return v
}
