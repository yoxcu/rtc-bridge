// Package probe holds what the test commands (cmd/rtc-bridge, sig-test) share: the
// verdict block the user pastes back, the QR display and the audio-call statistics a
// verdict is judged on (sg-plan SD22).
package probe

import (
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

// Thresholds shared by the test verdicts.
const (
	// MaxRxGap is the longest run without inbound packets a test accepts. The senders
	// use DTX (the phone, Element Call): while you are quiet they send only a
	// comfort-noise packet every ~400 ms, so inbound audio covers well under 100 % of a
	// healthy call. A stream that stops (meowcaller #36 #37) shows up as a gap instead;
	// loss during speech is for the ear.
	MaxRxGap = 2 * time.Second
	// MinPeakDBFS is the peak inbound audio must exceed not to count as silent.
	MinPeakDBFS = -40
)

// GapCheck judges the longest run without inbound packets.
func GapCheck(name string, gap time.Duration) Check {
	return Check{Pass: gap <= MaxRxGap, Name: name,
		What: fmt.Sprintf("longest gap %.0f s (need ≤ %.0f s)", gap.Seconds(), MaxRxGap.Seconds())}
}

// PeakCheck judges that inbound audio is not silent; hint says how to fix it.
func PeakCheck(name string, peak float32, hint string) Check {
	return Check{Pass: DBFS(peak) > MinPeakDBFS, Name: name,
		What: fmt.Sprintf("peak %.1f dBFS (need > %d; %s)", DBFS(peak), MinPeakDBFS, hint)}
}

// Check is one line of a test command's verdict.
type Check struct {
	Pass bool
	Info bool // informational, never fails
	Name string
	What string
}

// Verdict is a test command's result block.
type Verdict []Check

// OK reports whether every check that can fail passed.
func (v Verdict) OK() bool {
	for _, c := range v {
		if !c.Pass && !c.Info {
			return false
		}
	}
	return true
}

// Find returns the check called name, or false.
func (v Verdict) Find(name string) (Check, bool) {
	for _, c := range v {
		if c.Name == name {
			return c, true
		}
	}
	return Check{}, false
}

// Print renders the block the user pastes back. confirm says what the machine checks
// cannot hear.
func (v Verdict) Print(w io.Writer, title, confirm string) {
	fmt.Fprintf(w, "\n===== %s =====\n", title)
	for _, c := range v {
		tag := "FAIL"
		switch {
		case c.Info:
			tag = "INFO"
		case c.Pass:
			tag = "PASS"
		}
		fmt.Fprintf(w, "[%s] %-36s %s\n", tag, c.Name, c.What)
	}
	if v.OK() {
		fmt.Fprintf(w, "OVERALL: PASS (machine checks). %s\n", confirm)
	} else {
		fmt.Fprintln(w, "OVERALL: FAIL — see the failed checks and the log above.")
	}
	fmt.Fprintln(w, strings.Repeat("=", 48))
}

// DBFS is the peak level in dBFS, floored at -99 (meaning "digital silence").
func DBFS(peak float32) float64 {
	if peak <= 0 {
		return -99
	}
	return math.Round(math.Max(-99, 20*math.Log10(float64(peak)))*10) / 10
}
