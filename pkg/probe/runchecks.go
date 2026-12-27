package probe

import (
	"fmt"
	"time"
)

// Run thresholds (M3, M4), for the bridge runs (rtc-bridge run, sig-test -bridge).
const (
	// MaxRingDelay is how soon after the trigger (an offer, or a dial command) the room must ring.
	MaxRingDelay = 5 * time.Second
	// MaxAnswerDelay is how soon after the first human membership the far side must be
	// answered (inbound) or dialled (outbound).
	MaxAnswerDelay = 2 * time.Second
)

// RingCheck judges that the room rang soon after the trigger. rang is when the ring
// went out, ringErr why it failed, firstJoin when the first human membership was seen
// and started when the trigger reached us (all zero or nil when they did not happen).
// Without a ring it fails when ringing was due (ringErr, whatever the result), not when
// someone was in the call first, nor when the call ended (or failed, which has its own
// line) before it.
func RingCheck(rang time.Time, ringErr error, firstJoin, started time.Time, trigger string) Check {
	const name = "rang the room"
	switch {
	case !rang.IsZero():
		d := rang.Sub(started)
		return Check{Pass: d <= MaxRingDelay, Name: name,
			What: fmt.Sprintf("%.1f s after %s (need ≤ %.0f s)", d.Seconds(), trigger, MaxRingDelay.Seconds())}
	case ringErr != nil:
		return Check{Name: name, What: "no ring sent: " + ringErr.Error()}
	case !firstJoin.IsZero():
		return Check{Info: true, Name: name, What: "no ring: someone was already in the call"}
	}
	return Check{Info: true, Name: name, What: "no ring: the call ended before it"}
}

// JoinCheck judges how soon the far side was answered (inbound) or dialled (outbound)
// after the first human membership was seen: d is that delay.
func JoinCheck(name string, d time.Duration) Check {
	return Check{Pass: d <= MaxAnswerDelay, Name: name,
		What: fmt.Sprintf("%.1f s after the first membership (need ≤ %.0f s)", d.Seconds(), MaxAnswerDelay.Seconds())}
}
