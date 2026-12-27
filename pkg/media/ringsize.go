package media

import "time"

// The receive rings' size, the one copy for every leg and participant (sg2-plan SD32):
// pkg/bridge's per-participant rings, pkg/sig's peer ring and wa.DefaultRing. They
// absorb the far side's 60 ms packets (meowcaller's pulls, Signal's ptime) on one side
// and LiveKit's and our 20 ms frames on the other, plus network jitter.
const (
	RingPrefill = 100 * time.Millisecond // buffered before a ring starts reading
	RingMax     = 300 * time.Millisecond // beyond this a write drops down to RingPrefill
)
