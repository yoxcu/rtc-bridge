package media

// Source is pulled for audio. ReadPCM fills all of dst and returns true, or returns
// false when it has nothing (the caller treats that as silence). It never blocks.
type Source interface {
	ReadPCM(dst []float32) bool
}

// Sink is pushed audio of any length. WritePCM copies src and never blocks.
type Sink interface {
	WritePCM(src []float32)
}
