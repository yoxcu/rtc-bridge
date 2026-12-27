package media

import "sync"

// Switch is a Source that reads from whichever Source was set last; with none it has
// nothing. It lets a consumer that is wired once (meowcaller's player, the LiveKit
// pacer) follow a producer that comes and goes. The zero value is ready to use.
type Switch struct {
	mu  sync.Mutex // held across the read, so a replaced source is never read again
	src Source
}

// Set makes src the source from the next read on; nil = nothing. Once Set returns, the
// previous source is not read any more. Safe from any goroutine.
func (s *Switch) Set(src Source) {
	s.mu.Lock()
	s.src = src
	s.mu.Unlock()
}

// ReadPCM implements Source.
func (s *Switch) ReadPCM(dst []float32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.src != nil && s.src.ReadPCM(dst)
}
