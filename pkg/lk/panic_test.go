package lk

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
)

// A panic on a goroutine of the room's ends the room, which ends the call (SD82).
func TestPanicEndsTheRoom(t *testing.T) {
	for name, start := range map[string]func(r *Room){
		"async": func(r *Room) { r.async(func() { panic("boom") }) },
		"spawn": func(r *Room) { _ = r.spawn("test", context.Background(), nil, func(context.Context) { panic("boom") }) },
	} {
		r := &Room{o: Options{Log: zerolog.Nop()}, done: make(chan struct{})}
		start(r)
		<-r.Done()
		r.wg.Wait()
		if r.Reason() != "internal error" || r.Superseded() {
			t.Errorf("%s: %q, superseded %v", name, r.Reason(), r.Superseded())
		}
	}
}
