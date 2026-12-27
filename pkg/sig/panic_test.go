package sig

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

type panicSource struct{}

func (panicSource) ReadPCM([]float32) bool { panic("boom") }

// A panic on one of a connection's own goroutines ends the call as any error of ours, with
// a hangup, and leaves nothing behind (SD82).
func TestPanicInConnection(t *testing.T) {
	for name, boom := range map[string]func(l *loop, c *Call){
		"the audio sender": func(_ *loop, c *Call) { c.Play(panicSource{}) },
		"the read loop": func(l *loop, c *Call) {
			c.SetVideo(VideoHandler{Frame: func(media.VideoFrame) { panic("boom") }})
			if err := l.caller.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 300, 1)}); err != nil {
				t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			before := runtime.NumGoroutine()
			hooks := &videoHooks{}
			hooks.set(VideoHandler{})
			l, c := acceptedLoop(t, loopOpts{video: hooks})
			boom(l, c)
			if e := waitDone(t, c); e.Kind != EndDropped || e.Reason != guard.ErrPanic.Error() || !e.SentHangup {
				t.Errorf("%+v", e)
			}
			l.close()
			checkGoroutines(t, before)
		})
	}
}

// What the peer's packets change is unlocked again after a panic: the end of the call waits
// for goroutines that take the same locks.
func TestPanicUnlocks(t *testing.T) {
	p, v := &pionConn{}, &connVideo{}
	for name, f := range map[string]func(){
		"count":      func() { p.count(func(*Stats) { panic("boom") }) },
		"updateData": func() { p.updateData(func(*dataMessage) { panic("boom") }) },
		"video":      func() { v.locked(func() { panic("boom") }) },
	} {
		func() {
			defer guard.Recover(zerolog.Nop(), nil)
			f()
		}()
		if !p.mu.TryLock() || !p.dataMu.TryLock() || !v.mu.TryLock() {
			t.Fatalf("%s: a lock is left locked", name)
		}
		p.mu.Unlock()
		p.dataMu.Unlock()
		v.mu.Unlock()
	}
}

// A Send that panics is a send that failed: the signaller goes on.
func TestPanicInSend(t *testing.T) {
	h := newHarnessCfg(t, testTimers, zerolog.Nop(), func(c *Config) {
		send := c.Send
		c.Send = func(ctx context.Context, to Peer, m Message) error {
			if m.Kind == KindAnswer {
				panic("boom")
			}
			return send(ctx, to, m)
		}
	})
	h.ep.Receive(fromAlice(1), offerMsg(7))
	c := h.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	accepted(t, c, h.conn())
	c.Hangup("done")
	h.waitSent(KindHangup)
	waitDone(t, c)
}

// A fetch of the relays that panics is one that failed.
func TestPanicInRelayFetch(t *testing.T) {
	h := newHarness(t, testTimers)
	ctx, cancel := context.WithCancel(t.Context())
	n := 0
	done, err := h.ep.RefreshServers(ctx, 10*time.Millisecond, func(context.Context) ([]ICEServer, error) {
		if n++; n < 3 {
			panic("boom")
		}
		return []ICEServer{{URLs: []string{"turn:192.0.2.1"}}}, nil
	})
	if !errors.Is(err, guard.ErrPanic) {
		t.Errorf("the first fetch: %v", err)
	}
	waitFor(t, "the relays", h.ep.HasICEServers)
	cancel()
	<-done
}
