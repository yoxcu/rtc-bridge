package media

import (
	"context"
	"sync"
	"time"
)

// Clock makes tickers and tells the time, so pipelines can run in virtual time in tests.
type Clock interface {
	NewTicker(d time.Duration) Ticker
	Now() time.Time
}

// Ticker is the part of *time.Ticker that pipelines use.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// RealClock is the wall clock.
type RealClock struct{}

func (RealClock) NewTicker(d time.Duration) Ticker { return realTicker{time.NewTicker(d)} }
func (RealClock) Now() time.Time                   { return time.Now() }

type realTicker struct{ t *time.Ticker }

func (t realTicker) C() <-chan time.Time { return t.t.C }
func (t realTicker) Stop()               { t.t.Stop() }

// Pump is the pacer between two clock domains: on every tick it pulls one frame of
// frame samples from src and pushes it to dst, writing silence when src has nothing,
// so dst sees a gap-free stream at the clock's rate. It returns when ctx is done.
func Pump(ctx context.Context, clk Clock, frame int, src Source, dst Sink) {
	t := clk.NewTicker(Duration(frame))
	defer t.Stop()
	buf := make([]float32, frame)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			if !src.ReadPCM(buf) {
				clear(buf)
			}
			dst.WritePCM(buf)
		}
	}
}

// FakeClock is a Clock for tests: its tickers fire only from Advance.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*fakeTicker
}

type fakeTicker struct {
	clk     *FakeClock
	c       chan time.Time
	done    chan struct{} // closed by Stop, so Advance never blocks on a dead ticker
	period  time.Duration
	next    time.Time
	stopped bool
}

func (c *FakeClock) NewTicker(d time.Duration) Ticker {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTicker{clk: c, c: make(chan time.Time), done: make(chan struct{}), period: d, next: c.now.Add(d)}
	c.tickers = append(c.tickers, t)
	return t
}

// Now is the virtual time: the zero time.Time plus everything Advance moved it.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Tickers returns how many tickers are running, so a test can wait for a goroutine to
// have created its ticker before advancing.
func (c *FakeClock) Tickers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.tickers {
		if !t.stopped {
			n++
		}
	}
	return n
}

// Advance moves time forward by d and delivers every tick that falls due, in time
// order. Each delivery blocks until the ticker's goroutine receives it, so when Advance
// returns every tick has been taken or its ticker stopped (unlike time.Ticker, ticks
// are never dropped).
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	end := c.now.Add(d)
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var due *fakeTicker
		for _, t := range c.tickers {
			if !t.stopped && !t.next.After(end) && (due == nil || t.next.Before(due.next)) {
				due = t
			}
		}
		if due == nil {
			c.now = end
			c.mu.Unlock()
			return
		}
		c.now = due.next
		due.next = due.next.Add(due.period)
		at := c.now
		c.mu.Unlock()
		select {
		case due.c <- at:
		case <-due.done:
		}
	}
}

func (t *fakeTicker) C() <-chan time.Time { return t.c }

func (t *fakeTicker) Stop() {
	t.clk.mu.Lock()
	defer t.clk.mu.Unlock()
	if !t.stopped {
		t.stopped = true
		close(t.done)
	}
}
