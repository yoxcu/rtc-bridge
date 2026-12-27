package sig

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
)

// Flush returns once OnIncoming has decided the offers received before it, in order; its
// ctx bounds the wait, not the decision.
func TestFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, defaultTimers)
		start := time.Now()
		var got []CallID
		h.ep.OnIncoming(func(c *Call) { time.Sleep(time.Second); got = append(got, c.ID()) })
		h.ep.Receive(fromAlice(1), offerMsg(1))
		h.ep.Receive(fromAlice(2), offerMsg(2))
		if err := h.ep.Flush(t.Context()); err != nil || !slices.Equal(got, []CallID{1, 2}) || time.Since(start) != 2*time.Second {
			t.Fatalf("after %s: %v %v", time.Since(start), got, err)
		}
		h.ep.Receive(fromAlice(3), offerMsg(3))
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := h.ep.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 2100*time.Millisecond {
			t.Fatalf("after %s: %v", time.Since(start), err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if len(got) != 3 {
			t.Fatalf("the offer behind a Flush that gave up was not decided: %v", got)
		}
	})
}

// With a full queue Flush waits for room instead of being dropped as a message is.
func TestFlushFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarnessLog(t, defaultTimers, zerolog.Nop())
		n := 0
		h.ep.OnIncoming(func(*Call) { n++; time.Sleep(time.Millisecond) })
		h.ep.Receive(fromAlice(1), offerMsg(1))
		synctest.Wait() // the first is being decided: the queue is empty
		for i := range receiveQueue + 5 {
			h.ep.Receive(fromAlice(DeviceID(i+2)), offerMsg(CallID(i+2)))
		}
		if err := h.ep.Flush(t.Context()); err != nil || n != receiveQueue+1 {
			t.Fatalf("%d offers decided (%v), want %d", n, err, receiveQueue+1)
		}
	})
}

// Whether the endpoint still handles the marker before a close is chance: over many closes
// both happen, and Flush never hangs.
func TestFlushClose(t *testing.T) {
	for range 40 {
		synctest.Test(t, func(t *testing.T) {
			h := newHarnessLog(t, defaultTimers, zerolog.Nop())
			h.ep.OnIncoming(func(*Call) { time.Sleep(time.Second) })
			h.ep.Receive(fromAlice(1), offerMsg(1))
			res := make(chan error, 1)
			go func() { res <- h.ep.Flush(context.Background()) }()
			synctest.Wait()
			h.ep.Close()
			if err := <-res; err != nil && !errors.Is(err, errEndpointClosed) {
				t.Fatal(err)
			}
			if err := h.ep.Flush(context.Background()); !errors.Is(err, errEndpointClosed) {
				t.Fatalf("closed: %v", err)
			}
		})
	}
}

// A panic while a message is handled ends that message's call only.
func TestPanicEndsTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &syncBuf{}
		boom := CallID(1)
		h := newHarnessCfg(t, defaultTimers, zerolog.New(logs), func(c *Config) {
			newConn := c.newConn
			c.newConn = func(cc connConfig) (connection, error) {
				if cc.callID == boom {
					panic(fmt.Errorf("secret %s", alice.ACI))
				}
				return newConn(cc)
			}
		})
		// On the endpoint's goroutine: OnIncoming.
		var seen *Call
		h.ep.OnIncoming(func(c *Call) {
			if seen = c; c.ID() == 7 {
				panic("secret " + alice.ACI)
			}
			h.calls <- c
		})
		h.ep.Receive(fromAlice(1), offerMsg(7))
		if err := h.ep.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-seen.Done()
		if e := seen.End(); e.Kind != EndDropped || e.Reason != "internal error" {
			t.Fatalf("%+v", e)
		}
		// On the call's goroutine: its connection.
		h.ep.Receive(fromAlice(2), offerMsg(boom))
		h.ep.Receive(fromAlice(3), offerMsg(3))
		bad, good := h.incoming(), h.incoming()
		if err := bad.Proceed(); !errors.Is(err, ErrEnded) {
			t.Fatalf("Proceed: %v", err)
		}
		<-bad.Done()
		if err := good.Proceed(); err != nil {
			t.Fatal(err)
		}
		notEnded(t, good)
		if s := logs.String(); strings.Count(s, "panic in call code") != 2 || strings.Contains(s, "secret") || strings.Contains(s, alice.ACI) {
			t.Fatalf("log:\n%s", s)
		}
	})
}

// SD55: the relays are fetched at once and after each interval; a failed fetch keeps the
// old ones, warns, and is retried after a minute, doubling up to the interval.
func TestRefreshServers(t *testing.T) {
	bad := errors.New("rate limited")
	const m = time.Minute
	for _, tc := range []struct {
		name  string
		every time.Duration
		fetch []error         // by number; past the end nil
		at    []time.Duration // when each fetch comes
		has   []bool          // whether there are servers after it
	}{
		{"refresh", 6 * time.Hour, []error{nil, nil, bad, nil}, []time.Duration{0, 360 * m, 720 * m, 721 * m, 1081 * m}, []bool{true, true, true, true, true}},
		{"first fails", 6 * time.Hour, []error{bad, bad, bad}, []time.Duration{0, m, 3 * m, 7 * m, 367 * m}, []bool{false, false, false, true, true}},
		{"retry at most every", 3 * m, []error{bad, bad, bad, bad}, []time.Duration{0, m, 3 * m, 6 * m, 9 * m}, []bool{false, false, false, false, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t, defaultTimers)
				ctx, cancel := context.WithCancel(t.Context())
				start, n := time.Now(), atomic.Int32{}
				done, err := h.ep.RefreshServers(ctx, tc.every, func(context.Context) ([]ICEServer, error) {
					i := int(n.Add(1)) - 1
					if i < len(tc.at) && time.Since(start) != tc.at[i] {
						t.Errorf("fetch %d after %s, want %s", i, time.Since(start), tc.at[i])
					}
					if i < len(tc.fetch) && tc.fetch[i] != nil {
						return nil, tc.fetch[i]
					}
					return []ICEServer{{URLs: []string{fmt.Sprintf("turn:%d", i)}}}, nil
				})
				if !errors.Is(err, tc.fetch[0]) {
					t.Errorf("first fetch: %v", err)
				}
				for i, at := range tc.at {
					time.Sleep(time.Until(start.Add(at)))
					synctest.Wait()
					if h.ep.HasICEServers() != tc.has[i] {
						t.Errorf("after fetch %d: servers %v", i, !tc.has[i])
					}
				}
				cancel()
				<-done
				got := n.Load()
				time.Sleep(24 * time.Hour)
				if int(got) != len(tc.at) || n.Load() != got {
					t.Errorf("%d fetches, then %d after the end; want %d", got, n.Load(), len(tc.at))
				}
			})
		})
	}
}

// A fetch still running when ctx ends sets nothing.
func TestRefreshServersCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, defaultTimers)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done, err := h.ep.RefreshServers(ctx, time.Hour, func(context.Context) ([]ICEServer, error) {
			time.Sleep(2 * time.Second)
			return []ICEServer{{URLs: []string{"turn:x"}}}, nil
		})
		<-done
		if !errors.Is(err, context.DeadlineExceeded) || h.ep.HasICEServers() {
			t.Fatalf("%v, servers %v", err, h.ep.HasICEServers())
		}
	})
}

// Dial tells offering the call's id before its offer goes out.
func TestDialOffering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDialHarness(t, defaultTimers)
		d.ep.newID = func() (CallID, error) { return 0x100, nil }
		var told []CallID
		c, err := d.ep.Dial(t.Context(), Peer{ACI: aliceACI}, false, func(id CallID) {
			if n := len(d.net.all()); n != 0 {
				t.Errorf("%d messages went out before", n)
			}
			told = append(told, id)
		})
		if err != nil || !slices.Equal(told, []CallID{0x100}) {
			t.Fatalf("%v, told %v", err, told)
		}
		c.Drop("done")
		<-c.Done()
	})
}
