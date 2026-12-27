package bridge

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// wantOwn checks what the call's own membership and LiveKit connection did so far.
func (c *crowd) wantOwn(t *testing.T, when string, want ...string) {
	t.Helper()
	synctest.Wait()
	if got := c.own.get(); !slices.Equal(got, want) {
		t.Fatalf("%s: our own %q, want %q", when, got, want)
	}
}

// noGhost makes c's joins for these people find no ghost.
func (c *crowd) noGhost(names ...string) {
	c.onJoin = func(_ context.Context, name string, _ int) error {
		if slices.Contains(names, name) {
			return ErrNoGhost
		}
		return nil
	}
}

// Our own tile hides once everyone has had theirs for tileSettle, not while one of them is
// still opening. Nothing but the membership goes: LiveKit is closed by the Hangup, which
// sends no second leave.
func TestOwnTileHides(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		gate := make(chan struct{})
		c.onJoin = func(_ context.Context, name string, _ int) error {
			if name == "B" {
				<-gate
			}
			return nil
		}
		c.wantOwn(t, "nobody is connected")
		c.enter(c.person("A"), c.person("B"))
		time.Sleep(time.Minute + time.Second/2)
		c.wantOwn(t, "B has no tile yet")
		close(gate)
		time.Sleep(tileSettle - time.Millisecond)
		c.want(t, "B", opened...)
		c.wantOwn(t, "B's tile is new")
		time.Sleep(time.Second)
		c.wantOwn(t, "everyone has a tile", "leave")
		if s := bot.Stats(); s.Hides != 1 {
			t.Errorf("stats %+v", s)
		}
		time.Sleep(time.Hour)
		bot.Hangup("over")
		c.wantOwn(t, "hung up while hidden", "leave", "close")
		if s := bot.Stats(); s.Hides != 0 {
			t.Errorf("stats after the hangup %+v", s)
		}
		if len(logs.lines("our own tile is hidden: everyone has a tile")) != 1 {
			t.Errorf("log:\n%s", logs)
		}
	})
}

// It comes back once someone in the call has been without a tile for tileLack, though the
// next try may give them one, hides again when they are gone, and comes back when nobody is
// left.
func TestOwnTileReturns(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		c.onJoin = func(_ context.Context, name string, _ int) error {
			if name == "B" {
				return errors.New("503")
			}
			return nil
		}
		a, b := c.person("A"), c.person("B")
		c.enter(a)
		time.Sleep(3 * time.Second)
		c.wantOwn(t, "everyone has a tile", "leave")
		c.enter(b)
		time.Sleep(tileLack - time.Millisecond)
		c.wantOwn(t, "B is new", "leave")
		time.Sleep(time.Second)
		c.wantOwn(t, "B has no tile", "leave", "join")
		if l := logs.lines("opening a person's tile failed: they are heard on the bot's track")[0]; l["own_tile_hidden"] != true {
			t.Errorf("B's line %v", l)
		}
		time.Sleep(time.Minute)
		c.leave(b)
		time.Sleep(tileGrace - time.Millisecond)
		c.wantOwn(t, "B may be back", "leave", "join")
		time.Sleep(time.Second)
		c.wantOwn(t, "B left", "leave", "join", "leave")
		c.leave(a)
		time.Sleep(tileGrace - time.Millisecond)
		c.wantOwn(t, "A may be back", "leave", "join", "leave")
		time.Sleep(time.Second)
		c.wantOwn(t, "nobody is left", "leave", "join", "leave", "join")
		time.Sleep(time.Hour)
		if s := bot.Stats(); s.Hides != 2 {
			t.Errorf("stats %+v", s)
		}
		bot.Hangup("over")
		c.wantOwn(t, "hung up", "leave", "join", "leave", "join", "leave", "close")
	})
}

// Someone without a ghost gets no tile, so it comes back for them as soon as that is known.
// It does not blink with them: a roster that flickers, before the answer or after it, brings
// it back once, and a short visit once, until they have been gone for tileGrace. A visit that
// is over before the answer does not.
func TestOwnTileNoGhost(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, _ *matrixCall, logs *logBuf) {
		const lookup = 300 * time.Millisecond
		c.onJoin = func(_ context.Context, name string, _ int) error {
			if name == "B" {
				time.Sleep(lookup)
				return ErrNoGhost
			}
			return nil
		}
		b := c.person("B")
		c.enter(c.person("A"))
		time.Sleep(3 * time.Second)
		want := []string{"leave"}
		c.wantOwn(t, "everyone has a tile", want...)

		c.enter(b)
		time.Sleep(lookup / 3)
		c.leave(b)
		time.Sleep(time.Minute)
		c.wantOwn(t, "B left before the answer", want...)

		c.enter(b)
		time.Sleep(lookup - time.Millisecond)
		c.wantOwn(t, "no answer yet", want...)
		time.Sleep(time.Millisecond)
		want = append(want, "join")
		c.wantOwn(t, "B has no ghost", want...)
		if l := logs.lines("the room has no ghost for this person: they are heard on the bot's track")[1]; l["own_tile_hidden"] != true {
			t.Errorf("B's line %v", l)
		}
		for i := range 50 {
			c.leave(b)
			time.Sleep(time.Duration(i) * tileGrace / 50)
			c.enter(b)
			time.Sleep(time.Duration(i%7) * time.Second / 2)
		}
		c.wantOwn(t, "a flickering roster", want...)

		c.leave(b)
		for range 5 {
			time.Sleep(tileGrace - time.Millisecond)
			c.wantOwn(t, "B may be back", want...)
			time.Sleep(time.Second)
			want = append(want, "leave")
			c.wantOwn(t, "B left", want...)
			time.Sleep(time.Minute)
			c.enter(b)
			time.Sleep(lookup - time.Millisecond)
			c.leave(b)
			time.Sleep(time.Second)
			c.wantOwn(t, "B was gone at the answer", want...)
			c.enter(b)
			want = append(want, "join")
			c.wantOwn(t, "B is back", want...)
			time.Sleep(time.Second / 2)
			c.leave(b)
		}
	})
}

// It stays hidden while people come and go: with a tile up within tileLack, without one for
// a shorter visit, missing from the roster for less than tileGrace, or with a tile that was
// lost and is back after the first retry.
func TestOwnTileSteadyHidden(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, _ *matrixCall, _ *logBuf) {
		c.onJoin = func(_ context.Context, name string, _ int) error {
			if name == "slow" {
				time.Sleep(4 * time.Second)
			}
			if name == "short" {
				return errors.New("503")
			}
			return nil
		}
		a, slow, short := c.person("A"), c.person("slow"), c.person("short")
		c.enter(a)
		time.Sleep(3 * time.Second)
		c.wantOwn(t, "everyone has a tile", "leave")
		for range 20 {
			c.enter(slow, short)
			time.Sleep(3 * time.Second)
			c.leave(short)
			time.Sleep(3 * time.Second)
			c.leave(slow)
			c.leave(a)
			time.Sleep(4 * time.Second)
			c.enter(a)
			c.call("A").die("livekit: gone")
			time.Sleep(3 * time.Minute)
		}
		if n := len(c.joined("slow")); n != 20 {
			t.Errorf("slow had %d tiles", n)
		}
		c.wantOwn(t, "after 20 rounds", "leave")
	})
}

// A tile that is still closing is nobody's: our own comes back when nobody is left also if
// the last one's hangs, and whoever returns meanwhile has the full tileLack.
func TestOwnTileDuringClose(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, _ *matrixCall, _ *logBuf) {
		gate := make(chan struct{})
		c.onHangup = func(string) { <-gate }
		a, b := c.person("A"), c.person("B")
		c.enter(a, b)
		time.Sleep(3 * time.Second)
		c.leave(a)
		time.Sleep(time.Minute)
		c.wantOwn(t, "A's tile hangs", "leave")
		c.enter(a)
		time.Sleep(tileLack - time.Millisecond)
		c.wantOwn(t, "A is back", "leave")
		time.Sleep(time.Second)
		c.wantOwn(t, "A has no tile", "leave", "join")
		close(gate)
		time.Sleep(3 * time.Second)
		c.wantOwn(t, "A has a tile", "leave", "join", "leave")

		gate = make(chan struct{})
		c.leave(a)
		c.leave(b)
		time.Sleep(tileGrace + time.Second)
		c.wantOwn(t, "nobody is left", "leave", "join", "leave", "join")
		close(gate)
	})
}

// It stays there while someone without a tile only flickers, or while others come and go.
func TestOwnTileSteadyShown(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, _ *matrixCall, _ *logBuf) {
		c.noGhost("B")
		b, d := c.person("B"), c.person("D")
		c.enter(c.person("A"), b)
		for range 20 {
			c.leave(b)
			c.enter(d)
			time.Sleep(4 * time.Second)
			c.enter(b)
			c.leave(d)
			time.Sleep(10 * time.Second)
		}
		c.wantOwn(t, "after 20 rounds")
	})
}

// gatedMembership is a fakeMembership whose Leave runs leave too.
type gatedMembership struct {
	fakeMembership
	leave func(context.Context) error
}

func (m gatedMembership) Leave(ctx context.Context) error {
	return errors.Join(m.fakeMembership.Leave(ctx), m.leave(ctx))
}

// A Hangup during the hiding waits for it, since that is the leave it would send.
func TestOwnTileHangupDuringHide(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		gate := make(chan struct{})
		bot.own.mem = gatedMembership{fakeMembership{c.own}, func(ctx context.Context) error {
			select {
			case <-gate:
			case <-ctx.Done():
				c.own.add("cut short")
			}
			return nil
		}}
		c.enter(c.person("A"))
		time.Sleep(3 * time.Second)
		returned := make(chan struct{})
		go func() { bot.Hangup("over"); close(returned) }()
		time.Sleep(3 * time.Second)
		bot.Stats() // does not wait for the request
		c.wantOwn(t, "the leave has no answer", "leave")
		close(gate)
		<-returned
		c.wantOwn(t, "hung up", "leave", "close")
	})
}

// A Hangup during the return cuts it short at once; a join that succeeded all the same is
// left.
func TestOwnTileHangupDuringShow(t *testing.T) {
	for _, lands := range []bool{false, true} {
		crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
			bot.own.join = func(ctx context.Context) (membership, error) {
				c.own.add("join")
				<-ctx.Done()
				if lands {
					return fakeMembership{c.own}, nil
				}
				return nil, ctx.Err()
			}
			a := c.person("A")
			c.enter(a)
			time.Sleep(3 * time.Second)
			c.leave(a)
			time.Sleep(tileGrace + 2*time.Second)
			c.wantOwn(t, "nobody is left", "leave", "join")
			start := time.Now()
			bot.Hangup("over")
			want := []string{"leave", "join", "leave", "close"}
			if !lands {
				want = slices.Delete(want, 2, 3)
			}
			c.wantOwn(t, "hung up", want...)
			if d := time.Since(start); d != 0 || strings.Contains(logs.String(), `"level":"warn"`) {
				t.Errorf("the hangup took %v; log:\n%s", d, logs)
			}
		})
	}
}

// A failed return is tried again after ownRetry each time, each try bounded by showTimeout,
// while it is still needed; a failed hiding hides all the same, since the delayed leave will do
// it. Neither error shows a number in the log.
func TestOwnTileErrors(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		var at []time.Time
		bot.own.mem = gatedMembership{fakeMembership{c.own}, func(context.Context) error { return errors.New("Put " + leaveURL) }}
		bot.own.join = func(ctx context.Context) (membership, error) {
			at = append(at, time.Now())
			switch len(at) {
			case 1:
				return nil, errors.New("Put " + leaveURL)
			case 2:
				<-ctx.Done()
				return nil, ctx.Err()
			}
			c.own.add("join")
			return fakeMembership{c.own}, nil
		}
		c.noGhost("B")
		c.enter(c.person("A"))
		time.Sleep(3 * time.Second)
		c.enter(c.person("B"))
		time.Sleep(time.Minute)
		c.wantOwn(t, "after the third try", "leave", "join")
		if got := waits(at); !slices.Equal(got, []time.Duration{ownRetry, showTimeout + ownRetry}) {
			t.Errorf("waited %v", got)
		}
		if n := len(logs.lines("bringing our own tile back failed: whoever has none is not heard")); n != 2 {
			t.Errorf("%d failures logged", n)
		}
		if logs.line("hiding our own tile failed; the delayed leave removes it within delayed_leave_s") == nil ||
			strings.Contains(logs.String(), "4917300000001") {
			t.Errorf("log:\n%s", logs)
		}
	})
}

// However long the homeserver was away, our own tile is back at most ownRetry after it, and a
// failure for someone who has left since does not hold it up for the next one for longer.
func TestOwnTileAfterOutage(t *testing.T) {
	const tick = time.Second // the loop's
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		var down atomic.Bool
		join := bot.own.join
		bot.own.join = func(ctx context.Context) (membership, error) {
			if down.Load() {
				return nil, errors.New("connection refused")
			}
			return join(ctx)
		}
		c.noGhost("B", "D")
		b, d := c.person("B"), c.person("D")
		c.enter(c.person("A"))
		time.Sleep(3 * time.Second)
		down.Store(true)
		c.enter(b)
		time.Sleep(10*time.Minute + 20*time.Second)
		c.wantOwn(t, "the homeserver is down", "leave")
		down.Store(false)
		time.Sleep(tileLack + tick) // no longer than it takes to find that someone lacks one
		c.wantOwn(t, "the homeserver is back", "leave", "join")
		c.leave(b)
		time.Sleep(tileGrace + tick)
		c.wantOwn(t, "B left", "leave", "join", "leave")

		down.Store(true)
		c.enter(b)
		time.Sleep(10*time.Minute + tileLack + tick)
		c.leave(b)
		time.Sleep(tileGrace)
		down.Store(false)
		c.enter(d)
		time.Sleep(tileLack + tick) // not ownRetry, which could grow
		c.wantOwn(t, "D has no tile", "leave", "join", "leave", "join")
	})
}

// countedMembership counts how many are in the call, and its own leaves.
type countedMembership struct {
	fakeMembership
	c *counted
}

type counted struct {
	mu              sync.Mutex
	in, joins, left int
}

func (c *counted) join(context.Context) (membership, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.in++
	c.joins++
	return countedMembership{fakeMembership{&order{}}, c}, nil
}

func (m countedMembership) Leave(context.Context) error {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	m.c.in--
	m.c.left++
	return nil
}

func (m countedMembership) Take() rtc.MembershipStats { return rtc.MembershipStats{} }

// Hiding, coming back, the state machine's reads and the end at the same time (for -race):
// there is one membership at most, and each is left exactly once.
func TestOwnTileRace(t *testing.T) {
	for range 200 {
		c := &counted{}
		mem, _ := c.join(t.Context())
		o := newOwnTile(mem, zerolog.Nop())
		o.join = c.join
		var hides int
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 20 { // as the loop: one after the other
				o.hide()
				if err := o.show(); err != nil {
					t.Error(err)
				}
				c.mu.Lock()
				if c.in > 1 {
					t.Errorf("%d memberships", c.in)
				}
				c.mu.Unlock()
			}
		})
		wg.Go(func() {
			for range 20 {
				_, n := o.take()
				hides += n
				o.current().EventID()
			}
		})
		if mem := o.end(); mem != nil {
			_ = mem.Leave(t.Context())
		}
		c.mu.Lock()
		ended := c.joins
		c.mu.Unlock()
		wg.Wait()
		if _, n := o.take(); c.in != 0 || c.left != c.joins || c.joins != ended || hides+n > c.left {
			t.Fatalf("in the call %d, joined %d (%d at the end), left %d, hid %d", c.in, c.joins, ended, c.left, hides+n)
		}
	}
}

// The counters of a membership that left are not lost with it.
func TestOwnTileStats(t *testing.T) {
	bot, _, _ := newTestCall(t, nil, nil)
	defer bot.Hangup("over")
	bot.own.hide()
	if err := bot.own.show(); err != nil {
		t.Fatal(err)
	}
	if s := bot.Stats(); s.Membership.Restarts != 4 || s.Hides != 1 { // each fakeMembership has 2
		t.Errorf("stats %+v", s)
	}
	if s := bot.Stats(); s.Membership.Restarts != 2 || s.Hides != 0 {
		t.Errorf("the next stats %+v", s)
	}
}
