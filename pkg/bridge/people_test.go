package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// crowd is a People and the room that joins as them. It records "NAME join", "connect",
// "take", "play", "play nil", "return", "hangup REASON" and "unmark" in order, and stands
// for each step's outcome.
type crowd struct {
	order
	own     *order // the call's own: "leave" when its tile hides, "join" when it is back
	changed chan struct{}

	mu       sync.Mutex
	in       []Person
	people   int                                                 // made by person
	asked    int                                                 // Connected calls
	joins    map[string][]time.Time                              // each join's time
	calls    map[string]*crowdCall                               // the last join's
	joining  int                                                 // joins running now
	most     int                                                 // of joining
	onJoin   func(ctx context.Context, name string, n int) error // the nth join (from 1), if set
	onMedia  func(ctx context.Context, name string) error        // ConnectMedia, if set
	onHangup func(name string)                                   // inside Hangup, if set
	unbound  bool                                                // the test closes each call's bound; else it is from the join on
	unheard  bool                                                // the same for heard
}

type crowdPerson struct {
	c     *crowd
	name  string
	n     int
	voice *media.Mixer
	cam   media.VideoSwitch // where SendVideoTo's frames go
	asked atomic.Int32      // RequestKeyframe calls
}

func (p *crowdPerson) SendVideoTo(sink media.VideoSink) { p.cam.Set(sink) }
func (p *crowdPerson) RequestKeyframe()                 { p.asked.Add(1) }
func (p *crowdPerson) ID() string                       { return p.name }
func (p *crowdPerson) Number() int                      { return p.n }
func (p *crowdPerson) Take() media.Source               { p.c.add(p.name + " take"); return p.voice }
func (p *crowdPerson) Return()                          { p.c.add(p.name + " return") }

// crowdCall is a tile's MatrixCall.
type crowdCall struct {
	*fakeCall
	c     *crowd
	name  string
	video VideoMode // PersonJoin's
	cam   tileCam
	ask   func() // VideoIn's
}

func (l *crowdCall) VideoIn(requestKeyframe func()) media.VideoSink {
	l.ask = requestKeyframe
	return &l.cam
}

// ghostOf is the user name's tile joins as.
func ghostOf(name string) id.UserID { return id.UserID("@" + name + ":hs") }

func (l *crowdCall) Self() id.UserID { return ghostOf(l.name) }

func (l *crowdCall) ConnectMedia(ctx context.Context, codec media.VideoCodec) error {
	l.c.add(l.name + " connect")
	l.codec = codec
	if l.c.onMedia != nil {
		return l.c.onMedia(ctx, l.name)
	}
	return nil
}

func (l *crowdCall) Play(src media.Source) {
	l.fakeCall.Play(src)
	if src == nil {
		l.c.add(l.name + " play nil")
	} else {
		l.c.add(l.name + " play")
	}
}

func (l *crowdCall) Hangup(reason string) {
	l.c.add(l.name + " hangup " + reason)
	if l.c.onHangup != nil {
		l.c.onHangup(l.name)
	}
	l.fakeCall.Hangup(reason)
}

func newCrowd() *crowd {
	return &crowd{changed: make(chan struct{}, 1), joins: map[string][]time.Time{}, calls: map[string]*crowdCall{}}
}

func (c *crowd) Connected() []Person {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked++
	return slices.Clone(c.in)
}

func (c *crowd) Changed() <-chan struct{} { return c.changed }

func (c *crowd) wake() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

func (c *crowd) person(name string) *crowdPerson {
	c.people++
	return &crowdPerson{c: c, name: name, n: c.people, voice: media.NewMixer()}
}

// enter and leave change who is connected and let the loop run.
func (c *crowd) enter(who ...*crowdPerson) {
	c.mu.Lock()
	for _, p := range who {
		c.in = append(c.in, p)
	}
	c.mu.Unlock()
	c.wake()
	synctest.Wait()
}

func (c *crowd) leave(who *crowdPerson) {
	c.mu.Lock()
	c.in = slices.DeleteFunc(c.in, func(p Person) bool { return p == Person(who) })
	c.mu.Unlock()
	c.wake()
	synctest.Wait()
}

func (c *crowd) join(ctx context.Context, name string, video VideoMode) (MatrixCall, func(), error) {
	c.add(name + " join")
	c.mu.Lock()
	c.joins[name] = append(c.joins[name], time.Now())
	n := len(c.joins[name])
	c.joining++
	c.most = max(c.most, c.joining)
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.joining--; c.mu.Unlock() }()
	if c.onJoin != nil {
		if err := c.onJoin(ctx, name, n); err != nil {
			return nil, nil, err
		}
	}
	call := &crowdCall{fakeCall: newFakeCall(), c: c, name: name, video: video}
	if !c.unbound {
		close(call.bound)
	}
	if !c.unheard {
		close(call.heard)
	}
	c.mu.Lock()
	c.calls[name] = call
	c.mu.Unlock()
	return call, func() { c.add(name + " unmark") }, nil
}

func (c *crowd) call(name string) *crowdCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[name]
}

func (c *crowd) joined(name string) []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.joins[name])
}

// steps are name's.
func (c *crowd) steps(name string) []string {
	var out []string
	for _, s := range c.get() {
		if n, step, _ := strings.Cut(s, " "); n == name {
			out = append(out, step)
		}
	}
	return out
}

func (c *crowd) want(t *testing.T, name string, want ...string) {
	t.Helper()
	synctest.Wait()
	if got := c.steps(name); !slices.Equal(got, want) {
		t.Fatalf("%s: %q, want %q", name, got, want)
	}
}

var (
	opened = []string{"join", "connect", "take", "play"}
	left5  = []string{"play nil", "return", "hangup left the call", "unmark"}
)

func steps(s ...[]string) []string { return slices.Concat(s...) }

// crowdTest runs f in virtual time with a call that shows c, hung up at the end if f did
// not.
func crowdTest(t *testing.T, f func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		c, logs := newCrowd(), &logBuf{}
		bot, _, own := newTestCall(t, nil, nil)
		c.own, bot.log, bot.own.log = own, zerolog.New(logs), zerolog.New(logs)
		bot.person, bot.codec = c.join, media.VP8
		bot.ShowPeople(c)
		f(t, c, bot, logs)
		bot.Hangup("test over")
	})
}

// A connected person's voice moves to their tile once its media is up. When they leave,
// the tile stays 5 s, then gives the voice back before it hangs up.
func TestTileComesAndGoes(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		a, b := c.person("A"), c.person("B")
		c.enter(a)
		c.want(t, "A", opened...)
		if l := c.call("A"); l.playing != media.Source(a.voice) || l.codec != media.VP8 {
			t.Errorf("A's tile plays %v with codec %v", l.playing, l.codec)
		}
		c.enter(b)
		c.want(t, "B", opened...)
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 2, Most: 2}) {
			t.Errorf("stats %+v", s)
		}

		time.Sleep(300 * time.Millisecond) // between two of the loop's ticks
		c.leave(a)
		time.Sleep(tileGrace - time.Millisecond)
		c.want(t, "A", opened...)
		time.Sleep(time.Millisecond) // and no later
		c.want(t, "A", steps(opened, left5)...)
		c.want(t, "B", opened...)
		if s := bot.Stats().Tiles; s != (TileStats{Most: 2}) {
			t.Errorf("stats after A left %+v", s)
		}
		if s := bot.Stats().Tiles; s != (TileStats{Most: 1}) {
			t.Errorf("stats with B alone %+v", s)
		}
		c.enter(a)
		c.want(t, "A", steps(opened, left5, opened)...)
	})
}

// Someone missing for less than 5 s keeps the tile, each time anew: upstream saw rosters
// that left people out for a moment.
func TestTileGrace(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, _ *matrixCall, _ *logBuf) {
		a := c.person("A")
		c.enter(a)
		for range 5 {
			c.leave(a)
			time.Sleep(tileGrace - 500*time.Millisecond)
			c.enter(a)
			time.Sleep(time.Second)
		}
		c.want(t, "A", opened...)
	})
}

// waits are the times between the joins.
func waits(at []time.Time) []time.Duration {
	var out []time.Duration
	for i := 1; i < len(at); i++ {
		out = append(out, at[i].Sub(at[i-1]))
	}
	return out
}

// A failed open is tried again after 2, 5, 15, 30, then every 60 s, and the person stays
// on the bot's track. A failed join leaves nothing to undo; after a failed ConnectMedia
// the membership is hung up. The error, which may name a ghost, is masked in the log.
func TestTileRetry(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		media := errors.New("no token")
		c.onJoin = func(_ context.Context, _ string, n int) error {
			if n <= 5 {
				return errors.New("PUT state/@whatsapp_4917312345678:hs: 500")
			}
			return nil
		}
		c.onMedia = func(context.Context, string) error {
			if len(c.joined("A")) == 6 {
				return media
			}
			return nil
		}
		c.enter(c.person("A"))
		time.Sleep(5 * time.Minute)
		s := time.Second
		if got := waits(c.joined("A")); !slices.Equal(got, []time.Duration{2 * s, 5 * s, 15 * s, 30 * s, 60 * s, 60 * s}) {
			t.Errorf("waited %v", got)
		}
		join := []string{"join"}
		c.want(t, "A", steps(join, join, join, join, join,
			[]string{"join", "connect", "hangup joining the media failed", "unmark"}, opened)...)
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 1, Most: 1, Failed: 6}) {
			t.Errorf("stats %+v", s)
		}
		lines := logs.lines("opening a person's tile failed: they are heard on the bot's track")
		if len(lines) != 6 || lines[1]["retry_s"] != 5.0 || lines[1]["person"] != 1.0 || lines[5]["error"] != "no token" {
			t.Errorf("lines %v", lines)
		}
		if strings.Contains(logs.String(), "4917312345678") {
			t.Errorf("a number in the log:\n%s", logs)
		}
	})
}

// The voice stays on the bot's track until the tile's own is bound: ConnectMedia returns
// before that. One not bound within 10 s, or whose LiveKit connection ends meanwhile, is a
// failed open; whoever leaves meanwhile, or the bot's Hangup, ends the wait at once.
func TestTileBound(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		c.unbound = true
		waiting := []string{"join", "connect"}
		given := steps(waiting, []string{"hangup given up while joining", "unmark"})
		undone := steps(waiting, []string{"hangup joining the media failed", "unmark"})
		a, b := c.person("A"), c.person("B")
		c.enter(a)
		time.Sleep(tileBound - time.Millisecond)
		c.want(t, "A", waiting...)
		close(c.call("A").bound)
		c.want(t, "A", opened...)
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 1, Most: 1}) {
			t.Errorf("bound late: stats %+v", s)
		}

		c.enter(b)
		time.Sleep(tileBound)
		c.want(t, "B", undone...)
		time.Sleep(3 * time.Second)
		c.want(t, "B", steps(undone, waiting)...)
		c.call("B").die("livekit: gone")
		c.want(t, "B", steps(undone, undone)...)
		if s := bot.Stats().Tiles; s != (TileStats{Most: 1, Failed: 2}) {
			t.Errorf("not bound: stats %+v", s)
		}
		lines := logs.lines("opening a person's tile failed: they are heard on the bot's track")
		if len(lines) != 2 || lines[0]["error"] != "the published track was not bound in time" ||
			lines[1]["error"] != "livekit: gone" {
			t.Errorf("lines %v", lines)
		}
		time.Sleep(6 * time.Second)
		close(c.call("B").bound)
		c.want(t, "B", steps(undone, undone, opened)...)
		bot.Stats()

		d := c.person("D")
		c.enter(d)
		c.leave(d)
		time.Sleep(tileGrace + time.Second)
		c.want(t, "D", given...)
		c.enter(c.person("E"))
		c.want(t, "E", waiting...)
		start := time.Now()
		bot.Hangup("over")
		c.want(t, "E", given...)
		if took := time.Since(start); took != 0 {
			t.Errorf("Hangup waited %v for a tile that was not bound", took)
		}
		if s := bot.Stats().Tiles; s != (TileStats{Most: 2}) {
			t.Errorf("given up: stats %+v", s)
		}
	})
}

// A bound track is heard only once the SFU sends it on, about 1 s later: until then the voice
// stays on the bot's track. If nobody listens it moves after 3 s all the same.
func TestTileHeard(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		c.unheard = true
		c.onMedia = func(context.Context, string) error { time.Sleep(200 * time.Millisecond); return nil }
		waiting := []string{"join", "connect"}
		c.enter(c.person("A"))
		time.Sleep(200*time.Millisecond + tileHeard - time.Millisecond)
		c.want(t, "A", waiting...)
		close(c.call("A").heard)
		c.want(t, "A", opened...)
		took := map[string]any{"membership_ms": 0.0, "media_ms": 200.0, "heard_ms": 2999.0}
		if lines := logs.lines("a person has their own tile"); len(lines) != 1 || !reflect.DeepEqual(lines[0]["took"], took) {
			t.Errorf("lines %v, want one that took %v", lines, took)
		}
		c.onMedia = nil

		c.enter(c.person("B"))
		time.Sleep(tileHeard - time.Millisecond)
		c.want(t, "B", waiting...)
		time.Sleep(time.Millisecond)
		c.want(t, "B", opened...)

		c.enter(c.person("C"))
		c.call("C").die("livekit: gone")
		c.want(t, "C", steps(waiting, []string{"hangup joining the media failed", "unmark"})...)
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 2, Most: 2, Failed: 1}) {
			t.Errorf("stats %+v", s)
		}

		c.enter(c.person("D"))
		start := time.Now()
		bot.Hangup("over")
		c.want(t, "D", steps(waiting, []string{"hangup given up while joining", "unmark"})...)
		if took := time.Since(start); took != 0 {
			t.Errorf("Hangup waited %v for a tile that was not heard", took)
		}
	})
}

// A person without a ghost in the room is no failure: one line, no retry, on the bot's
// track until they leave, which a flickering roster is not. Coming back, they are looked
// up again.
func TestTileNoGhost(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		c.onJoin = func(_ context.Context, _ string, n int) error {
			if n == 1 {
				return fmt.Errorf("looking up the ghost: %w", ErrNoGhost)
			}
			return nil
		}
		a := c.person("A")
		c.enter(a)
		time.Sleep(time.Hour)
		c.leave(a)
		time.Sleep(3 * time.Second)
		c.enter(a)
		time.Sleep(time.Minute)
		c.want(t, "A", "join")
		if s := bot.Stats().Tiles; s != (TileStats{NoGhost: 1}) {
			t.Errorf("stats %+v", s)
		}
		if strings.Contains(logs.String(), `"level":"warn"`) ||
			len(logs.lines("the room has no ghost for this person: they are heard on the bot's track")) != 1 {
			t.Errorf("log:\n%s", logs)
		}
		c.leave(a)
		time.Sleep(tileGrace + time.Second)
		c.enter(a)
		c.want(t, "A", steps([]string{"join"}, opened)...)
	})
}

// A tile whose LiveKit connection ends by itself gives the voice back at once and is
// opened again with the same waits; one that held for over a minute starts over.
func TestTileLost(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		c.enter(c.person("A"))
		lost := []string{"play nil", "return", "hangup the tile was lost", "unmark"}
		die := func() { c.call("A").die("livekit: gone"); synctest.Wait() }
		die()
		c.want(t, "A", steps(opened, lost)...)
		time.Sleep(2 * time.Second)
		c.want(t, "A", steps(opened, lost, opened)...)
		die()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		time.Sleep(2 * time.Minute)
		die()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		s := time.Second
		if got := waits(c.joined("A")); !slices.Equal(got, []time.Duration{2 * s, 5 * s, 122 * s}) {
			t.Errorf("waited %v", got)
		}
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 4, Most: 1, Lost: 3}) {
			t.Errorf("stats %+v", s)
		}
		if l := logs.line("a person's tile was lost: they are heard on the bot's track"); l["reason"] != "livekit: gone" {
			t.Errorf("line %v", l)
		}
	})
}

// Nobody plays a ghost that left the room, though LiveKit keeps it: the voice goes back to
// the bot's track at once, the next open finds no ghost, and so our own tile comes back. A
// ghost that is back by then has a new tile. Others who come and go change nothing.
func TestTileGhostLeavesRoom(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		gone := false
		c.onJoin = func(_ context.Context, name string, _ int) error {
			if name == "A" && gone {
				return ErrNoGhost
			}
			return nil
		}
		lost := []string{"play nil", "return", "hangup the tile was lost", "unmark"}
		c.enter(c.person("A"), c.person("B"))
		time.Sleep(3 * time.Second)
		bot.RoomMember(ghostOf("A"), true) // a new name
		bot.RoomMember("@bob:hs", false)
		time.Sleep(time.Minute)
		c.want(t, "A", opened...)
		c.wantOwn(t, "everyone has a tile", "leave")

		bot.RoomMember(ghostOf("A"), false)
		c.want(t, "A", steps(opened, lost)...)
		bot.RoomMember(ghostOf("A"), true)
		time.Sleep(3 * time.Second)
		c.want(t, "A", steps(opened, lost, opened)...)

		gone = true
		bot.RoomMember(ghostOf("A"), false)
		time.Sleep(5 * time.Second) // the second retry
		c.want(t, "A", steps(opened, lost, opened, lost, []string{"join"})...)
		c.want(t, "B", opened...)
		c.wantOwn(t, "A has no tile", "leave", "join")
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 3, Most: 2, Lost: 2, NoGhost: 1}) {
			t.Errorf("stats %+v", s)
		}
		if l := logs.line("a person's tile was lost: they are heard on the bot's track"); l["reason"] != "their ghost left the room" {
			t.Errorf("line %v", l)
		}
	})
}

// The same for a ghost that leaves the room while its tile opens: the open may succeed.
func TestTileGhostLeavesRoomDuringOpen(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		c.unheard = true
		c.onJoin = func(_ context.Context, _ string, n int) error {
			if n > 1 {
				return ErrNoGhost
			}
			return nil
		}
		c.enter(c.person("A"))
		bot.RoomMember(ghostOf("A"), false)
		time.Sleep(time.Minute)
		if got := c.steps("A"); !slices.Contains(got, "return") || got[len(got)-1] != "join" {
			t.Errorf("A: %q, want the voice back on the bot's track and no tile", got)
		}
		c.wantOwn(t, "A has no tile")
	})
}

// Whoever returns while their tile is still leaving gets a new one only once it has left:
// both have the same state key.
func TestTileReturnDuringClose(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, _ *matrixCall, _ *logBuf) {
		gate := make(chan struct{})
		c.onHangup = func(string) { <-gate }
		a := c.person("A")
		c.enter(a)
		c.leave(a)
		time.Sleep(tileGrace + time.Second)
		closing := steps(opened, left5[:3])
		c.want(t, "A", closing...)
		c.enter(a)
		time.Sleep(20 * time.Second)
		c.want(t, "A", closing...)
		close(gate)
		c.want(t, "A", steps(opened, left5, opened)...)
	})
}

// Whoever leaves while their tile opens has the open cancelled after 5 s; if it succeeds
// all the same, the tile goes without ever having the voice. That is no failure, so a
// return opens at once.
func TestTileLeaveDuringOpen(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		gate := make(chan struct{})
		c.onJoin = func(ctx context.Context, name string, n int) error {
			if n > 1 {
				return nil
			}
			<-ctx.Done()
			if name == "B" {
				<-gate
				return nil
			}
			return ctx.Err()
		}
		a, b := c.person("A"), c.person("B")
		c.enter(a, b)
		c.leave(a)
		c.leave(b)
		time.Sleep(tileGrace + time.Second)
		c.enter(a, b)
		c.want(t, "A", steps([]string{"join"}, opened)...)
		c.want(t, "B", "join")
		close(gate)
		c.want(t, "B", steps([]string{"join", "connect", "hangup given up while joining", "unmark"}, opened)...)
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 2, Most: 2}) {
			t.Errorf("stats %+v", s)
		}
	})
}

// At most 4 tiles open at the same time; the others follow in the order of Connected.
func TestTileBurst(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		c.onJoin = func(context.Context, string, int) error { time.Sleep(300 * time.Millisecond); return nil }
		var who []*crowdPerson
		for i := range 31 {
			who = append(who, c.person(fmt.Sprintf("P%02d", i)))
		}
		c.enter(who...)
		if len(c.get()) != 4 || len(c.joined("P03")) != 1 {
			t.Errorf("first joins %q", c.get())
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if s := bot.Stats().Tiles; s != (TileStats{Opened: 31, Most: 31}) || c.most != maxOpening {
			t.Errorf("stats %+v, %d joins at once", s, c.most)
		}
	})
}

// The bot's Hangup during an open cancels it and waits for it: the next call has the same
// state keys. A join that succeeds after all is hung up, and nobody opens any more.
func TestTileHangupDuringOpen(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		gate := make(chan struct{})
		c.onJoin = func(ctx context.Context, name string, _ int) error {
			<-ctx.Done()
			if name == "B" {
				<-gate
				return nil
			}
			return ctx.Err()
		}
		c.enter(c.person("A"), c.person("B"))
		returned := make(chan struct{})
		go func() { bot.Hangup("over"); close(returned) }()
		time.Sleep(20 * time.Second)
		select {
		case <-returned:
			t.Fatal("Hangup returned during a join")
		default:
		}
		close(gate)
		<-returned
		c.want(t, "A", "join")
		c.want(t, "B", "join", "connect", "hangup given up while joining", "unmark")
		if s := bot.Stats().Tiles; s != (TileStats{}) {
			t.Errorf("stats %+v", s)
		}
	})
}

// At the end of the call the tiles and the bot leave at the same time: one stuck tile
// keeps neither the others nor the bot in the call, only Hangup waits for it.
func TestTileHangupStuck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, gate := newCrowd(), make(chan struct{})
		c.onHangup = func(name string) {
			if name == "B" {
				<-gate
			}
		}
		bot, _, left := newTestCall(t, nil, nil)
		bot.person = c.join
		bot.ShowPeople(c)
		c.enter(c.person("A"), c.person("B"), c.person("C"))
		returned := make(chan struct{})
		go func() { bot.Hangup("over"); close(returned) }()
		gone := steps(opened, []string{"play nil", "return", "hangup over", "unmark"})
		c.want(t, "A", gone...)
		c.want(t, "B", gone[:7]...)
		c.want(t, "C", gone...)
		if got := left.get(); !slices.Equal(got, []string{"leave", "close"}) {
			t.Errorf("the bot: %q", got)
		}
		select {
		case <-returned:
			t.Fatal("Hangup returned before the stuck tile")
		default:
		}
		close(gate)
		<-returned
		c.want(t, "B", gone...)
	})
}

// crowdWA is a fakeWA that is a PeopleSource, crowdTarget a fakeCall that is a
// PeopleTarget.
type crowdWA struct {
	*fakeWA
	people People
}

func (w crowdWA) People() People { return w.people }

type crowdTarget struct {
	*fakeCall
	shown   []People
	members []string // RoomMember's, before the call's end
}

func (c *crowdTarget) RoomMember(user id.UserID, joined bool) {
	c.members = append(c.members, fmt.Sprint(user, " ", joined))
}

func (c *crowdTarget) ShowPeople(p People) { c.shown = append(c.shown, p) }

// connectPeople shows a leg's people on a PeopleTarget, and nothing for a leg without any (a
// DM portal's call) or that is no PeopleSource (Signal). A room that cannot join as people
// never asks who they are.
func TestConnectPeople(t *testing.T) {
	c := newCrowd()
	for _, tc := range []struct {
		name string
		leg  Leg
		want []People
	}{
		{"people", crowdWA{newFakeWA(), c}, []People{c}},
		{"none", crowdWA{newFakeWA(), nil}, nil},
		{"no source", newFakeWA(), nil},
	} {
		target := &crowdTarget{fakeCall: newFakeCall()}
		connectPeople(tc.leg, target)
		if !slices.Equal(target.shown, tc.want) {
			t.Errorf("%s: shown %v", tc.name, target.shown)
		}
	}
	connectPeople(crowdWA{newFakeWA(), c}, newFakeCall()) // no target
	bot, _, _ := newTestCall(t, nil, nil)
	connectPeople(crowdWA{newFakeWA(), c}, bot)
	bot.Hangup("over")
	if bot.tiles != nil || c.asked != 0 {
		t.Error("a room without WithPeople shows people")
	}
}

// The far side's people are shown at the answer, once, in both directions (D76): a group
// call that rings here has people in it already, and one we placed has a leg before anyone
// accepts.
func TestPeopleShownAtTheAnswer(t *testing.T) {
	for _, inbound := range []bool{true, false} {
		t.Run(fmt.Sprintf("inbound=%v", inbound), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				leg, target := crowdWA{newFakeWA(), newCrowd()}, &crowdTarget{fakeCall: newFakeCall()}
				room := &fakeRoom{as: target}
				events, out := make(chan *event.Event, 8), make(chan Outcome, 1)
				if inbound {
					go func() { out <- RunInbound(t.Context(), leg, room, events, options()) }()
				} else {
					dial := func(context.Context, bool) (OutboundLeg, error) { return leg, nil }
					go func() { out <- RunOutbound(t.Context(), dial, room, events, options()) }()
					events <- joined(alice, key1)
				}
				synctest.Wait()
				if len(target.shown) != 0 {
					t.Error("people shown while it rings")
				}
				if inbound {
					events <- joined(alice, key1)
				} else {
					close(leg.accepted)
				}
				synctest.Wait()
				if len(target.shown) != 1 {
					t.Errorf("people shown %d times at the answer", len(target.shown))
				}
				leg.end("over")
				if o := <-out; o.Result != Answered || len(target.shown) != 1 {
					t.Errorf("%s, people shown %d times", o.Result, len(target.shown))
				}
			})
		})
	}
}

// A PeopleTarget hears who joins and leaves the room, also those the call is not for: a
// group call's ghosts.
func TestRoomMembersToPeopleTarget(t *testing.T) {
	r := newRun()
	r.call.callers = func(u id.UserID) bool { return u == alice }
	target := &crowdTarget{fakeCall: r.call}
	r.room.as = target
	r.dialOut(options(), nil, nil)
	r.rang(t)
	r.events <- leftRoom(ghostOf("A"), ghostOf("A"), 1)
	r.events <- roomMember(ghostOf("A"), ghostOf("A"), 2, event.MembershipJoin)
	r.events <- leftRoom("@bot:hs", ghostOf("B"), 3)
	r.events <- decline(alice, notif)
	r.wait(t)
	if want := []string{"@A:hs false", "@A:hs true", "@B:hs false"}; !slices.Equal(target.members, want) {
		t.Errorf("heard of %q, want %q", target.members, want)
	}
}

// JoinCall hands WithCallers' and WithPeople's functions to the call it joins, and its own
// tile what it needs to leave and join again: the same content on the same state key, and
// WithStart's start.
func TestWithPeople(t *testing.T) {
	var mu sync.Mutex
	var sent []any   // the call.member requests: the joins with their path and content, and "leave"
	var starts []any // the joins' created_ts
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/org.matrix.msc3401.call.member/") {
			join := map[string]any{}
			if err := json.Unmarshal(body, &join); err != nil {
				t.Error(err)
			}
			starts = append(starts, join["created_ts"]) // to this server the membership is always there: a renewal
			delete(join, "created_ts")
			delete(join, "expires") // counts from created_ts
			sent = append(sent, []any{r.URL.Path, join})
		} else if strings.HasSuffix(r.URL.Path, "/delayed_events/d1/send") {
			sent = append(sent, "leave")
		}
		mu.Unlock()
		switch {
		case r.URL.Path == "/_matrix/client/versions":
			io.WriteString(w, `{"versions":["v1.11"],"unstable_features":{"org.matrix.msc4140":true,"org.matrix.msc4143":true}}`)
		case strings.HasSuffix(r.URL.Path, "/rtc/transports"):
			io.WriteString(w, `{"rtc_transports":[{"type":"livekit","livekit_service_url":"https://lk.hs"}]}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/!room:hs/state"):
			state := func(typ, key string, content map[string]any) map[string]any {
				return map[string]any{"type": typ, "state_key": key, "sender": self, "event_id": "$" + typ + key,
					"origin_server_ts": 1, "room_id": "!room:hs", "content": content}
			}
			json.NewEncoder(w).Encode([]any{
				state("m.room.create", "", map[string]any{"room_version": "10"}),
				state("m.room.power_levels", "", map[string]any{"users": map[string]any{string(self): 100}}),
				state("m.room.member", string(self), map[string]any{"membership": "join"})})
		default: // the membership's requests: whatever they ask, it is there
			io.WriteString(w, `{"event_id":"$member","delay_id":"d1","application":"m.call"}`)
		}
	}))
	defer srv.Close()
	cli, err := mautrix.NewClient(srv.URL, self, "token")
	if err != nil {
		t.Fatal(err)
	}
	cli.DeviceID, cli.Log = "BOT", zerolog.Nop()
	m := OpenMatrix(cli, "!room:hs", &http.Client{}, zerolog.Nop())
	with := m.WithCallers(func(u id.UserID) bool { return u == alice }).WithPeople(newCrowd().join, VideoCall).WithStart(time.UnixMilli(1234))
	if m.person != nil || !m.since.IsZero() || with.callers == nil {
		t.Error("WithPeople or WithStart changed its receiver or lost the callers")
	}
	for _, tc := range []struct {
		m    *Matrix
		want bool
	}{{m, false}, {with, true}} {
		call, err := tc.m.JoinCall(context.Background(), VideoNone)
		if err != nil {
			t.Fatal(err)
		}
		if c := call.(*matrixCall); (c.person != nil) != tc.want || (c.callers != nil) != tc.want ||
			(c.personVideo == VideoCall) != tc.want {
			t.Errorf("want %v: person %v with %v, callers %v", tc.want, c.person != nil, c.personVideo, c.callers != nil)
		}
		own := call.(*matrixCall).own
		own.hide()
		if err := own.show(); err != nil {
			t.Error(err)
		}
		own.hide()
		call.Hangup("over")
		mu.Lock()
		content := jsonObject(t, rtc.MemberContent(self, "BOT", "https://lk.hs", "!room:hs", rtc.IntentAudio))
		delete(content, "expires")
		join := []any{"/_matrix/client/v3/rooms/!room:hs/state/org.matrix.msc3401.call.member/_@bot:hs_BOT_m.call", content}
		if want := []any{join, "leave", join, "leave"}; !reflect.DeepEqual(sent, want) {
			t.Errorf("sent %v, want a join, a leave and both again: %v", sent, want)
		}
		if got := reflect.DeepEqual(starts, []any{1234.0, 1234.0}); got != tc.want {
			t.Errorf("want %v: the joins count from %v", tc.want, starts)
		}
		sent, starts = nil, nil
		mu.Unlock()
	}
}

// jsonObject is v as a homeserver reads it.
func jsonObject(t *testing.T, v any) (o map[string]any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err == nil {
		err = json.Unmarshal(raw, &o)
	}
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// The call over line has the tiles' totals, and none of their fields for a call without
// tiles.
func TestCallOverTiles(t *testing.T) {
	keys := []string{"tiles_cameras", "tiles_cameras_waited", "tiles_opened", "tiles_most", "tiles_failed", "tiles_lost", "tiles_no_ghost", "tiles_own_hides"}
	for _, stats := range []TileStats{{}, {Cameras: 8, Waited: 7, Opened: 6, Most: 5, Failed: 4, Lost: 3, NoGhost: 2}} {
		o, logs := logged()
		r := newRun()
		r.call.stats.Tiles, r.call.stats.Hides = stats, 1
		r.dialOut(o, nil, nil)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "dial", func() bool { return r.dialled() == 1 })
		r.accept(t)
		r.wa.end("hung up by the peer")
		r.wait(t)
		line := logs.line("call over")
		for i, key := range keys {
			v, ok := line[key]
			if stats == (TileStats{}) {
				if ok {
					t.Errorf("%s without tiles: %v", key, line)
				}
			} else if v != float64(8-i) {
				t.Errorf("%s = %v", key, v)
			}
		}
	}
	s := TileStats{Opened: 1, Most: 3, Failed: 1, Lost: 1, NoGhost: 1, Cameras: 6, Waited: 1}
	s.Add(TileStats{Opened: 2, Most: 2, Failed: 3, Lost: 4, NoGhost: 5, Cameras: 2, Waited: 6})
	if s != (TileStats{Opened: 3, Most: 3, Failed: 4, Lost: 5, NoGhost: 6, Cameras: 6, Waited: 7}) {
		t.Errorf("sum %+v", s)
	}
}
