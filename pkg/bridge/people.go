package bridge

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The people of a far leg (m8b-plan §1.3): optional plumbing next to Leg, as video is,
// and the Element tile each of them gets (D66): a MatrixCall joined as their ghost, for
// nobody, that publishes their voice and, if the call shows cameras, theirs (cameras.go).

// PeopleSource is a far leg that knows its participants one by one.
type PeopleSource interface {
	People() People // nil: none (a DM portal's call)
}

// People are who is in a far leg's call, as a level and a wake-up.
type People interface {
	Connected() []Person      // who is in the call now; the same person is the same object
	Changed() <-chan struct{} // Connected may have changed; holds one
}

// Person is one of a call's people. Their voice is in exactly one place (D67): in the
// leg's AudioOut, or with whoever took it. Their camera is only for their own tile.
type Person interface {
	VideoSource
	// ID is stable for the call; the room maps it to a ghost. It may carry a phone
	// number: never log it.
	ID() string
	// Number is stable for the call too and names them in the log, the leg's lines and the
	// tiles' alike.
	Number() int
	Take() media.Source // out of the leg's AudioOut; the caller is now the one puller
	// Return puts the voice back into AudioOut, once the caller no longer pulls Take's
	// source; a person who has left has none to put back.
	Return()
}

// PeopleTarget is a leg that can show a call's people (matrixCall); it gets a PeopleSource's
// at the answer (callState.bridged). Without a way to join as them (Matrix.WithPeople) it does nothing.
type PeopleTarget interface {
	ShowPeople(People) // until the leg's Hangup; never waits for the network
	// RoomMember says that user joined the room, or is not joined in it any more: a person
	// whose ghost it is loses the tile, which the room then does not play. Before ShowPeople
	// it does nothing: the joins look at the room themselves.
	RoomMember(user id.UserID, joined bool)
}

// connectPeople shows from's people on to, if from is a PeopleSource with people and to a
// PeopleTarget.
func connectPeople(from, to Leg) {
	src, ok := from.(PeopleSource)
	if !ok {
		return
	}
	if dst, ok := to.(PeopleTarget); ok {
		if p := src.People(); p != nil {
			dst.ShowPeople(p)
		}
	}
}

// PersonJoin joins the room's call as the ghost of person (Person.ID), for nobody, with
// WithPeople's video mode. unmark
// is called once the call it returned is hung up. ErrNoGhost (wrapped or not) says that
// they cannot have a tile; any other error is tried again.
type PersonJoin func(ctx context.Context, person string, video VideoMode) (call MatrixCall, unmark func(), err error)

// ErrNoGhost is PersonJoin's result for a person without a ghost in the room (m8b-plan):
// no failure, they are heard on the bot's track until they leave.
var ErrNoGhost = errors.New("the room has no ghost for this person")

const (
	maxOpening = 4                // tiles that open at the same time
	tileGrace  = 5 * time.Second  // how long a person may be missing before their tile goes: rosters flicker
	tileBound  = 10 * time.Second // how long a tile's published track may take to be bound
	tileHeard  = 3 * time.Second  // and then to reach a first listener, if anyone listens
	tileSettle = time.Second      // how long everyone's tile must have had their voice before our own hides
	tileLack   = 5 * time.Second  // how long someone whose tile opens or was lost may be without before our own comes back
	// ownRetry is the wait after our own failed to come back: always the same, since nothing
	// else carries whoever needs it. A failure for someone who has left since may hold it up
	// for the next one, but no longer than the wait for a tile would.
	ownRetry = tileLack
)

// tileRetry are the waits after a failed open or a lost LiveKit connection; the last one
// repeats. A tile that was up for longer than that starts over.
var tileRetry = []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second, time.Minute}

// backoff is where someone is in tileRetry.
type backoff struct {
	fails int       // in a row
	next  time.Time // no attempt before
}

// again counts a failure at now and returns how long the next attempt waits.
func (b *backoff) again(now time.Time) time.Duration {
	wait := tileRetry[min(b.fails, len(tileRetry)-1)]
	b.fails++
	b.next = now.Add(wait)
	return wait
}

// TileStats count the tiles of a call's people since the previous Stats.
type TileStats struct {
	Opened  int
	Most    int // up at the same time
	Failed  int // opens that failed
	Lost    int // tiles whose LiveKit connection ended by itself
	NoGhost int // people the room has no ghost for
	Cameras int // cameras shown at the same time
	Waited  int // cameras that had to wait for a place (maxCameras)
}

// Add sums o into s, Most and Cameras as the maximum.
func (s *TileStats) Add(o TileStats) {
	s.Opened += o.Opened
	s.Most = max(s.Most, o.Most)
	s.Failed += o.Failed
	s.Lost += o.Lost
	s.NoGhost += o.NoGhost
	s.Cameras = max(s.Cameras, o.Cameras)
	s.Waited += o.Waited
}

// tiles gives every connected person a tile (m8b-plan §1.4). loop owns the state; joins
// and hangups run on goroutines of their own, one at a time per person (a ghost's state key
// is the same each time), and report through ops. It also hides our own tile while theirs
// carry everyone (moveOwn).
type tiles struct {
	people People
	join   PersonJoin
	video  VideoMode // the tiles'; VideoNone shows no cameras
	own    *ownTile
	codec  media.VideoCodec
	log    zerolog.Logger

	reason   string        // the call's end; set before stopping is closed
	stopping chan struct{} // closed by stop
	over     chan struct{} // closed when the last tile is gone, after stop
	ops      chan func()   // what loop runs next

	all  map[Person]*tile   // loop only: who is connected, or was within tileGrace, or has a tile
	away map[id.UserID]bool // loop only: who left the room since, and is not back

	moving  bool      // loop only: own hides or comes back
	ownNext time.Time // loop only: own does not come back before

	cameras cameras

	mu    sync.Mutex
	up    int
	stats TileStats
}

type tileState int

const (
	tileNone    tileState = iota // on the bot's track; the next open at retry
	tileOpening                  // joining, or undoing a failed join
	tileUp                       // the tile has the voice
	tileClosing                  // hanging up
)

// tile is one person's.
type tile struct {
	who     Person
	log     zerolog.Logger // names them by number: an ID may be a phone number
	state   tileState
	missing time.Time // since when they are not connected; zero while they are
	since   time.Time // since when they are here and have the voice on the tile (tileUp), or have not
	noGhost bool      // ErrNoGhost: no open until they left
	retry   backoff   // of the opens

	// Of the open since tileOpening:
	ctx    context.Context // cancelled to give the open up; the call may hold it, so also once it is hung up
	cancel context.CancelFunc
	call   MatrixCall
	unmark func()
	camera *cameraPlace // nil under VideoNone
}

// gone reports whether they have left the call at now: missing for longer than a roster
// flickers.
func (x *tile) gone(now time.Time) bool {
	return !x.missing.IsZero() && now.Sub(x.missing) >= tileGrace
}

// showPeople starts the tiles of people, joined by join with video; own and codec
// (ConnectMedia's) are the call's.
func showPeople(people People, join PersonJoin, video VideoMode, own *ownTile, codec media.VideoCodec, log zerolog.Logger) *tiles {
	t := &tiles{people: people, join: join, video: video, own: own, codec: codec, log: log, stopping: make(chan struct{}),
		over: make(chan struct{}), ops: make(chan func()), all: map[Person]*tile{}, away: map[id.UserID]bool{}}
	go t.loop()
	return t
}

// stop closes every tile with reason; over is closed when all are gone. Call it once, and
// then own's end, which is what leaves our own.
func (t *tiles) stop(reason string) {
	t.reason = reason
	close(t.stopping)
}

// roomMember is PeopleTarget.RoomMember.
func (t *tiles) roomMember(user id.UserID, joined bool) {
	op := func() {
		if joined {
			delete(t.away, user)
		} else {
			t.away[user] = true
		}
	}
	select {
	case t.ops <- op:
	case <-t.over:
	}
}

func (t *tiles) loop() {
	defer close(t.over)
	tick := time.NewTicker(time.Second) // the retries and our own tile
	defer tick.Stop()
	stopping, stopped := t.stopping, false
	for {
		t.pass(time.Now(), stopped)
		if stopped && len(t.all) == 0 && !t.moving {
			return
		}
		select {
		case <-t.people.Changed():
		case <-tick.C:
		case op := <-t.ops:
			op()
		case <-stopping:
			stopping, stopped = nil, true
		}
	}
}

// wake makes loop look again.
func (t *tiles) wake() {
	select {
	case t.ops <- func() {}:
	case <-t.over:
	}
}

// pass compares who is connected with who has a tile and starts what is missing. Once
// stopped, everyone is gone.
func (t *tiles) pass(now time.Time, stopped bool) {
	var connected []Person
	reason := "left the call"
	if stopped {
		reason = t.reason
	} else {
		connected = t.people.Connected()
	}
	in := make(map[Person]bool, len(connected))
	for _, who := range connected {
		in[who] = true
		if t.all[who] == nil {
			t.all[who] = &tile{who: who, since: now, log: t.log.With().Int("person", who.Number()).Logger()}
		}
	}
	opening := 0
	for who, x := range t.all {
		switch {
		case in[who]:
			if x.gone(now) { // back while the old tile closes
				x.since = now
			}
			x.missing = time.Time{}
		case x.missing.IsZero():
			x.missing = now
			time.AfterFunc(tileGrace, t.wake)
		}
		if stopped || x.gone(now) {
			switch x.state {
			case tileNone:
				delete(t.all, who)
			case tileOpening:
				x.cancel()
			case tileUp:
				t.close(x, reason)
			}
		}
		if x.state == tileUp && t.away[x.call.Self()] { // LiveKit still has them, but nobody plays them
			t.lost(x, x.call, "their ghost left the room")
		}
		if x.state == tileOpening {
			opening++
		}
	}
	for _, who := range connected {
		if x := t.all[who]; opening < maxOpening && x.state == tileNone && !x.noGhost && !now.Before(x.retry.next) {
			t.open(x)
			opening++
		}
	}
	if !stopped {
		t.moveOwn(now)
	}
}

// moveOwn hides our own tile once everyone here has theirs, and brings it back once someone
// in the call has been without for tileLack, or will get none (noGhost), or nobody is left
// (m8b-plan D70). In between it stays as it is, so it does not flap with people who come and
// go: whoever has left counts as here for tileGrace, so a visit without a ghost shows it
// once, and a flickering roster no more often. Element plays our track only while our tile
// is there: whoever gets on it meanwhile is not heard until one of the two is up. The hiding
// waits for tileSettle, until what the last voice left on our track has been played.
func (t *tiles) moveOwn(now time.Time) {
	if t.moving {
		return
	}
	here, carried, lacking := 0, true, false
	for _, x := range t.all {
		if x.gone(now) {
			continue
		}
		here++
		if x.state != tileUp {
			carried = false
			lacking = lacking || x.missing.IsZero() && (x.noGhost || now.Sub(x.since) >= tileLack)
		} else if now.Sub(x.since) < tileSettle {
			carried = false
		}
	}
	hidden := t.own.isHidden()
	switch {
	case !hidden && here > 0 && carried:
		t.moving = true
		go func() {
			t.own.hide()
			t.ops <- func() { t.moving = false }
		}()
	case hidden && (here == 0 || lacking) && !now.Before(t.ownNext):
		t.moving = true
		go func() {
			err := t.own.show()
			t.ops <- func() { t.shown(err) }
		}()
	}
}

// shown is the end of own's show.
func (t *tiles) shown(err error) {
	t.moving = false
	if err == nil {
		return
	}
	t.ownNext = time.Now().Add(ownRetry)
	t.log.Warn().Err(logid.MaskError(err)).Float64("retry_s", ownRetry.Seconds()).
		Msg("bringing our own tile back failed: whoever has none is not heard")
}

// open joins the call as x's ghost and connects the media; the person is on the bot's
// track until the tile is heard.
func (t *tiles) open(x *tile) {
	x.state = tileOpening
	x.ctx, x.cancel = context.WithCancel(context.Background())
	ctx, id := x.ctx, x.who.ID()
	go func() {
		began := time.Now()
		call, unmark, err := t.join(ctx, id, t.video)
		joined := time.Now()
		var connected time.Time
		if err == nil {
			err = call.ConnectMedia(ctx, t.codec)
			if connected = time.Now(); err == nil {
				err = waitHeard(ctx, call)
			}
			if err != nil {
				call.Hangup("joining the media failed")
				unmark()
			}
		}
		if err != nil {
			t.ops <- func() { t.failed(x, err) }
			return
		}
		took := zerolog.Dict().Int64("membership_ms", joined.Sub(began).Milliseconds()).
			Int64("media_ms", connected.Sub(joined).Milliseconds()).Int64("heard_ms", time.Since(connected).Milliseconds())
		t.ops <- func() { t.opened(x, call, unmark, took) }
		<-call.Done()
		select {
		case t.ops <- func() { t.lost(x, call, call.EndReason()) }:
		case <-t.over:
		}
	}()
}

// waitHeard waits until someone would hear what Play sets: call's track is bound (ConnectMedia
// returns before the SFU's answer binds it) and the SFU sends it to a first listener. Only
// the first is an error if it does not come: maybe nobody listens. An open given up
// meanwhile is no error: opened sees it.
func waitHeard(ctx context.Context, call MatrixCall) error {
	select {
	case <-call.Bound():
	case <-ctx.Done():
		return nil
	case <-call.Done():
		return errors.New(call.EndReason())
	case <-time.After(tileBound):
		return errors.New("the published track was not bound in time")
	}
	select {
	case <-call.Heard():
	case <-ctx.Done():
	case <-call.Done():
		return errors.New(call.EndReason())
	case <-time.After(tileHeard):
	}
	return nil
}

// opened hands x's voice from the bot's track to the tile, and their camera to it. took is
// how long each step of the open was, for the log.
func (t *tiles) opened(x *tile, call MatrixCall, unmark func(), took *zerolog.Event) {
	x.call, x.unmark = call, unmark
	if x.ctx.Err() != nil { // given up meanwhile; whoever is back gets a new one
		t.close(x, "given up while joining")
		return
	}
	x.state, x.since = tileUp, time.Now()
	call.Play(x.who.Take())
	if t.video != VideoNone {
		x.camera = t.cameras.place(x.who, x.log)
		connectVideo(x.camera, call)
	}
	t.count(func(s *TileStats) {
		t.up++
		s.Opened++
		s.Most = max(s.Most, t.up)
	})
	x.log.Info().Dict("took", took).Msg("a person has their own tile")
}

func (t *tiles) failed(x *tile, err error) {
	x.state = tileNone
	given := x.ctx.Err() != nil
	x.cancel()
	switch {
	case errors.Is(err, ErrNoGhost):
		x.noGhost = true
		t.count(func(s *TileStats) { s.NoGhost++ })
		x.log.Info().Bool("own_tile_hidden", t.own.isHidden()).Msg("the room has no ghost for this person: they are heard on the bot's track")
	case given:
	default:
		wait := x.retry.again(time.Now())
		t.count(func(s *TileStats) { s.Failed++ })
		x.log.Warn().Err(logid.MaskError(err)).Float64("retry_s", wait.Seconds()).
			Bool("own_tile_hidden", t.own.isHidden()).Msg("opening a person's tile failed: they are heard on the bot's track")
	}
}

// lost is the end of call for reason; it came by itself if x still has it up. If their ghost
// left the room, the next open finds none (ErrNoGhost).
func (t *tiles) lost(x *tile, call MatrixCall, reason string) {
	if x.state != tileUp || x.call != call {
		return
	}
	now := time.Now()
	if now.Sub(x.since) > tileRetry[len(tileRetry)-1] {
		x.retry.fails = 0
	}
	wait := x.retry.again(now)
	t.count(func(s *TileStats) { s.Lost++ })
	x.log.Warn().Str("reason", reason).Float64("retry_s", wait.Seconds()).
		Bool("own_tile_hidden", t.own.isHidden()).Msg("a person's tile was lost: they are heard on the bot's track")
	t.close(x, "the tile was lost")
}

// close takes x's voice back, if the tile has it, and hangs the tile up. The tile stops
// pulling first: a voice has one puller. Their camera has nowhere else to go.
func (t *tiles) close(x *tile, reason string) {
	if x.state == tileUp {
		x.call.Play(nil)
		x.who.Return()
		if x.camera != nil {
			x.camera.SendVideoTo(nil)
			x.camera = nil
		}
		x.since = time.Now()
		t.count(func(*TileStats) { t.up-- })
	}
	x.state = tileClosing
	call, unmark, cancel := x.call, x.unmark, x.cancel
	x.call, x.unmark = nil, nil
	go func() {
		call.Hangup(reason)
		unmark()
		cancel()
		t.ops <- func() { x.state = tileNone }
	}()
}

func (t *tiles) count(f func(*TileStats)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	f(&t.stats)
}

// take returns the counters since the previous take.
func (t *tiles) take() TileStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.stats
	t.stats = TileStats{Most: t.up}
	s.Cameras, s.Waited = t.cameras.take(time.Now())
	return s
}
