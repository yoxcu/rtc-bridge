package bridge

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// showTimeout bounds the requests that bring our own tile back; then they are tried again.
const showTimeout = 10 * time.Second

// ownTile is our membership in the room's call, for which Element shows our tile and plays
// our track. It can leave and join again while the media connection stays (m8b-plan D70):
// we hear the room all the time, and the room hears us only while the tile is there.
type ownTile struct {
	join func(ctx context.Context) (membership, error) // again, as JoinCall did
	log  zerolog.Logger

	life context.Context // cancelled by end
	stop context.CancelFunc
	busy chan struct{} // holds one while hide or show runs, and for good once end returned

	// mu is never held during a request, so Stats does not wait for one.
	mu     sync.Mutex
	mem    membership // the latest; it has left if hidden
	hidden bool
	hides  int                 // since the previous take
	old    rtc.MembershipStats // of the memberships before mem, since the previous take
}

func newOwnTile(mem membership, log zerolog.Logger) *ownTile {
	o := &ownTile{mem: mem, log: log, busy: make(chan struct{}, 1)}
	o.life, o.stop = context.WithCancel(context.Background())
	return o
}

// begin waits for its turn; false once end was called.
func (o *ownTile) begin() bool {
	select {
	case o.busy <- struct{}{}:
	case <-o.life.Done():
		return false
	}
	if o.life.Err() != nil { // both were ready
		<-o.busy
		return false
	}
	return true
}

// hide leaves the room's call. It is hidden also if that fails: the membership is not kept
// alive any more, and its delayed leave removes it. It outlives end, which waits for it: it
// is the leave that end's caller would send.
func (o *ownTile) hide() {
	if !o.begin() {
		return
	}
	defer func() { <-o.busy }()
	ctx, cancel := context.WithTimeout(context.Background(), leaveTimeout)
	defer cancel()
	if err := o.current().Leave(ctx); err != nil {
		o.log.Warn().Err(logid.MaskError(err)).Float64("delayed_leave_s", rtc.DelayedLeave.Seconds()).
			Msg("hiding our own tile failed; the delayed leave removes it within delayed_leave_s")
	} else {
		o.log.Info().Msg("our own tile is hidden: everyone has a tile")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.hidden = true
	o.hides++
}

// show joins the room's call again. end cuts it short, and the join is then taken back
// (rtc.Join); that is no error.
func (o *ownTile) show() error {
	if !o.begin() {
		return nil
	}
	defer func() { <-o.busy }()
	ctx, cancel := context.WithTimeout(o.life, showTimeout)
	defer cancel()
	mem, err := o.join(ctx)
	if err != nil {
		if o.life.Err() != nil {
			return nil
		}
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.old.Add(o.mem.Take())
	o.mem, o.hidden = mem, false
	o.log.Info().Msg("our own tile is back")
	return nil
}

// end stops hide and show for good and returns the membership that is still to be left, nil
// if we are hidden. Call it once.
func (o *ownTile) end() membership {
	o.stop()
	o.busy <- struct{}{}
	if o.isHidden() {
		return nil
	}
	return o.current()
}

func (o *ownTile) current() membership {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.mem
}

func (o *ownTile) isHidden() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.hidden
}

// take returns the memberships' counters and how often the tile hid since the previous take.
func (o *ownTile) take() (rtc.MembershipStats, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, hides := o.old, o.hides
	o.old, o.hides = rtc.MembershipStats{}, 0
	s.Add(o.mem.Take())
	return s, hides
}
