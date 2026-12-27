// Package sigleg makes a Signal call (a *sig.Call) a leg of the core: an incoming one
// its InboundLeg (Leg, sg3-plan SD46), an outgoing one from Endpoint.Dial its
// OutboundLeg (Outbound, sg4-plan SD65). Leg proceeds at the offer, so ICE runs while
// the room rings; both wait on pkg/sig's facts (Accepted, Ended) rather than on timers.
package sigleg

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// Network is Signal as the core sees it. Its DialTimeout is longer than pkg/sig's own 60 s
// from the dial, so Signal's timer always ends a ring-out and the core's is only the
// fallback (sg4-plan SD63).
var Network = bridge.Network{Name: "Signal", Codec: media.VP8, DialTimeout: 65 * time.Second}

// OutCall is what both legs use of a *sig.Call, and all that Outbound uses.
type OutCall interface {
	Accepted() <-chan struct{}
	Ended() <-chan struct{}
	End() sig.End
	Hangup(reason string)
	Play(src media.Source)
	AudioOut() media.Source
	Ready() <-chan struct{}
	Stats() sig.Stats
	SetVideo(h sig.VideoHandler)
	SetCamera(on bool) error
	SendVideo(f media.VideoFrame) error
	RequestKeyframe()
}

// Call is what Leg uses of a *sig.Call: OutCall and the callee's methods; sigtest.Call
// is the scripted one.
type Call interface {
	OutCall
	Proceed() error
	Accept() error
	Drop(reason string)
}

var (
	_ Call              = (*sig.Call)(nil)
	_ bridge.InboundLeg = (*Leg)(nil)
)

var (
	errInterrupted       = errors.New("interrupted while waiting for ICE")
	errEndedBeforeAccept = errors.New("the Signal call ended before our accept went out")
)

// Leg is an incoming Signal call as the core's InboundLeg. Its Done is the call's Ended:
// it closes once the end is decided. A failed Answer returns after it closed; Reject
// returns once End holds, and Done closes right after. Signal's last signalling send
// may still run then (sig.Call's Done).
type Leg struct {
	callMedia
	c          Call
	ctx        context.Context
	log        zerolog.Logger
	proceeded  chan struct{}
	proceedErr error // set before proceeded closes
}

// New starts the call's Proceed on a goroutine (it sends our Answer and starts ICE, so
// ICE is usually up before anyone joins in Matrix) and returns the leg. ctx is the run's:
// cancelled, it ends Answer's wait for ICE. A Proceed error ends the call inside pkg/sig,
// silently.
func New(ctx context.Context, c Call, log zerolog.Logger) *Leg {
	l := &Leg{c: c, ctx: ctx, log: log, proceeded: make(chan struct{})}
	l.init(c, log)
	go func() {
		defer close(l.proceeded)
		defer guard.Recover(log, func() { l.proceedErr = guard.ErrPanic })
		l.proceedErr = c.Proceed()
	}()
	return l
}

// Answer waits for the proceed, accepts, and returns nil once our accept went out. It
// waits for ICE if it is not up yet (pkg/sig holds the accept until then), bounded by
// ICE's failure, pkg/sig's ring timer and ctx; an accept that went out wins over an end
// or ctx seen at the same time. On ctx it drops the call (silent unless the accept went
// out just before). On any error the call has ended: Done is closed on return.
func (l *Leg) Answer() error {
	start := time.Now()
	<-l.proceeded
	if l.proceedErr != nil {
		return l.over(fmt.Errorf("proceed: %w", l.proceedErr))
	}
	if err := l.c.Accept(); err != nil {
		return l.over(fmt.Errorf("accept: %w", err))
	}
	waited := !closed(l.c.Accepted())
	err := errEndedBeforeAccept
	select {
	case <-l.c.Accepted():
	case <-l.c.Ended():
	case <-l.ctx.Done():
		if !closed(l.c.Accepted()) {
			l.c.Drop("interrupted")
			err = errInterrupted
		}
	}
	if err != errInterrupted && closed(l.c.Accepted()) {
		if waited {
			l.log.Info().Float64("answer_wait_s", time.Since(start).Seconds()).Msg("signal accept went out once ICE connected")
		}
		return nil
	}
	return l.over(err)
}

// over makes sure the call has ended (End holds once a Drop returns) and waits for
// Ended, which pkg/sig closes right after, so Done is closed when Answer returns err.
func (l *Leg) over(err error) error {
	if l.c.End().Kind == 0 {
		l.c.Drop(err.Error())
	}
	<-l.c.Ended()
	return err
}

// Reject is the Matrix decline: Hangup, which before our accept stops the ring on every
// device of our account, and returns once the end is decided (End holds; Done closes
// right after). On a call that has already ended (the caller hung up, the phone
// answered) it sends nothing. It always returns nil: pkg/sig only logs a failed
// signalling send.
func (l *Leg) Reject() error {
	l.c.Hangup("declined in Matrix")
	return nil
}

// Hangup ends the answered call (NORMAL to the caller).
func (l *Leg) Hangup(reason string) { l.c.Hangup(reason) }

// Done closes once the end is decided (sig.Call's Ended); EndReason is final then.
func (l *Leg) Done() <-chan struct{} { return l.c.Ended() }

// EndReason is pkg/sig's text of the end ("remote hangup via signalling", "ring
// timeout", "dropped: interrupted", ", hangup sent" appended when we sent one), and
// bridge.AnsweredElsewhere when another device of our account accepted; "" before the
// end.
func (l *Leg) EndReason() string {
	e := l.c.End()
	switch e.Kind {
	case 0:
		return ""
	case sig.EndAcceptedElsewhere:
		return bridge.AnsweredElsewhere
	}
	return e.String()
}

// callMedia is both legs' media half over a call: Play, AudioOut, Ready, Stats with the
// full take kept for LastStats (one source for both directions), and the video (video.go).
type callMedia struct {
	c     OutCall
	audio audioLog
	video media.VideoSwitch // the peer's frames and camera state, to SendVideoTo's sink

	mu       sync.Mutex // the rest; never held while calling out
	last     sig.Stats
	rx       media.VideoRxStats // since the previous VideoStats
	tx       media.VideoTxStats // likewise
	keyframe func()             // VideoIn's requester; nil before VideoIn
	limit    int                // SendLimit
}

// Play sets what we send to the peer, pulled after the accept.
func (m *callMedia) Play(src media.Source) { m.c.Play(src) }

// AudioOut is the peer's audio.
func (m *callMedia) AudioOut() media.Source { return m.c.AudioOut() }

// Ready closes once the peer's first audio is decoded.
func (m *callMedia) Ready() <-chan struct{} { return m.c.Ready() }

// Stats takes the call's counters since the previous take, as the core's rings: the
// peer's audio ring, and our audio as sig.Stats.Tx. The full take is kept for
// LastStats.
func (m *callMedia) Stats() (rx, tx media.RingStats) {
	ended := closed(m.c.Ended())
	s := m.c.Stats()
	if closed(m.c.Accepted()) {
		m.audio.take(s, ended)
	}
	m.mu.Lock()
	m.last = s
	m.mu.Unlock()
	return s.Rx, s.Tx()
}

// LastStats is the full sig.Stats of the last Stats take (zero before the first), for
// the Signal-only counters of a per-second log line.
func (m *callMedia) LastStats() sig.Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last
}

func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
