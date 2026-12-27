package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

// wa-test -video's camera probes for M7 (m7-plan S0b, S2 and S9, docs/m7.md blocks 1-2),
// both through the leg's VideoIn:
//   - -camera-toggle d: turn our camera off d after the media start, on again d later,
//     and so on: SetVideoActive(false) and a pause of the clip, then SetVideoActive(true)
//     and the clip again. The leg announces the off at once (state 6) and the on at the
//     first frame after it (state 1), then asks for an IDR, which starts the clip again
//     at its IDR, and hands that first frame with D27's nominal step (D30). It acts only
//     while our camera is on: a video call, or a voice call switched to video.
//   - -start-video d: d after the media start of a voice call, turn our camera on: the
//     clip goes into the sink, and the leg asks the phone to switch to video at its first
//     frame (state 11, D31). Until the phone answers with 4 or 1 meowcaller would drop
//     our frames, and so does the leg (gated); then meowcaller opens its sender and asks
//     for a key frame, which the leg passes on: the clip starts at its IDR. The leg logs
//     each of the phone's states with its time (whatsapp peer video state); the probe
//     sums them up per second.
//   - Both: -start-video d1 -camera-toggle d2 turns our camera off once, d2 after it was
//     turned on, and nothing more (the leg's 6; docs/m7.md block 1d: the phone shows our
//     avatar, the call stays video).

// controlAct is one of the probe's camera acts.
type controlAct int

const (
	actSwitch controlAct = iota // our camera on in a voice call: the leg's 11
	actOff                      // our camera off: the leg's 6
	actOn                       // our camera on: the leg's 1
)

// controlStep is an act at a time after the media start.
type controlStep struct {
	at  time.Duration
	act controlAct
}

// controlSteps is what -start-video (start) and -camera-toggle (toggle) do, in order,
// for a call that lasts at most until after the media start; 0 = the flag is not set.
func controlSteps(start, toggle, until time.Duration) []controlStep {
	switch {
	case start > 0 && toggle > 0:
		return []controlStep{{start, actSwitch}, {start + toggle, actOff}}
	case start > 0:
		return []controlStep{{start, actSwitch}}
	case toggle <= 0:
		return nil
	}
	var s []controlStep
	for i := 1; time.Duration(i)*toggle <= until; i++ {
		act := actOff
		if i%2 == 0 {
			act = actOn
		}
		s = append(s, controlStep{time.Duration(i) * toggle, act})
	}
	return s
}

// checkControlFlags validates -start-video and -camera-toggle (wa-test has checked that
// they come with -video): not negative, with a clip, -start-video only on a call we
// answer (-dial -video places a video call).
func checkControlFlags(start, toggle time.Duration, dial bool, play string) error {
	switch {
	case start < 0 || toggle < 0:
		return errors.New("-start-video and -camera-toggle must not be negative")
	case start == 0 && toggle == 0:
		return nil
	case play == "none":
		return errors.New("-start-video and -camera-toggle need a clip (not -play-video none)")
	case start > 0 && dial:
		return errors.New("-start-video does not apply to -dial (-dial -video places a video call)")
	}
	return nil
}

// ourCamera is what the camera probes did, and what came back after our camera came on
// in a voice call.
type ourCamera struct {
	switchAt time.Time // -start-video turned our camera on; zero = not yet
	openedAt time.Time // meowcaller opened our video after it; zero = not yet
	// The phone's states after switchAt, from the leg's per-second stats, counted from
	// the first interval that began after it: the last state of the first such interval
	// with states, that interval's end after switchAt, and the states in all.
	firstLastRaw int
	firstAfter   time.Duration
	answers      int
	lastStats    time.Time // the end of the last interval followSwitch saw
	offs, ons    int
	skipped      string // why the probes stopped early
}

// controlCtx is the camera probes' context: it ends at the max-duration hangup
// (deadline), when the call ends (done), on Ctrl+C (stop) or with parent, whichever comes
// first, so no stanza goes out on a call that is ending.
func controlCtx(parent, stop context.Context, done <-chan struct{}, deadline time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithDeadline(parent, deadline)
	go func() {
		select {
		case <-done:
		case <-stop.Done():
		case <-ctx.Done():
		}
		cancel()
	}()
	return ctx, cancel
}

// control waits for the media start (ready), then does steps at their times until ctx
// ends.
func (p *videoProbe) control(ctx context.Context, ready <-chan struct{}, steps []controlStep) {
	if len(steps) == 0 {
		return
	}
	select {
	case <-ready:
	case <-ctx.Done():
		return
	}
	t0 := time.Now()
	for i, s := range steps {
		select {
		case <-time.After(time.Until(t0.Add(s.at))):
		case <-ctx.Done():
			return
		}
		if ctx.Err() != nil { // both were ready: the end wins
			return
		}
		if !p.act(s.act, i == 0, time.Now()) {
			return
		}
	}
}

// act does one step at now; first = the probe's first. false = stop: the call is not
// the kind the probe is for (-start-video on a video call, -camera-toggle while our
// camera is not on).
func (p *videoProbe) act(a controlAct, first bool, now time.Time) bool {
	switch {
	case a == actSwitch:
		if p.on.Load() {
			return p.skip("the call is already video: no switch request (state 11) sent")
		}
		p.mu.Lock()
		p.cam.switchAt = now
		p.mu.Unlock()
		p.switching.Store(true) // before the first frame: the leg's first request after it opens our video
		p.on.Store(true)
		p.log.Info().Msg("-start-video: our camera on in a voice call (the leg asks the phone to switch to video)")
	case a == actOff:
		if first && !p.on.Load() {
			return p.skip("our camera is not on (a voice call): -camera-toggle did nothing")
		}
		p.paused.Store(true)
		p.sink.SetVideoActive(false)
		p.count(&p.cam.offs)
		p.log.Info().Msg("-camera-toggle: our camera off")
	default: // on
		p.sink.SetVideoActive(true) // before the next frame, which turns it on
		p.paused.Store(false)
		p.count(&p.cam.ons)
		p.log.Info().Msg("-camera-toggle: our camera on")
	}
	return true
}

// count adds one to n, one of p's counters.
func (p *videoProbe) count(n *int) {
	p.mu.Lock()
	*n++
	p.mu.Unlock()
}

func (p *videoProbe) skip(why string) bool {
	p.mu.Lock()
	p.cam.skipped = why
	p.mu.Unlock()
	p.log.Warn().Msg(why)
	return false
}

// gateOpened is the leg's request for an IDR at now (wanted): after -start-video turned
// our camera on, the first one is meowcaller opening our video (the phone's 4 or 1 to
// the leg's 11), and the clip starts at its IDR. A PLI from the phone before its answer
// would count as the opening too [I]; the leg's state lines show the order.
func (p *videoProbe) gateOpened(now time.Time) {
	if !p.switching.CompareAndSwap(true, false) {
		return
	}
	p.mu.Lock()
	p.cam.openedAt = now
	after := now.Sub(p.cam.switchAt)
	p.mu.Unlock()
	p.log.Info().Dur("after", after).Msg("meowcaller opened our video after our switch request: the clip starts")
}

// followSwitch sums up the phone's video states after -start-video turned our camera on,
// from the leg's stats of the interval ending at now (s): the probe sees them once a
// second. The interval it fell in is left out (its states may have come before it). The
// leg's line for each state has its raw value and exact time.
func (p *videoProbe) followSwitch(now time.Time, s media.VideoRxStats) {
	p.mu.Lock()
	c := &p.cam
	after := !c.switchAt.IsZero() && !c.lastStats.Before(c.switchAt)
	c.lastStats = now
	first := after && s.States > 0 && c.answers == 0
	if after {
		c.answers += s.States
	}
	if first {
		c.firstLastRaw, c.firstAfter = s.LastRaw, now.Sub(c.switchAt)
	}
	within := c.firstAfter
	p.mu.Unlock()
	if first {
		p.log.Info().Int("last_raw", s.LastRaw).Int("states", s.States).Dur("within", within).
			Msg("the phone sent video states after our switch request")
	}
}

// controlVerdict is the camera probes' INFO lines (none without them); p.mu held.
func (p *videoProbe) controlVerdict(start, toggle time.Duration) probe.Verdict {
	c := p.cam
	var v probe.Verdict
	if start > 0 {
		what := "not sent"
		switch {
		case !c.switchAt.IsZero():
			what = fmt.Sprintf("the leg sent %d, the phone accepted %d, declined %d; ", p.tx.CameraUpgradeSent,
				p.tx.CameraUpgradeAccepted, p.tx.CameraUpgradeDeclined)
			if c.openedAt.IsZero() {
				what += "meowcaller never opened our video (no 4 or 1 from the phone)"
			} else {
				what += fmt.Sprintf("meowcaller opened our video %.1f s after our camera came on", c.openedAt.Sub(c.switchAt).Seconds())
			}
			if c.answers == 0 {
				what += "; no video state from the phone after it"
			} else {
				what += fmt.Sprintf("; the phone's states after it: %d, the first second with any ended %.1f s after it, "+
					"its last state raw %d (each state: whatsapp peer video state)", c.answers, c.firstAfter.Seconds(), c.firstLastRaw)
			}
		case c.skipped != "":
			what = "not sent: " + c.skipped
		}
		v = append(v, probe.Check{Info: true, Name: "our switch to video (state 11)", What: what})
	}
	switch {
	case toggle > 0 && start > 0:
		v = append(v, probe.Check{Info: true, Name: "camera toggles", What: fmt.Sprintf("%s after our camera came on: %d off; "+
			"the leg announced our camera off %d times (6)", toggle, c.offs, p.tx.CameraOff)})
	case toggle > 0:
		what := fmt.Sprintf("every %s: %d off, %d on; the leg announced our camera off %d times (6), on %d times (1)",
			toggle, c.offs, c.ons, p.tx.CameraOff, p.tx.CameraOn)
		if c.skipped != "" {
			what += "; " + c.skipped
		}
		v = append(v, probe.Check{Info: true, Name: "camera toggles", What: what})
	}
	return v
}
