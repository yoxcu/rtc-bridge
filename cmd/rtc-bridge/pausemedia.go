package main

import (
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"
)

// pauseGap is how long the beeps play before, between and after -pause-media's pauses.
const pauseGap = 15 * time.Second

// mediaPauses is wa-test -pause-media: it stops everything we send for each duration in
// turn, as the bridge does while it holds a call for a lost Matrix user (D75), to learn
// what the phone shows and whether it hangs up.
type mediaPauses struct {
	each []time.Duration
	out  io.Writer
	// spared is until when silence from the phone says nothing (it may stop sending while
	// it hears nothing from us), in Unix ns: the resume's time, or the end of time in a pause.
	spared atomic.Int64
}

// parsePauses reads -pause-media's list ("10s,25s,40s").
func parsePauses(s string, out io.Writer) (*mediaPauses, error) {
	p := &mediaPauses{out: out}
	for f := range strings.SplitSeq(s, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(f))
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("-pause-media %q: want durations such as 10s,25s,40s", s)
		}
		p.each = append(p.each, d)
	}
	return p, nil
}

// length is how long a call that takes all pauses lasts, with some time for its media to
// start.
func (p *mediaPauses) length() time.Duration {
	d := 2 * pauseGap
	for _, pause := range p.each {
		d += pause + pauseGap
	}
	return d
}

// silentSince moves lastAudio, the phone's last audio, to the resume if that was later;
// ok is false during a pause, when no silence counts.
func (p *mediaPauses) silentSince(lastAudio time.Time) (since time.Time, ok bool) {
	spared := time.Unix(0, p.spared.Load())
	if time.Now().Before(spared) {
		return lastAudio, false
	}
	if spared.After(lastAudio) {
		lastAudio = spared
	}
	return lastAudio, true
}

// pausableLeg is what run uses of a *wa.Leg.
type pausableLeg interface {
	Ready() <-chan struct{}
	Done() <-chan struct{}
	EndReason() string
	PauseMedia(paused bool)
}

// run pauses leg once its media is up, and prints a line at each pause, at each resume and
// when the call ended; it returns then.
func (p *mediaPauses) run(leg pausableLeg) {
	say := func(format string, a ...any) {
		fmt.Fprintf(p.out, "pause-media %s "+format+"\n", append([]any{time.Now().Format("15:04:05.0")}, a...)...)
	}
	state, since := "the wait for its media", time.Now()
	// wait reports false when the call ended within d.
	wait := func(d time.Duration, now string) bool {
		state, since = now, time.Now()
		select {
		case <-time.After(d):
			return true
		case <-leg.Done():
			return false
		}
	}
	defer func() {
		<-leg.Done()
		say("the call ended %.1f s into %s: %s", time.Since(since).Seconds(), state, orDefault(leg.EndReason(), "(no reason)"))
	}()
	select {
	case <-leg.Ready():
	case <-leg.Done():
		return
	}
	say("the call is up: %s of beeps first", pauseGap)
	if !wait(pauseGap, "the first beeps") {
		return
	}
	for i, d := range p.each {
		p.spared.Store(1<<63 - 1)
		leg.PauseMedia(true)
		say("PAUSED for %s (%d of %d): the phone gets nothing", d, i+1, len(p.each))
		if !wait(d, fmt.Sprintf("the %s pause", d)) {
			return
		}
		leg.PauseMedia(false)
		p.spared.Store(time.Now().UnixNano())
		say("RESUMED after %s: beeps again", d)
		if !wait(pauseGap, fmt.Sprintf("the beeps after the %s pause", d)) {
			return
		}
	}
}
