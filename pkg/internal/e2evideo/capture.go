//go:build e2e

package e2evideo

import (
	"slices"
	"sync"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Gap is how long without a unit the Capture takes for a pause: wa.Leg's sendIdle,
// after which it announces our camera off and asks for an IDR at the next frame.
const Gap = 5 * time.Second

// Capture is the fake WhatsApp leg's video target (m7-plan §6.2): what the Matrix
// camera's VP8 stage sends toward WhatsApp. Its VideoIn sink records every access unit
// and every SetVideoActive with its time, and asks for an IDR the way wa.Leg does: at
// the first unit after an off or a Gap without units, unless that unit is an IDR. It is
// not wa.Leg, whose send half (the open gate, D30's table, the retry, the idle rule)
// pkg/wa's tests cover: it drops nothing, and asks once. For a Signal call (SG6) it is
// the peer: what sigleg sent it, and the camera states it was told.
type Capture struct {
	mu      sync.Mutex
	request func() // VideoIn's requestKeyframe
	units   []CapUnit
	states  []State
	asks    []Ask
	off     bool // an off since the last unit
}

// CapUnit is one access unit the Capture got.
type CapUnit struct {
	Unit
	In time.Time // the VideoFrame's At: when its VP8 frame arrived at the bridge
}

// State is one SetVideoActive.
type State struct {
	At time.Time
	On bool
}

// Ask is one keyframe request of the Capture's.
type Ask struct {
	At  time.Time
	Own bool // the test's (Ask), not the leg's rule
}

var _ media.VideoSink = (*Capture)(nil)

// VideoIn is the leg's bridge.VideoTarget method: the Capture is the sink, and
// requestKeyframe asks the far side for an IDR.
func (c *Capture) VideoIn(requestKeyframe func()) media.VideoSink {
	c.mu.Lock()
	c.request = requestKeyframe
	c.mu.Unlock()
	return c
}

// WriteVideo implements media.VideoSink.
func (c *Capture) WriteVideo(f media.VideoFrame) {
	now := time.Now()
	c.mu.Lock()
	gap := len(c.units) == 0 || now.Sub(c.units[len(c.units)-1].At) >= Gap
	ask := (c.off || gap) && !f.Key()
	c.off = false
	c.units = append(c.units, CapUnit{Unit: Unit{Codec: f.Codec, Data: f.AU, RTP: f.RTPTime, At: now}, In: f.At})
	request := c.request
	if ask && request != nil {
		c.asks = append(c.asks, Ask{At: now})
	}
	c.mu.Unlock()
	if ask && request != nil {
		request() // must not block (bridge.VideoTarget)
	}
}

// SetVideoActive implements media.VideoSink.
func (c *Capture) SetVideoActive(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.states = append(c.states, State{At: time.Now(), On: on})
	if !on {
		c.off = true
	}
}

// Ask asks for an IDR now, as the leg does for a phone's PLI.
func (c *Capture) Ask() {
	c.mu.Lock()
	request := c.request
	c.asks = append(c.asks, Ask{At: time.Now(), Own: true})
	c.mu.Unlock()
	if request != nil {
		request()
	}
}

// Units are the access units so far, oldest first.
func (c *Capture) Units() []CapUnit {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.units)
}

// UnitsSince are the access units that arrived at or after t.
func (c *Capture) UnitsSince(t time.Time) []CapUnit {
	return slices.DeleteFunc(c.Units(), func(u CapUnit) bool { return u.At.Before(t) })
}

// States are the SetVideoActive calls so far, oldest first.
func (c *Capture) States() []State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.states)
}

// StatesSince are the SetVideoActive calls at or after t.
func (c *Capture) StatesSince(t time.Time) []State {
	return slices.DeleteFunc(c.States(), func(s State) bool { return s.At.Before(t) })
}

// Asks are the keyframe requests so far, oldest first.
func (c *Capture) Asks() []Ask {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.asks)
}

// Plain is units as Units, for Decode and Probe.
func Plain(units []CapUnit) []Unit {
	out := make([]Unit, len(units))
	for i, u := range units {
		out[i] = u.Unit
	}
	return out
}

// Matched is a Capture unit with the publisher's frame it was transcoded from.
type Matched struct {
	CapUnit
	From PubWrite
}

// Match finds the publisher's frame of each unit in units among writes (one layer's).
// The SFU forwards the layer's RTP time with an offset of its own: it is the one most
// units agree on when each is paired with the last write before its frame arrived at the
// bridge (on one host a few milliseconds after the write, well inside a frame step). It
// returns the units with their frame and how many had none.
func Match(units []CapUnit, writes []PubWrite) (matched []Matched, missing int) {
	byRTP := map[uint32]PubWrite{}
	votes := map[uint32]int{}
	for _, w := range writes {
		byRTP[w.RTP] = w
	}
	for _, u := range units {
		i, _ := slices.BinarySearchFunc(writes, u.In, func(w PubWrite, t time.Time) int { return w.At.Compare(t) })
		if i > 0 {
			votes[u.RTP-writes[i-1].RTP]++
		}
	}
	var offset uint32
	best := 0
	for o, n := range votes {
		if n > best {
			offset, best = o, n
		}
	}
	for _, u := range units {
		if w, ok := byRTP[u.RTP-offset]; ok && best > 0 {
			matched = append(matched, Matched{CapUnit: u, From: w})
		} else {
			missing++
		}
	}
	return matched, missing
}
