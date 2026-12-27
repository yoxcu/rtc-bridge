package media

import (
	"math/rand/v2"
	"sort"
	"testing"
	"time"
)

// jitterCase is a phone's audio over a network: 60 ms packets, each late by delay(i) ms
// (negative = lost), into Reorder, OpusStream and Ring as in pkg/sig, pulled every 20 ms.
type jitterCase struct {
	packets int
	delay   func(i int) int
	paused  func(i int) bool // the talker is quiet: only every seventh packet goes out (DTX)
}

type heard struct {
	breaks int           // times the sound broke off in the middle of speech
	first  time.Duration // from the first packet's departure to the first sample read
	stats  RingStats
}

// breakCounter counts the breaks in front of a ring, and hides Continue from it unless
// adapt: the ring as it was before it adapted.
type breakCounter struct {
	*Ring
	adapt, dry bool // dry: the sound broke off, and nothing was written since
	breaks     int
}

func (b *breakCounter) WritePCM(src []float32) {
	b.dry = false
	b.Ring.WritePCM(src)
}

func (b *breakCounter) Continue() {
	if b.dry {
		b.breaks++
		b.dry = false
	}
	if b.adapt {
		b.Ring.Continue()
	}
}

func (c jitterCase) run(t *testing.T, adapt bool) heard {
	t.Helper()
	enc, err := NewOpusEncoderFrame(32000, 60*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	type arrival struct {
		at int
		p  RTPPacket
	}
	var in []arrival
	seq := uint16(0)
	for i := range c.packets {
		out := make([]byte, MaxOpusBytes)
		n, err := enc.Encode(sine(960, i*960, 440, 0.3), out)
		if err != nil {
			t.Fatal(err)
		}
		if c.paused != nil && c.paused(i) && i%7 != 0 {
			continue
		}
		seq++
		if d := c.delay(i); d >= 0 {
			in = append(in, arrival{i*60 + d, RTPPacket{Seq: seq, TS: uint32(i) * 2880, Payload: out[:n]}})
		}
	}
	sort.SliceStable(in, func(a, b int) bool { return in[a].at < in[b].at })

	ring := NewRing(Samples(RingPrefill), Samples(RingMax))
	dst := &breakCounter{Ring: ring, adapt: adapt}
	s, err := NewOpusStream(dst)
	if err != nil {
		t.Fatal(err)
	}
	r := NewReorder(60*time.Millisecond, 64)
	write := func(out []Ordered) {
		for _, o := range out {
			s.Write(o)
		}
	}
	var h heard
	base, buf, started, playing := time.Unix(0, 0), make([]float32, FrameSamples), false, false
	for ms, end := 0, c.packets*60; ms < end; ms++ {
		now := base.Add(time.Duration(ms) * time.Millisecond)
		if dl, ok := r.Deadline(); ok && !dl.After(now) {
			write(r.Expire(now))
		}
		for len(in) > 0 && in[0].at <= ms {
			write(r.Push(in[0].p, now))
			in = in[1:]
		}
		if ms%20 != 7 {
			continue
		}
		ok := ring.ReadPCM(buf)
		if ok && !started {
			started, h.first = true, time.Duration(ms)*time.Millisecond
		}
		dst.dry = dst.dry || playing && !ok
		playing = ok
	}
	h.breaks, h.stats = dst.breaks, ring.Take()
	return h
}

// lateBy is n packets' random delays below limit ms.
func lateBy(n, limit int) func(int) int {
	rnd := rand.New(rand.NewPCG(1, 2))
	d := make([]int, n)
	for i := range d {
		d[i] = rnd.IntN(limit)
	}
	return func(i int) int { return d[i] }
}

// speech is 1.5 s of talk after 0.9 s of pause, over and over.
func speech(i int) bool { return i%40 < 15 }

// Every pause takes a ring's level back to its prefill, so with a fixed one jitter beyond
// it broke the sound off again in each phrase. The adapted ring waits longer after the
// first breaks. Nothing changes on a good network, and a pause is not late audio.
func TestRingAdaptsToLateAudio(t *testing.T) {
	const n = 1600                        // 96 s
	stall := func(ms int) func(int) int { // every 1.7 s nothing arrives for ms, then all at once
		return func(i int) int {
			if m := (i*60 + 400) % 1700; m < ms {
				return ms - m
			}
			return 5
		}
	}
	for _, tc := range []struct {
		name           string
		c              jitterCase
		fixed, adapted int // at least and at most this many breaks
	}{
		{"good network", jitterCase{n, lateBy(n, 30), nil}, 0, 0},
		{"good network, speech", jitterCase{n, lateBy(n, 30), speech}, 0, 0},
		{"200 ms of jitter, speech", jitterCase{n, lateBy(n, 200), speech}, 20, 8},
		{"stalls of 200 ms, speech", jitterCase{n, stall(200), speech}, 30, 8},
		{"every 11th packet lost, speech", jitterCase{n, func(i int) int {
			if i%11 == 5 {
				return -1
			}
			return 5
		}, speech}, 25, 8},
		{"stalls of 300 ms", jitterCase{n, stall(300), nil}, 40, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixed, adapted := tc.c.run(t, false), tc.c.run(t, true)
			t.Logf("fixed %+v, adapted %+v", fixed, adapted)
			if fixed.breaks < tc.fixed {
				t.Errorf("only %d breaks with the fixed ring: the case shows nothing", fixed.breaks)
			}
			if adapted.breaks > tc.adapted {
				t.Errorf("%d breaks, want at most %d", adapted.breaks, tc.adapted)
			}
			if adapted.first != fixed.first {
				t.Errorf("the sound starts at %v, before %v", adapted.first, fixed.first)
			}
			if tc.fixed == 0 && adapted != fixed {
				t.Error("not the same on a good network")
			}
		})
	}

	// 6 s of jitter, then minutes without: the extra wait is taken back.
	early := lateBy(100, 200)
	h := jitterCase{4000, func(i int) int {
		if i < 100 {
			return early(i)
		}
		return 5
	}, speech}.run(t, true)
	if h.stats.Extra != 0 || h.stats.Late == 0 {
		t.Errorf("after the jitter: %+v", h.stats)
	}
}
