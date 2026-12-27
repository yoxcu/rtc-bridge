package media

import (
	"fmt"
	"testing"
	"time"
)

var t0 = time.Unix(1000, 0)

func pkt(seq uint16) RTPPacket {
	return RTPPacket{Seq: seq, TS: uint32(seq) * 960, Payload: []byte{byte(seq), byte(seq >> 8)}}
}

// seqs renders released packets as "seq" or "seq(lost k)" for compact comparisons.
func seqs(out []Ordered) string {
	s := ""
	for i, o := range out {
		if i > 0 {
			s += " "
		}
		s += fmt.Sprint(o.Seq)
		if o.Lost > 0 {
			s += fmt.Sprintf("(lost %d)", o.Lost)
		}
		if o.Payload[0] != byte(o.Seq) || o.Payload[1] != byte(o.Seq>>8) {
			s += "(bad payload)"
		}
	}
	return s
}

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func TestReorder(t *testing.T) {
	type step struct {
		push   int // seq, or -1 for Expire
		ms     int
		want   string
		holdMs int // Deadline - latency, or -1 for none
	}
	for _, c := range []struct {
		name  string
		steps []step
		stats ReorderStats
	}{
		{"in order", []step{
			{10, 0, "10", -1}, {11, 20, "11", -1}, {12, 40, "12", -1},
		}, ReorderStats{}},
		{"swap", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {2, 25, "2 3", -1}, {4, 40, "4", -1},
		}, ReorderStats{Filled: 1, MaxHold: 5 * time.Millisecond}},
		{"loss then expire", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {4, 40, "", 20},
			{-1, 79, "", 20}, {-1, 80, "3(lost 1) 4", -1}, {5, 81, "5", -1},
		}, ReorderStats{MaxHold: 60 * time.Millisecond}},
		{"expire releases everything before the expired packet", []step{
			{1, 0, "1", -1}, {4, 20, "", 20}, {3, 50, "", 20},
			{-1, 80, "3(lost 1) 4", -1},
		}, ReorderStats{Filled: 1, MaxHold: 60 * time.Millisecond}},
		{"two holes filled, the farther first", []step{
			{1, 0, "1", -1}, {3, 10, "", 10}, {5, 20, "", 10}, {4, 30, "", 10}, {2, 40, "2 3 4 5", -1},
		}, ReorderStats{Filled: 2, MaxHold: 30 * time.Millisecond}},
		{"expire stops at the next hole", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {6, 50, "", 20},
			{-1, 80, "3(lost 1)", 50}, {-1, 110, "6(lost 2)", -1},
		}, ReorderStats{MaxHold: 60 * time.Millisecond}},
		{"late after expire", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {-1, 80, "3(lost 1)", -1}, {2, 90, "", -1}, {4, 100, "4", -1},
		}, ReorderStats{Late: 1, MaxHold: 60 * time.Millisecond}},
		{"dup during a hole", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {3, 30, "", 20}, {1, 35, "", 20},
			{2, 40, "2 3", -1}, {3, 45, "", -1}, {2, 50, "", -1}, {4, 60, "4", -1},
		}, ReorderStats{Dup: 4, Filled: 1, MaxHold: 20 * time.Millisecond}},
		{"seq wrap", []step{
			{65534, 0, "65534", -1}, {0, 20, "", 20}, {65535, 25, "65535 0", -1}, {2, 40, "", 40},
			{-1, 100, "2(lost 1)", -1}, {3, 101, "3", -1},
		}, ReorderStats{Filled: 1, MaxHold: 60 * time.Millisecond}},
		{"loss burst beyond the window flushes and counts the loss", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {5, 25, "", 20}, {70, 30, "3(lost 1) 5(lost 1) 70(lost 64)", -1}, {71, 40, "71", -1},
		}, ReorderStats{MaxHold: 10 * time.Millisecond}},
		{"huge jump flushes and resyncs", []step{
			{1, 0, "1", -1}, {3, 20, "", 20}, {5000, 30, "3(lost 1) 5000", -1}, {5001, 40, "5001", -1},
		}, ReorderStats{Resyncs: 1, MaxHold: 10 * time.Millisecond}},
		{"one stray old packet is late, a restarted sequence resyncs", []step{
			{1000, 0, "1000", -1}, {100, 10, "", -1}, {1001, 20, "1001", -1},
			{5, 30, "", -1}, {6, 40, "", -1}, {7, 50, "7", -1}, {8, 60, "8", -1},
		}, ReorderStats{Late: 3, Resyncs: 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := NewReorder(60*time.Millisecond, 64)
			for i, s := range c.steps {
				var out []Ordered
				if s.push < 0 {
					out = r.Expire(at(s.ms))
				} else {
					out = r.Push(pkt(uint16(s.push)), at(s.ms))
				}
				if got := seqs(out); got != s.want {
					t.Fatalf("step %d (%d at %d ms): released %q, want %q", i, s.push, s.ms, got, s.want)
				}
				dl, ok := r.Deadline()
				if s.holdMs < 0 && ok {
					t.Fatalf("step %d: deadline %v with nothing held", i, dl.Sub(t0))
				}
				if s.holdMs >= 0 && (!ok || !dl.Equal(at(s.holdMs+60))) {
					t.Fatalf("step %d: deadline %v %v, want %d ms", i, dl.Sub(t0), ok, s.holdMs+60)
				}
			}
			if got := r.Take(); got != c.stats {
				t.Errorf("stats %+v, want %+v", got, c.stats)
			}
			if got := r.Take(); got != (ReorderStats{}) {
				t.Errorf("stats after Take %+v", got)
			}
		})
	}
}

// TestReorderLongRun drives a realistic stream across a seq wrap: every released
// packet must follow the previous one by exactly its Lost, with its own payload.
func TestReorderLongRun(t *testing.T) {
	r := NewReorder(60*time.Millisecond, 64)
	var got []Ordered
	// 70000 packets across a seq wrap with every 7th pair swapped and every 50th lost.
	for i := 0; i < 70000; i++ {
		seq := i
		switch i % 7 {
		case 3:
			seq = i + 1
		case 4:
			seq = i - 1
		}
		if seq%50 == 0 {
			continue
		}
		now := at(i * 20)
		got = append(got, r.Expire(now)...)
		got = append(got, r.Push(pkt(uint16(seq)), now)...)
	}
	lost, next := 0, uint16(1)
	for _, o := range got {
		if o.Seq != next+uint16(o.Lost) {
			t.Fatalf("seq %d after %d with lost %d", o.Seq, next-1, o.Lost)
		}
		if o.Payload[0] != byte(o.Seq) {
			t.Fatalf("seq %d payload corrupted", o.Seq)
		}
		lost += o.Lost
		next = o.Seq + 1
	}
	if st := r.Take(); st.Late != 0 || st.Dup != 0 || st.Resyncs != 0 || lost != 1399 {
		t.Fatalf("stats %+v lost %d", st, lost)
	}
}

// The window is the caller's (m7-plan D36): a hole with 100 packets behind it, filled
// 150 ms later, is filled in a 512-slot window (a camera's key frame burst) and given up
// in the audio window of 64, where the 64th packet ahead flushes it.
func TestReorderWindow(t *testing.T) {
	for _, c := range []struct{ window, lost, filled, late int }{{512, 0, 1, 0}, {64, 1, 0, 1}} {
		r := NewReorder(300*time.Millisecond, c.window)
		var got []Ordered
		got = append(got, r.Push(pkt(1), at(0))...)
		for seq := 3; seq <= 102; seq++ {
			got = append(got, r.Push(pkt(uint16(seq)), at(seq/20))...)
		}
		got = append(got, r.Push(pkt(2), at(150))...)
		lost := 0
		for i, o := range got {
			if i > 0 && o.Seq != got[i-1].Seq+1+uint16(o.Lost) {
				t.Fatalf("window %d: %s out of order", c.window, seqs(got))
			}
			lost += o.Lost
		}
		st := r.Take()
		if lost != c.lost || len(got)+lost != 102 || st.Filled != c.filled || st.Late != c.late {
			t.Fatalf("window %d: %d released, %d lost, stats %+v; want %d lost, %d filled, %d late",
				c.window, len(got), lost, st, c.lost, c.filled, c.late)
		}
	}
	for _, w := range []int{0, 48, 1 << 15} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("window %d accepted", w)
				}
			}()
			NewReorder(time.Millisecond, w)
		}()
	}
}

// Release gives the holes before a held packet up at once; the packets without a payload
// before it go out with it, and what is in order after it.
func TestReorderRelease(t *testing.T) {
	r := NewReorder(60*time.Millisecond, 64)
	empty := func(seq uint16) RTPPacket { return RTPPacket{Seq: seq} }
	r.Push(pkt(65533), at(0))
	if _, ok := r.FirstHeld(); ok {
		t.Error("a packet held in order")
	}
	r.Push(empty(65535), at(1))
	if _, ok := r.FirstHeld(); ok {
		t.Error("a packet without a payload")
	}
	r.Push(pkt(1), at(2))
	r.Push(pkt(2), at(3))
	r.Push(pkt(4), at(4))
	p, ok := r.FirstHeld()
	if !ok || p.Seq != 1 {
		t.Fatalf("%+v, %v", p, ok)
	}
	if got := seqs(r.Release(9, at(5))); got != "" {
		t.Errorf("a packet not held: %s", got)
	}
	var got []string
	for _, o := range r.Release(p.Seq, at(5)) {
		got = append(got, fmt.Sprintf("%d(lost %d)", o.Seq, o.Lost))
	}
	if fmt.Sprint(got) != "[65535(lost 1) 1(lost 1) 2(lost 0)]" {
		t.Errorf("released %v", got)
	}
	if got := seqs(r.Push(pkt(3), at(6))); got != "3 4" {
		t.Errorf("then %s", got)
	}
}
