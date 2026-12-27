package probe

import (
	"errors"
	"testing"
	"time"
)

// TestRingCheck covers RingCheck's four branches with rtc-bridge run's texts.
func TestRingCheck(t *testing.T) {
	t0 := time.Unix(1000, 0)
	const name = "rang the room"
	for _, c := range []struct {
		desc      string
		rang      time.Time
		ringErr   error
		firstJoin time.Time
		want      Check
	}{
		{"rang in time", t0.Add(1500 * time.Millisecond), nil, time.Time{},
			Check{Pass: true, Name: name, What: "1.5 s after the offer (need ≤ 5 s)"}},
		{"rang at the limit", t0.Add(MaxRingDelay), nil, time.Time{},
			Check{Pass: true, Name: name, What: "5.0 s after the offer (need ≤ 5 s)"}},
		{"rang late", t0.Add(6200 * time.Millisecond), nil, time.Time{},
			Check{Name: name, What: "6.2 s after the offer (need ≤ 5 s)"}},
		{"a ring beats an error and a joiner", t0.Add(time.Second), errors.New("x"), t0.Add(2 * time.Second),
			Check{Pass: true, Name: name, What: "1.0 s after the offer (need ≤ 5 s)"}},
		{"ring error", time.Time{}, errors.New("send ring: M_FORBIDDEN"), t0.Add(time.Second),
			Check{Name: name, What: "no ring sent: send ring: M_FORBIDDEN"}},
		{"someone already in", time.Time{}, nil, t0.Add(time.Second),
			Check{Info: true, Name: name, What: "no ring: someone was already in the call"}},
		{"ended first", time.Time{}, nil, time.Time{},
			Check{Info: true, Name: name, What: "no ring: the call ended before it"}},
	} {
		if got := RingCheck(c.rang, c.ringErr, c.firstJoin, t0, "the offer"); got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.desc, got, c.want)
		}
	}
	if got := RingCheck(t0.Add(time.Second), nil, time.Time{}, t0, "the command"); got.What != "1.0 s after the command (need ≤ 5 s)" {
		t.Errorf("trigger: %q", got.What)
	}
}

// TestJoinCheck covers JoinCheck at and over MaxAnswerDelay.
func TestJoinCheck(t *testing.T) {
	const name = "answered after the first joiner"
	for _, c := range []struct {
		d    time.Duration
		want Check
	}{
		{300 * time.Millisecond, Check{Pass: true, Name: name, What: "0.3 s after the first membership (need ≤ 2 s)"}},
		{2 * time.Second, Check{Pass: true, Name: name, What: "2.0 s after the first membership (need ≤ 2 s)"}},
		{2100 * time.Millisecond, Check{Name: name, What: "2.1 s after the first membership (need ≤ 2 s)"}},
	} {
		if got := JoinCheck(name, c.d); got != c.want {
			t.Errorf("%v: got %+v, want %+v", c.d, got, c.want)
		}
	}
}
