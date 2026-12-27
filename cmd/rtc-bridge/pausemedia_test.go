package main

import (
	"bytes"
	"io"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// pausedLeg records PauseMedia with the time since start.
type pausedLeg struct {
	start       time.Time
	ready, done chan struct{}
	calls       []string
}

func (l *pausedLeg) Ready() <-chan struct{} { return l.ready }
func (l *pausedLeg) Done() <-chan struct{}  { return l.done }
func (l *pausedLeg) EndReason() string      { return "hangup by peer" }
func (l *pausedLeg) PauseMedia(p bool) {
	s := "resume "
	if p {
		s = "pause "
	}
	l.calls = append(l.calls, s+time.Since(l.start).String())
}

// The pauses in turn, 15 s of beeps around each, a line for each step, and where in it the
// call ended; the phone's silence counts from the resume.
func TestPauseMedia(t *testing.T) {
	for _, tc := range []struct {
		name  string
		end   time.Duration
		calls []string
		lines []string
	}{
		{"to the end", 90 * time.Second, []string{"pause 17s", "resume 27s", "pause 42s", "resume 1m7s"}, []string{
			"the call is up: 15s of beeps first",
			"PAUSED for 10s (1 of 2): the phone gets nothing", "RESUMED after 10s: beeps again",
			"PAUSED for 25s (2 of 2): the phone gets nothing", "RESUMED after 25s: beeps again",
			"the call ended 23.0 s into the beeps after the 25s pause: hangup by peer"}},
		{"in a pause", 60 * time.Second, []string{"pause 17s", "resume 27s", "pause 42s"}, []string{
			"the call is up: 15s of beeps first",
			"PAUSED for 10s (1 of 2): the phone gets nothing", "RESUMED after 10s: beeps again",
			"PAUSED for 25s (2 of 2): the phone gets nothing",
			"the call ended 18.0 s into the 25s pause: hangup by peer"}},
		{"before the media", time.Second, nil, []string{
			"the call ended 1.0 s into the wait for its media: hangup by peer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var out bytes.Buffer
				p, err := parsePauses("10s, 25s", &out)
				if err != nil {
					t.Fatal(err)
				}
				l := &pausedLeg{start: time.Now(), ready: make(chan struct{}), done: make(chan struct{})}
				time.AfterFunc(2*time.Second, func() { close(l.ready) })
				time.AfterFunc(tc.end, func() { close(l.done) })
				time.AfterFunc(20*time.Second, func() {
					if _, ok := p.silentSince(l.start); ok && tc.end > 20*time.Second {
						t.Error("silence counts during a pause")
					}
				})
				time.AfterFunc(30*time.Second, func() {
					since, ok := p.silentSince(l.start)
					if tc.end > 30*time.Second && (!ok || since.Sub(l.start) != 27*time.Second) {
						t.Errorf("after the resume silence counts %v from %v, want from it", ok, since.Sub(l.start))
					}
				})
				p.run(l)
				time.Sleep(30 * time.Second)
				if !slices.Equal(l.calls, tc.calls) {
					t.Errorf("calls %q, want %q", l.calls, tc.calls)
				}
				lines := strings.Split(strings.TrimSpace(regexp.MustCompile(`(?m)^pause-media [0-9:.]+ `).ReplaceAllString(out.String(), "")), "\n")
				if !slices.Equal(lines, tc.lines) {
					t.Errorf("lines\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(tc.lines, "\n"))
				}
			})
		})
	}
}

func TestPauseMediaUsage(t *testing.T) {
	for _, s := range []string{"10", "10s,", "-5s", "0s", "ten"} {
		if _, err := parsePauses(s, io.Discard); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
	p, err := parsePauses("10s,25s,40s", io.Discard)
	if err != nil || p.length() != 150*time.Second {
		t.Fatalf("length %v (%v), want 2m30s", p.length(), err)
	}
	if code := runWATest([]string{"-dial", "+4915112345678", "-pause-media", "nope"}); code != 2 {
		t.Errorf("a bad list: exit %d", code)
	}
	if code := runWATest([]string{"-dial", "+4915112345678", "-pause-media", "40s", "-max-duration", "1m"}); code != 2 {
		t.Errorf("a duration too short for the pauses: exit %d", code)
	}
}
