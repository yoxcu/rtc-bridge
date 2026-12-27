package main

import (
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// -dial-group finds its group by the exact subject; an unknown or ambiguous subject is
// refused, and the refusal names neither the subject nor a group.
func TestGroupBySubject(t *testing.T) {
	group := func(jid types.JID, name string) *types.GroupInfo {
		return &types.GroupInfo{JID: jid, GroupName: types.GroupName{Name: name}}
	}
	groups := []*types.GroupInfo{group(watchGroup, "wrb-m8-a"), group(watchNew, "wrb-m8-b"), nil,
		group(types.NewJID("120363000000000002", types.GroupServer), "twice"),
		group(types.NewJID("120363000000000003", types.GroupServer), "twice")}
	if got, err := groupBySubject(groups, "wrb-m8-b"); err != nil || got != watchNew {
		t.Errorf("wrb-m8-b: %v, %v", got, err)
	}
	for subject, want := range map[string]string{
		"wrb-m8":   "none of the 5 groups this account is in has that subject",
		"WRB-M8-A": "none of the 5 groups",
		"twice":    "2 groups this account is in have that subject",
	} {
		_, err := groupBySubject(groups, subject)
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), subject) ||
			strings.Contains(err.Error(), "@g.us") {
			t.Errorf("%q: %v, want %q", subject, err, want)
		}
	}
}

// -dial-group places a voice call of its own: with -dial, -from, -answer-delay or
// -video it is refused, as with -watch, before the session is opened.
func TestWATestDialGroupUsage(t *testing.T) {
	for _, args := range []string{
		"-dial-group wrb-m8-b -dial +4917312345678",
		"-dial-group wrb-m8-b -from +4917312345678",
		"-dial-group wrb-m8-b -answer-delay 8s",
		"-dial-group wrb-m8-b -video",
		"-watch -dial-group wrb-m8-b",
	} {
		code, text := stderrOf(t, func() int { return runWATest(strings.Fields(args)) })
		if code != 2 || !strings.Contains(text, "-dial-group") {
			t.Errorf("%s: exit %d, %q", args, code, text)
		}
	}
}

// The group lines: the roster's counts, each inbound gap over
// 2 s with the members' devices connected when it began, the rejects and terminates of
// our call only, by its call ID, also those that came before the dial returned (senders
// by LogJID). Nothing names a number.
func TestGroupWatchVerdict(t *testing.T) {
	cli := watchClient(t)
	w := watchGroupCall(wa.Observe(cli, zerolog.Nop()), true)
	defer w.close()
	meta := func(call string, from types.JID) types.BasicCallMeta {
		return types.BasicCallMeta{From: from, CallCreator: watchLID, CallID: call}
	}
	member := types.NewADJID(watchPN.User, 0, 2)
	cli.DangerousInternals().DispatchEvent(&events.CallReject{BasicCallMeta: meta("C1", member),
		Data: &waBinary.Node{Tag: "reject", Attrs: waBinary.Attrs{"reason": "busy"}}})
	w.ours("C1")
	cli.DangerousInternals().DispatchEvent(&events.CallReject{BasicCallMeta: meta("C2", member)}) // not our call
	cli.DangerousInternals().DispatchEvent(&events.CallTerminate{BasicCallMeta: meta("C1", watchLID),
		Reason: "group_call_ended by " + watchLID.String()}) // a reason's LID stays as LogJID names it

	st, end := &probe.CallStats{Answered: t0}, t0
	for i := range 22 { // 5 s of audio, 12 s without, 5 s of audio
		end = end.Add(time.Second)
		var rx media.RingStats
		if i < 5 || i >= 17 {
			rx.In = media.SampleRate
		}
		st.Add(end, rx, media.RingStats{})
	}
	w.tick(t0.Add(time.Second), wa.Roster{Connected: 1})
	w.tick(t0.Add(3*time.Second), wa.Roster{Connected: 2})
	w.tick(t0.Add(4*time.Second), wa.Roster{Connected: 2})
	v := w.verdict(st, wa.Roster{Snapshots: 4, Transaction: 9, States: "connected:2", Connected: 2, MaxConnected: 2}, end)
	for name, want := range map[string]string{
		"group roster":          "4 snapshots, the last (transaction 9) connected:2; members' devices connected 2, at most 2",
		"inbound gaps over 2 s": "12 s at +5 s (2 devices connected)",
		"rejects and terminates": "reject from pn-" + logid.Hash(watchPN.User) + ":2@s.whatsapp.net (busy); terminate from " +
			watchLID.String() + " (group_call_ended by " + watchLID.String() + ")",
	} {
		if c := find(v, name); !c.Info || !strings.HasPrefix(c.What, want) {
			t.Errorf("%s: %q, want %q", name, c.What, want)
		}
	}
	if !v.OK() {
		t.Error("the group lines failed the verdict")
	}

	// A 1:1 call (one other member, D51) that stayed one: no roster, no
	// devices per gap (the M1 checks have its gaps).
	one := &groupWatch{}
	v = one.verdict(st, wa.Roster{}, end)
	if c := find(v, "group roster"); c.What != "none: the call stayed a 1:1 call" {
		t.Errorf("1:1 roster %q", c.What)
	}
	for _, c := range v {
		if c.Name == "inbound gaps over 2 s" {
			t.Errorf("1:1 line %s: %q", c.Name, c.What)
		}
	}
	if c := find(v, "rejects and terminates"); c.What != "none" {
		t.Errorf("1:1 signalling %q", c.What)
	}
	var b strings.Builder
	v.Print(&b, dialGroupTitle, "")
	if strings.Contains(b.String(), watchPN.User) {
		t.Errorf("a number in:\n%s", b.String())
	}
}

// ringLeg is a ringingLeg nobody answers; the first Hangup ends it with its reason.
type ringLeg struct {
	accepted, done chan struct{}
	once           sync.Once
	mu             sync.Mutex
	reason         string
}

func newRingLeg(t *testing.T) *ringLeg {
	l := &ringLeg{accepted: make(chan struct{}), done: make(chan struct{})}
	stop := time.AfterFunc(5*time.Second, func() { l.Hangup("test watchdog") }) // a wait without its end
	t.Cleanup(func() { stop.Stop() })
	return l
}

func (l *ringLeg) Accepted() <-chan struct{} { return l.accepted }
func (l *ringLeg) Done() <-chan struct{}     { return l.done }
func (l *ringLeg) Hangup(reason string) {
	l.once.Do(func() {
		l.mu.Lock()
		l.reason = reason
		l.mu.Unlock()
		close(l.done)
	})
}
func (l *ringLeg) Refused() bool { return false }
func (l *ringLeg) EndReason() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reason
}
func (l *ringLeg) Stats() (rx, tx media.RingStats) { return }

// A group call every member declines rings on in meowcaller (D53): -dial-group hangs
// up after its ring bound and says so; the unanswered block carries the group lines.
// Without a bound (-dial) the wait ends only with the call.
func TestAwaitAcceptRingTimeout(t *testing.T) {
	leg := newRingLeg(t)
	var code int
	var ok bool
	out := stdoutOf(t, func() {
		_, code, ok = awaitAccept(context.Background(), leg, time.Now(), 20*time.Millisecond, nil, dialGroupTitle, "",
			func() probe.Verdict {
				return probe.Verdict{{Info: true, Name: "rejects and terminates", What: "reject from x"}}
			})
	})
	if r := leg.EndReason(); ok || code != 0 || r != "ring timeout: not answered within 20ms" {
		t.Fatalf("ok %v, code %d, reason %q", ok, code, r)
	}
	for _, want := range []string{"not answered", "ring timeout: not answered within 20ms", "reject from x"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in:\n%s", want, out)
		}
	}

	leg = newRingLeg(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	stdoutOf(t, func() { awaitAccept(ctx, leg, time.Now(), 0, nil, "", "", nil) })
	if r := leg.EndReason(); r != "interrupted" {
		t.Errorf("without a bound: %q", r)
	}
}

// stdoutOf runs fn with os.Stdout captured (the verdict blocks).
func stdoutOf(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stdout
	os.Stdout = w
	text := make(chan string)
	go func() {
		b, _ := io.ReadAll(r)
		text <- string(b)
	}()
	fn()
	os.Stdout = saved
	w.Close()
	return <-text
}
