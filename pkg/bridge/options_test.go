package bridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The bridge bot, a service member of the portal: its call.member is a pulse or stale.
const (
	bot    = id.UserID("@whatsappbot:hs")
	botKey = "_@whatsappbot:hs_WABOT_m.call"
)

// logBuf collects a call's JSON log lines.
type logBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// line returns the fields of the first line with message msg, or nil.
func (b *logBuf) line(msg string) map[string]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	for l := range strings.SplitSeq(b.buf.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["message"] == msg {
			return m
		}
	}
	return nil
}

// lines returns the fields of every line with message msg, oldest first.
func (b *logBuf) lines(msg string) []map[string]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for l := range strings.SplitSeq(b.buf.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["message"] == msg {
			out = append(out, m)
		}
	}
	return out
}

func (b *logBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// logged is options() with the log going to the returned buffer.
func logged() (CallOptions, *logBuf) {
	o, b := options(), &logBuf{}
	o.Log = zerolog.New(b)
	return o, b
}

// Without the start notice only the end notice is posted, in both directions.
func TestNoStartNotice(t *testing.T) {
	o := options()
	o.NoStartNotice, o.RingTimeout = true, 50*time.Millisecond
	r := newRun().start(o)
	check(t, r.wait(t), Missed, "nobody joined")
	if got := r.room.posted(); !slices.Equal(got, []string{"Missed WhatsApp call from Alice (+491)"}) {
		t.Errorf("inbound notices = %q", got)
	}

	r = newRun().dialOut(o, nil, nil)
	check(t, r.wait(t), CallerGone, "nobody joined")
	if got := r.room.posted(); !slices.Equal(got, []string{"Call to Alice (+491) cancelled"}) {
		t.Errorf("outbound notices = %q", got)
	}
}

// NoRing: a caller who already left at the join is gone, nothing is rung or dialled; one
// still in the call is dialled at once, as without NoRing.
func TestOutboundNoRing(t *testing.T) {
	o := options()
	o.NoRing = true
	r := newRun()
	r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1}} // left again
	out := r.dialOut(o, nil, nil).wait(t)

	check(t, out, CallerGone, "nobody in the Matrix call")
	if len(r.call.rang) != 0 || r.dialled() != 0 || !out.Rang.IsZero() || out.RingErr != nil {
		t.Errorf("rang or dialled: %d dials, outcome %+v", r.dialled(), out)
	}
	checkCalls(t, "matrix setup", r.call.setup()) // not even the media
	checkCalls(t, "matrix", r.call.hungUp(), out.Reason)
	checkNotices(t, r, "Call to Alice (+491) cancelled")

	r = newRun()
	r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1, Active: true}}
	r.dialOut(o, nil, nil)
	waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	r.cancel()
	check(t, r.wait(t), Interrupted, "interrupted")
	if len(r.call.rang) != 0 {
		t.Error("rang with NoRing")
	}
}

// A service member (the bot) is no human in the call: its join neither answers nor
// dials, its leave ends nothing, its decline is not a decline, a stale membership at the
// snapshot does not count, and a human leaving while it is in the call ends the call.
func TestServiceMembers(t *testing.T) {
	t.Run("inbound", func(t *testing.T) {
		o := options()
		o.RingTimeout = 100 * time.Millisecond
		r := newRun()
		r.call.service = []id.UserID{bot}
		r.call.present = map[string]rtc.CallMember{botKey: {Sender: bot, Timestamp: 1, Active: true}} // stale
		r.start(o)
		r.rang(t) // rang: nobody is in the call
		r.events <- joined(bot, botKey)
		r.events <- decline(bot, notif)
		r.events <- left(bot, botKey)
		r.events <- leftRoom(bot, bot, time.Now().UnixMilli())
		out := r.wait(t)
		check(t, out, Missed, "nobody joined")
		checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
	})
	t.Run("outbound pulse", func(t *testing.T) {
		r := newRun()
		r.call.service = []id.UserID{bot}
		r.call.present = map[string]rtc.CallMember{botKey: {Sender: bot, Timestamp: 1, Active: true}}
		r.dialOut(options(), nil, nil)
		r.rang(t)
		r.events <- joined(bot, botKey) // not the first joiner
		time.Sleep(20 * time.Millisecond)
		if r.dialled() != 0 {
			t.Fatal("dialled for the bot")
		}
		r.events <- joined(alice, key1)
		waitFor(t, "dial", func() bool { return r.dialled() == 1 })
		r.accept(t)
		r.events <- joined(bot, botKey) // the pulse
		r.events <- left(bot, botKey)
		r.events <- joined(bot, botKey)
		time.Sleep(20 * time.Millisecond)
		if len(r.out) != 0 {
			t.Fatal("the bot's leave ended the call")
		}
		r.events <- left(alice, key1) // with the bot still in the call
		out := r.wait(t)
		check(t, out, Answered, "everyone left the Matrix call")
		checkCalls(t, "wa", r.wa.calls(), "play", "hangup everyone left the Matrix call")
	})
}

// OnAnswered runs once per bridged call, in both directions, and never for a call
// that was not bridged.
func TestOnAnswered(t *testing.T) {
	type counted struct {
		mu sync.Mutex
		n  int
	}
	count := func(o *CallOptions) *counted {
		c := &counted{}
		o.OnAnswered = func() { c.mu.Lock(); c.n++; c.mu.Unlock() }
		return c
	}
	get := func(c *counted) int { c.mu.Lock(); defer c.mu.Unlock(); return c.n }

	t.Run("inbound", func(t *testing.T) {
		o := options()
		n := count(&o)
		r := newRun().start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		r.events <- joined("@bob:hs", "_@bob:hs_DEV_m.call")
		waitFor(t, "OnAnswered", func() bool { return get(n) == 1 })
		r.wa.end("hangup")
		check(t, r.wait(t), Answered, "whatsapp: hangup")
		if get(n) != 1 {
			t.Errorf("OnAnswered ran %d times", get(n))
		}
	})
	t.Run("inbound present at join", func(t *testing.T) {
		o := options()
		n := count(&o)
		r := newRun()
		r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1, Active: true}}
		r.start(o)
		waitFor(t, "OnAnswered", func() bool { return get(n) == 1 })
		r.events <- left(alice, key1)
		check(t, r.wait(t), Answered, "everyone left")
		if get(n) != 1 {
			t.Errorf("OnAnswered ran %d times", get(n))
		}
	})
	t.Run("outbound", func(t *testing.T) {
		o := options()
		n := count(&o)
		r := ringing(t, o)
		time.Sleep(20 * time.Millisecond)
		if get(n) != 0 {
			t.Fatal("OnAnswered before the accept")
		}
		r.accept(t)
		waitFor(t, "OnAnswered", func() bool { return get(n) == 1 })
		r.wa.end("hung up by the peer")
		check(t, r.wait(t), Answered, "whatsapp: hung up by the peer")
		if get(n) != 1 {
			t.Errorf("OnAnswered ran %d times", get(n))
		}
	})
	for _, c := range []struct {
		name string
		run  func(o CallOptions) *run
		res  Result
	}{
		{"inbound declined", func(o CallOptions) *run {
			r := newRun().start(o)
			r.rang(t)
			r.events <- decline(alice, notif)
			return r
		}, Declined},
		{"inbound answer fails", func(o CallOptions) *run {
			r := newRun()
			r.wa.answerErr = errors.New("send accept")
			r.start(o)
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}, Failed},
		{"outbound rejected", func(o CallOptions) *run {
			r := ringing(t, o)
			r.wa.end("rejected")
			return r
		}, Declined},
		// Answered, but never bridged: the call is over (accept).
		{"outbound accept with the end", func(o CallOptions) *run {
			r := newRun()
			r.dialOut(o, nil, func() { close(r.wa.accepted); r.wa.end("rejected") })
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}, Answered},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := options()
			n := count(&o)
			r := c.run(o)
			if out := r.wait(t); out.Result != c.res {
				t.Fatalf("result %q, want %q", out.Result, c.res)
			}
			if get(n) != 0 {
				t.Errorf("OnAnswered ran %d times", get(n))
			}
		})
	}
}

// BeforeLeave runs once with the decided outcome, between the two hangups.
func TestBeforeLeave(t *testing.T) {
	dialled := func(r *run, o CallOptions) {
		r.dialOut(o, nil, nil)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	}
	for _, c := range []struct {
		name   string
		run    func(r *run, o CallOptions)
		res    Result
		waHung bool // whether the teardown hangs up WhatsApp
		mxHung bool // whether it hangs up a Matrix call (there is none after a failed join)
	}{
		{"outbound missed", func(r *run, o CallOptions) {
			o.Network.DialTimeout = 50 * time.Millisecond
			dialled(r, o)
		}, Missed, true, true},
		{"outbound declined", func(r *run, o CallOptions) {
			dialled(r, o)
			r.wa.end("rejected")
		}, Declined, false, true},
		{"outbound dial fails", func(r *run, o CallOptions) {
			r.dialOut(o, errors.New("no devices"), nil)
			r.rang(t)
			r.events <- joined(alice, key1)
		}, Failed, false, true},
		{"answered", func(r *run, o CallOptions) {
			r.start(o)
			r.rang(t)
			r.events <- joined(alice, key1)
			waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
			r.events <- left(alice, key1)
		}, Answered, true, true},
		{"setup failure", func(r *run, o CallOptions) {
			r.room.joinErr = errors.New("lk-jwt: HTTP 502")
			r.start(o)
		}, Failed, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRun()
			var mu sync.Mutex
			var seen []Outcome
			var waAtHook, mxAtHook []string
			o := options()
			o.BeforeLeave = func(out Outcome) bool {
				mu.Lock()
				defer mu.Unlock()
				seen = append(seen, out)
				waAtHook, mxAtHook = r.wa.calls(), r.call.hungUp()
				return false
			}
			c.run(r, o)
			out := r.wait(t)

			mu.Lock()
			defer mu.Unlock()
			if len(seen) != 1 || seen[0].Result != c.res || seen[0].Reason != out.Reason || seen[0].Ended.IsZero() {
				t.Fatalf("BeforeLeave got %+v, the call returned %+v", seen, out)
			}
			hungUp := func(calls []string) bool {
				return slices.ContainsFunc(calls, func(s string) bool { return strings.HasPrefix(s, "hangup") })
			}
			if hungUp(waAtHook) != c.waHung || len(mxAtHook) != 0 {
				t.Errorf("at BeforeLeave: wa %q (hung up: want %v), matrix %q (want none)", waAtHook, c.waHung, mxAtHook)
			}
			if got := hungUp(r.wa.calls()); got != c.waHung {
				t.Errorf("WhatsApp hung up: %v, want %v (calls %q)", got, c.waHung, r.wa.calls())
			}
			if got := len(r.call.hungUp()) == 1; got != c.mxHung {
				t.Errorf("Matrix hangups %q, want one: %v", r.call.hungUp(), c.mxHung)
			}
		})
	}
}

// A failed notice logs its kind and the error, never the text: it names the peer.
func TestNoticeFailureLogsKind(t *testing.T) {
	o, logs := logged()
	o.RingTimeout = 50 * time.Millisecond
	r := newRun()
	r.room.noticeErr = errors.New("M_LIMIT_EXCEEDED")
	check(t, r.start(o).wait(t), Missed, "nobody joined")

	var kinds []string
	for l := range strings.SplitSeq(logs.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["message"] == "posting the notice failed" {
			kinds = append(kinds, m["notice"].(string))
			if m["error"] != "M_LIMIT_EXCEEDED" {
				t.Errorf("error = %v", m["error"])
			}
		}
	}
	if !slices.Equal(kinds, []string{"start", "missed"}) {
		t.Errorf("notice kinds = %q, want start, missed", kinds)
	}
	if strings.Contains(logs.String(), "Alice") || strings.Contains(logs.String(), "+491") {
		t.Errorf("the log names the peer:\n%s", logs)
	}
}

// Each Matrix request of a call may be a ghost's, and the error of one without an answer names
// the ghost: no line, notice or outcome shows its number.
func TestMatrixErrorsMasked(t *testing.T) {
	const number = "4917300000001"
	refused := errors.New("Put \"https://hs/x?user_id=%40whatsapp_" + number + "%3Ahs\": connection refused")
	for _, c := range []struct {
		line string // which has the error
		set  func(r *run)
	}{
		{"posting the notice failed", func(r *run) { r.room.noticeErr = refused }},
		{"ringing the room failed", func(r *run) { r.call.ringErr = refused }},
		{"reading who is in the call failed; waiting for joins", func(r *run) { r.call.presentErr = refused }},
		{"", func(r *run) { r.room.joinErr = refused }},
		{"", func(r *run) { r.call.connectErr = refused }},
	} {
		for _, inbound := range []bool{true, false} {
			o, logs := logged()
			o.RingTimeout = 50 * time.Millisecond
			r := newRun()
			c.set(r)
			if inbound {
				r.start(o)
			} else {
				r.dialOut(o, nil, nil)
			}
			out := r.wait(t)
			var shown string
			if c.line != "" {
				shown, _ = logs.line(c.line)["error"].(string)
			} else if shown = out.Reason; out.Result != Failed || !errors.Is(out.Err, refused) {
				t.Errorf("a failed join: %+v", out)
			}
			if !strings.Contains(shown, "whatsapp_pn-") {
				t.Errorf("%q: the error %q, want the masked one", c.line, shown)
			}
			if all := fmt.Sprint(logs, r.room.posted(), out); strings.Contains(all, number) {
				t.Errorf("%q: the number in %s", c.line, all)
			}
		}
	}
}

// Each end notice has its kind. Answered elsewhere is the leg's EndReason, whatever
// the result says.
func TestEndNoticeKinds(t *testing.T) {
	in := &inbound{callState: &callState{o: options()}}
	out := &outbound{callState: &callState{o: options()}}
	for _, c := range []struct {
		dir      direction
		st       *callState
		res      Result
		reason   string // the inbound leg's EndReason
		answered bool
		want     string
	}{
		{in, in.callState, Answered, "", true, "end_answered"},
		{in, in.callState, Declined, "", false, "declined"},
		{in, in.callState, Failed, "", false, "failed"},
		{in, in.callState, Missed, "", false, "missed"},
		{in, in.callState, CallerGone, "timeout", false, "missed"},
		{in, in.callState, CallerGone, AnsweredElsewhere, false, "answered_elsewhere"},
		{in, in.callState, Answered, AnsweredElsewhere, true, "answered_elsewhere"}, // before our accept went out
		{out, out.callState, Answered, "", true, "end_answered"},
		{out, out.callState, Declined, "", false, "declined"},
		{out, out.callState, Missed, "", false, "missed"},
		{out, out.callState, Failed, "", false, "failed"},
		{out, out.callState, CallerGone, "", false, "cancelled"},
		{out, out.callState, Interrupted, "", false, "cancelled"},
	} {
		c.st.out = Outcome{Result: c.res, Reason: c.reason}
		w := newFakeWA()
		if c.reason != "" {
			w.end(c.reason)
		}
		in.leg = w
		if c.answered {
			c.st.out.Answered, c.st.out.Ended = time.Now(), time.Now()
		}
		if kind, _ := c.dir.endNotice(); kind != c.want {
			t.Errorf("%T %s: kind %q, want %q", c.dir, c.res, kind, c.want)
		}
	}
}

// The call over line carries the latencies of the steps that happened and the run's
// totals.
func TestCallOverLine(t *testing.T) {
	stats := MatrixStats{LK: lk.Stats{Tracks: []lk.TrackStats{{StreamStats: media.StreamStats{Packets: 50, Lost: 2}},
		{StreamStats: media.StreamStats{Packets: 10, Lost: 1}}}},
		Membership: rtc.MembershipStats{Restarts: 3, RestartErrors: 1, Rejoins: 1}}
	num := func(t *testing.T, line map[string]any, key string) float64 {
		t.Helper()
		v, ok := line[key].(float64)
		if !ok {
			t.Fatalf("%s missing: %v", key, line)
		}
		return v
	}

	t.Run("outbound", func(t *testing.T) {
		o, logs := logged()
		r := newRun()
		r.call.stats = stats
		r.dialOut(o, nil, nil)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "dial", func() bool { return r.dialled() == 1 })
		time.Sleep(30 * time.Millisecond)
		r.accept(t)
		time.Sleep(30 * time.Millisecond)
		r.wa.end("hung up by the peer")
		check(t, r.wait(t), Answered, "whatsapp: hung up by the peer")

		line := logs.line("call over")
		if line == nil || line["result"] != "answered" || line["reason"] != "whatsapp: hung up by the peer" {
			t.Fatalf("call over = %v", line)
		}
		for _, key := range []string{"ring_to_join_s", "join_to_dial_s"} {
			num(t, line, key)
		}
		if d := num(t, line, "dial_to_accept_s"); d < 0.03 {
			t.Errorf("dial_to_accept_s = %v", d)
		}
		if d := num(t, line, "talk_s"); d < 0.03 {
			t.Errorf("talk_s = %v", d)
		}
		// One Stats interval: StatsEvery is an hour, so only the teardown's.
		if num(t, line, "lk_packets") != 60 || num(t, line, "lk_lost") != 3 || num(t, line, "keepalive_errors") != 1 ||
			num(t, line, "rejoins") != 1 || num(t, line, "wa_rx_max_gap_s") != 0 {
			t.Errorf("totals = %v", line)
		}
		if _, ok := line["join_to_answer_s"]; ok {
			t.Errorf("join_to_answer_s on an outbound call: %v", line)
		}
	})
	t.Run("inbound, watchdog", func(t *testing.T) {
		o, logs := logged()
		o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 60*time.Millisecond
		r := newRun().start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		check(t, r.wait(t), Answered, "watchdog")

		line := logs.line("call over")
		num(t, line, "ring_to_join_s")
		num(t, line, "join_to_answer_s")
		if gap := num(t, line, "wa_rx_max_gap_s"); gap < 0.06 {
			t.Errorf("wa_rx_max_gap_s = %v, want the watchdog's 60 ms at least", gap)
		}
		if _, ok := line["join_to_dial_s"]; ok {
			t.Errorf("join_to_dial_s on an inbound call: %v", line)
		}
	})
	t.Run("unanswered", func(t *testing.T) {
		o, logs := logged()
		o.RingTimeout = 50 * time.Millisecond
		check(t, newRun().start(o).wait(t), Missed, "nobody joined")
		line := logs.line("call over")
		for _, key := range []string{"ring_to_join_s", "join_to_answer_s", "talk_s", "wa_rx_max_gap_s"} {
			if _, ok := line[key]; ok {
				t.Errorf("%s on an unanswered call: %v", key, line)
			}
		}
		num(t, line, "lk_packets")
	})
}

// BeforeLeave's answer makes the end notice say that the call goes on.
func TestGoesOnNotice(t *testing.T) {
	r, o := newRun(), options()
	o.BeforeLeave = func(Outcome) bool { return true }
	r.start(o)
	r.rang(t)
	r.events <- joined(alice, key1)
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	r.events <- left(alice, key1)
	r.wait(t)
	checkNotices(t, r, "You left the WhatsApp call from Alice (+491) after 0:00. It is still running: join this room's call to get back in.")
}
