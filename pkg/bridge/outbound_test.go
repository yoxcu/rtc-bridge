package bridge

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// dialOut starts a RunOutbound whose Dialer returns r.wa, or dialErr (after onDial,
// if set, ran inside it).
func (r *run) dialOut(o CallOptions, dialErr error, onDial func()) *run {
	ctx := r.prepare(&o)
	r.notice = "Calling Alice (+491) on WhatsApp: join the call"
	dial := func(_ context.Context, video bool) (OutboundLeg, error) {
		r.mu.Lock()
		r.dials++
		r.videoDials = append(r.videoDials, video)
		r.mu.Unlock()
		if onDial != nil {
			onDial()
		}
		if dialErr != nil {
			return nil, dialErr
		}
		return r.leg(), nil
	}
	go func() { r.out <- RunOutbound(ctx, dial, r.room, r.events, o) }()
	return r
}

func (r *run) dialled() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dials
}

// ringing starts an outbound call, joins alice and waits for the dial.
func ringing(t *testing.T, o CallOptions) *run {
	t.Helper()
	r := newRun().dialOut(o, nil, nil)
	r.rang(t)
	r.events <- joined(alice, key1)
	waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	return r
}

// accept accepts on WhatsApp and waits for the Connect.
func (r *run) accept(t *testing.T) {
	t.Helper()
	close(r.wa.accepted)
	waitFor(t, "connect", func() bool { return slices.Contains(r.wa.calls(), "play") })
}

// matrixPlaying is what the Matrix call plays.
func (r *run) matrixPlaying() media.Source {
	r.call.mu.Lock()
	defer r.call.mu.Unlock()
	return r.call.playing
}

func TestOutboundAnswered(t *testing.T) {
	r := newRun().dialOut(options(), nil, nil)
	r.rang(t)
	if _, ok := r.matrixPlaying().(*media.Clip); !ok {
		t.Fatalf("Matrix call plays %T before the dial, want the ringback clip", r.matrixPlaying())
	}
	r.events <- joined(alice, key1)
	r.events <- joined("@bob:hs", "_@bob:hs_DEV_m.call") // a second joiner does not dial again
	waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	close(r.wa.ready)                 // media from the offer ack: not an answer
	r.events <- decline(alice, notif) // after the first join: ignored
	time.Sleep(20 * time.Millisecond)
	if len(r.wa.calls()) != 0 || len(r.out) != 0 {
		t.Fatalf("acted before the accept: wa calls %q", r.wa.calls())
	}
	r.accept(t)
	if got := r.matrixPlaying(); got != r.wa.out {
		t.Errorf("Matrix call plays %T %p after the accept, want the WhatsApp leg's AudioOut", got, got)
	}
	r.wa.mu.Lock()
	waSrc := r.wa.playing
	r.wa.mu.Unlock()
	if waSrc != r.call.out {
		t.Errorf("WhatsApp plays %T after the accept, want the Matrix call's AudioOut", waSrc)
	}
	r.wa.end("hung up by the peer")
	o := r.wait(t)

	check(t, o, Answered, "whatsapp: hung up by the peer")
	if r.dialled() != 1 {
		t.Errorf("dialled %d times", r.dialled())
	}
	checkCalls(t, "wa", r.wa.calls(), "play")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
	checkNotices(t, r, "WhatsApp call to Alice (+491) ended after 0:00")
	for name, ts := range map[string]time.Time{"Joining": o.Joining, "Rang": o.Rang, "FirstJoin": o.FirstJoin,
		"Dialed": o.Dialed, "Answered": o.Answered, "Ready": o.Ready, "Ended": o.Ended} {
		if ts.IsZero() {
			t.Errorf("%s not set", name)
		}
	}
	if !(!o.Rang.Before(o.Joining) && !o.FirstJoin.Before(o.Rang) && !o.Dialed.Before(o.FirstJoin) &&
		!o.Answered.Before(o.Dialed) && !o.Ended.Before(o.Answered)) {
		t.Errorf("timestamps out of order: %+v", o)
	}
	r.call.mu.Lock()
	defer r.call.mu.Unlock()
	if r.call.plays != 2 {
		t.Errorf("matrix Play called %d times, want 2 (ringback, Connect)", r.call.plays)
	}
}

// A human already in the call when we join: dial at once, without ringing.
func TestOutboundPresentAtJoin(t *testing.T) {
	r := newRun()
	r.call.present = map[string]rtc.CallMember{"_@bot:hs_BOT_m.call": {Sender: self, Timestamp: 1, Active: true},
		key1: {Sender: alice, Timestamp: 1, Active: true}}
	r.call.connect = func(context.Context) {
		if r.dialled() != 0 {
			t.Error("dialled before the media was connected")
		}
	}
	r.dialOut(options(), nil, nil)
	waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	r.accept(t)
	r.events <- left(alice, key1)
	o := r.wait(t)

	check(t, o, Answered, "everyone left the Matrix call")
	if !o.Rang.IsZero() || len(r.call.rang) != 0 || o.RingErr != nil {
		t.Errorf("rang although someone was in the call (ring error %v)", o.RingErr)
	}
	checkCalls(t, "wa", r.wa.calls(), "play", "hangup everyone left the Matrix call")
}

// Nothing is dialled when the caller gives up before anyone joined: our ring
// declined, the ring timeout, or a human who joined and left during setup.
func TestOutboundNobodyJoined(t *testing.T) {
	for _, c := range []struct {
		name, reason string
		run          func(r *run)
	}{
		{"declined", "declined by @alice:hs", func(r *run) {
			r.dialOut(options(), nil, nil)
			r.rang(t)
			r.events <- decline(alice, notif)
		}},
		{"declined by an ID with a number", "declined by @pn-" + logid.Hash("4917312345678") + ":hs", func(r *run) {
			r.dialOut(options(), nil, nil)
			r.rang(t)
			r.events <- decline("@4917312345678:hs", notif) // the reason is logged (call over)
		}},
		{"ring timeout", "nobody joined within 50ms", func(r *run) {
			o := options()
			o.RingTimeout, o.StatsEvery = 50*time.Millisecond, 5*time.Millisecond // stats without a WhatsApp leg
			r.dialOut(o, nil, nil)
		}},
		{"joined and left during setup", "nobody joined within 50ms", func(r *run) {
			ts := time.Now().UnixMilli()
			r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: ts - 1}}
			r.room.join = func(context.Context) {
				r.events <- at(joined(alice, key1), ts-2)
				r.events <- at(left(alice, key1), ts-1)
			}
			o := options()
			o.RingTimeout = 50 * time.Millisecond
			r.dialOut(o, nil, nil)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRun()
			c.run(r)
			o := r.wait(t)
			check(t, o, CallerGone, c.reason)
			if r.dialled() != 0 || !o.Dialed.IsZero() || !o.FirstJoin.IsZero() {
				t.Errorf("dialled %d times, outcome %+v", r.dialled(), o)
			}
			checkCalls(t, "wa", r.wa.calls())
			checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
			checkNotices(t, r, "Call to Alice (+491) cancelled")
		})
	}
}

func TestOutboundDialFails(t *testing.T) {
	r := newRun().dialOut(options(), errors.New("no devices"), nil)
	r.rang(t)
	r.events <- joined(alice, key1)
	o := r.wait(t)

	check(t, o, Failed, "dialling WhatsApp: no devices")
	if o.Err == nil || !o.Dialed.IsZero() || o.FirstJoin.IsZero() {
		t.Errorf("outcome %+v", o)
	}
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
	checkNotices(t, r, "Call to Alice (+491) failed: dialling WhatsApp: no devices")
}

// A shutdown while dialling is an interruption, not a failure.
func TestOutboundDialInterrupted(t *testing.T) {
	r := newRun()
	r.dialOut(options(), context.Canceled, func() { r.cancel() })
	r.rang(t)
	r.events <- joined(alice, key1)
	check(t, r.wait(t), Interrupted, "interrupted")
	checkNotices(t, r, "Call to Alice (+491) cancelled")
}

// How WhatsApp ends the call while it rings.
func TestOutboundWhatsAppEnds(t *testing.T) {
	for _, c := range []struct {
		reason string
		res    Result
		notice string
	}{
		{"rejected", Declined, "Alice (+491) declined the WhatsApp call"},
		{"server:403", Failed, "Call to Alice (+491) failed: whatsapp: server:403"},
		{"timeout", Missed, "Alice (+491) did not answer on WhatsApp"},
	} {
		t.Run(c.reason, func(t *testing.T) {
			r := ringing(t, options())
			r.wa.end(c.reason)
			o := r.wait(t)

			check(t, o, c.res, "whatsapp: "+c.reason)
			if (o.Err != nil) != (c.res == Failed) {
				t.Errorf("Err = %v", o.Err)
			}
			checkCalls(t, "wa", r.wa.calls()) // already ended: no hangup
			checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
			checkNotices(t, r, c.notice)
		})
	}
}

// A call that was accepted but never came about (Refused: we went back into a group call and
// got no media) says so in its notice, not how long it was.
func TestOutboundAcceptedNotConnected(t *testing.T) {
	r := ringing(t, options())
	r.accept(t)
	r.wa.end("server:500") // Refused in the fake
	check(t, r.wait(t), Answered, "whatsapp: server:500")
	checkNotices(t, r, "Call to Alice (+491) failed: whatsapp: server:500")
}

func TestOutboundDialTimeout(t *testing.T) {
	o := options()
	o.Network.DialTimeout = 50 * time.Millisecond
	r := ringing(t, o)
	out := r.wait(t)

	check(t, out, Missed, "no answer on WhatsApp within 50ms")
	if d := out.Ended.Sub(out.Dialed); d < 50*time.Millisecond {
		t.Errorf("timed out %s after the dial", d)
	}
	checkCalls(t, "wa", r.wa.calls(), "hangup "+out.Reason)
	checkNotices(t, r, "Alice (+491) did not answer on WhatsApp")
}

// The watchdog and the max duration start at the accept: a call that rings longer
// than both, with no WhatsApp audio, still ends as missed.
func TestOutboundRingingNoWatchdog(t *testing.T) {
	o := options()
	o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 60*time.Millisecond
	o.MaxDuration, o.Network.DialTimeout = 60*time.Millisecond, 300*time.Millisecond
	r := ringing(t, o)
	out := r.wait(t)

	check(t, out, Missed, "no answer on WhatsApp within 300ms")
	checkCalls(t, "wa", r.wa.calls(), "hangup "+out.Reason)
}

// An accept and the leg's end ready together (a companion's reject right behind the
// accept, meowcaller #25/#39) is an answered call that is never connected, whichever
// case select picks.
func TestOutboundAcceptAndEndTogether(t *testing.T) {
	for i := range 100 {
		r := newRun()
		r.dialOut(options(), nil, func() {
			close(r.wa.accepted) // both ready before the loop sees the leg
			r.wa.end("rejected")
		})
		r.rang(t)
		r.events <- joined(alice, key1)
		o := r.wait(t)
		if o.Result != Answered || o.Answered.IsZero() || o.Reason != "whatsapp: rejected" {
			t.Fatalf("run %d: %s %q, answered at %v", i, o.Result, o.Reason, o.Answered)
		}
		if calls := r.wa.calls(); len(calls) != 0 {
			t.Fatalf("run %d: wa calls %q: the ended leg was acted on", i, calls)
		}
	}
}

// An accept that is ready together with your leave or the dial timeout is an answered call,
// whichever case select picks: a lost connection holds it, nobody "did not answer".
func TestOutboundAcceptAndCancelTogether(t *testing.T) {
	for i := range 100 {
		r := newRun()
		r.dialOut(options(), nil, func() {
			close(r.wa.accepted)
			r.events <- left(alice, key1)
		})
		r.rang(t)
		r.events <- joined(alice, key1)
		if o := r.wait(t); o.Result != Answered || o.Reason != reasonEveryoneLeft {
			t.Fatalf("run %d, a leave: %s %q", i, o.Result, o.Reason)
		}
		o := options()
		o.Network.DialTimeout = time.Nanosecond
		r = newRun()
		r.dialOut(o, nil, func() { close(r.wa.accepted) })
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "connect or the end", func() bool { return len(r.wa.calls()) > 0 })
		r.wa.end("over")
		if o := r.wait(t); o.Result != Answered || o.Reason != "whatsapp: over" {
			t.Fatalf("run %d, the timeout: %s %q", i, o.Result, o.Reason)
		}
	}
}

// The last human leaving while WhatsApp rings cancels the WhatsApp call.
func TestOutboundLeftWhileRinging(t *testing.T) {
	r := ringing(t, options())
	r.events <- left(alice, key1)
	o := r.wait(t)

	check(t, o, CallerGone, "everyone left the Matrix call")
	checkCalls(t, "wa", r.wa.calls(), "hangup everyone left the Matrix call")
	checkNotices(t, r, "Call to Alice (+491) cancelled")
}

// The Matrix leg dying while WhatsApp rings fails the call and cancels WhatsApp.
func TestOutboundMatrixDiesWhileRinging(t *testing.T) {
	r := ringing(t, options())
	r.call.die("livekit: room closed")
	o := r.wait(t)

	check(t, o, Failed, "livekit: room closed")
	checkCalls(t, "wa", r.wa.calls(), "hangup livekit: room closed")
	checkNotices(t, r, "Call to Alice (+491) failed: livekit: room closed")
}

// The answered phase ends as inbound's does.
func TestOutboundAnsweredEnds(t *testing.T) {
	for _, c := range []struct {
		name, reason string
		opts         func(o *CallOptions)
		end          func(r *run)
	}{
		{"matrix dies", "livekit: room closed", nil, func(r *run) { r.call.die("livekit: room closed") }},
		{"max duration", "max duration reached", func(o *CallOptions) { o.MaxDuration = 50 * time.Millisecond }, nil},
		{"watchdog", "watchdog: no WhatsApp audio for 60ms", func(o *CallOptions) {
			o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 60*time.Millisecond
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := options()
			if c.opts != nil {
				c.opts(&o)
			}
			r := ringing(t, o)
			r.accept(t)
			if c.end != nil {
				c.end(r)
			}
			out := r.wait(t)

			check(t, out, Answered, c.reason)
			checkCalls(t, "wa", r.wa.calls(), "play", "hangup "+c.reason)
			checkCalls(t, "matrix", r.call.hungUp(), out.Reason)
			checkNotices(t, r, "WhatsApp call to Alice (+491) ended after 0:00")
		})
	}
}

func TestOutboundInterrupted(t *testing.T) {
	t.Run("before the dial", func(t *testing.T) {
		r := newRun().dialOut(options(), nil, nil)
		r.rang(t)
		r.cancel()
		o := r.wait(t)
		check(t, o, Interrupted, "interrupted")
		if r.dialled() != 0 {
			t.Error("dialled")
		}
		checkCalls(t, "wa", r.wa.calls())
		checkNotices(t, r, "Call to Alice (+491) cancelled") // posted despite the cancelled ctx
	})
	t.Run("while ringing", func(t *testing.T) {
		r := ringing(t, options())
		r.cancel()
		o := r.wait(t)
		check(t, o, Interrupted, "interrupted")
		checkCalls(t, "wa", r.wa.calls(), "hangup interrupted")
		checkNotices(t, r, "Call to Alice (+491) cancelled")
	})
	t.Run("after the answer", func(t *testing.T) {
		r := ringing(t, options())
		r.accept(t)
		r.cancel()
		o := r.wait(t)
		check(t, o, Interrupted, "interrupted")
		checkCalls(t, "wa", r.wa.calls(), "play", "hangup interrupted")
		checkCalls(t, "matrix", r.call.hungUp(), "interrupted")
		checkNotices(t, r, "WhatsApp call to Alice (+491) ended after 0:00")
	})
}

// A Matrix setup failure dials nothing.
func TestOutboundSetupFailure(t *testing.T) {
	r := newRun()
	r.room.joinErr = errors.New("lk-jwt: HTTP 502")
	o := r.dialOut(options(), nil, nil).wait(t)

	check(t, o, Failed, "joining the Matrix call: lk-jwt: HTTP 502")
	if r.dialled() != 0 {
		t.Error("dialled")
	}
	checkNotices(t, r, "Call to Alice (+491) failed: joining the Matrix call: lk-jwt: HTTP 502")
}

// A media failure dials nothing either, also for a human already in the call.
func TestOutboundMediaFailure(t *testing.T) {
	r := newRun()
	r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1, Active: true}}
	r.call.connectErr = errors.New("publish our track: timeout")
	o := r.dialOut(options(), nil, nil).wait(t)

	check(t, o, Failed, "joining the Matrix call: publish our track: timeout")
	if r.dialled() != 0 {
		t.Error("dialled")
	}
	checkCalls(t, "matrix setup", r.call.setup(), "connect")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
}

// D32's one rule for the dial type: the Dialer gets video for VideoCall only, and the
// dialling line says which.
func TestOutboundDialRule(t *testing.T) {
	for _, mode := range []VideoMode{VideoBridged, VideoCall, VideoNone} {
		o, logs := logged()
		o.Video = mode
		r := newRun().dialOut(o, nil, nil)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "dial", func() bool { return r.dialled() == 1 })
		r.cancel()
		r.wait(t)
		want := mode == VideoCall
		r.mu.Lock()
		got := slices.Clone(r.videoDials)
		r.mu.Unlock()
		if !slices.Equal(got, []bool{want}) {
			t.Errorf("%s: Dialer got video %v, want [%v]", mode, got, want)
		}
		if line := logs.line("dialling WhatsApp"); line["video"] != want {
			t.Errorf("%s: dialling line %v", mode, line)
		}
	}
}
