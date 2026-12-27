package bridge

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	keyDev2 = "_@alice:hs_DEV2_m.call" // alice's second device
	keyBob  = "_@bob:hs_DEV_m.call"
	bob     = id.UserID("@bob:hs")
	aliceID = "@alice:hs:DEV"
)

// holdRun is an answered call in virtual time, with the default hold and watchdog, WhatsApp
// audio and alice in the call since epoch.
type holdRun struct {
	*run
	t     *testing.T
	epoch time.Time
}

// holdTest runs f on an answered inbound call; f ends with ended.
func holdTest(t *testing.T, change func(*holdRun, *CallOptions), f func(*holdRun)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		h := &holdRun{run: newRun(), t: t}
		h.wa.rxIn = 960
		o := options()
		o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 0, 0, 0 // the defaults
		if change != nil {
			change(h, &o)
		}
		h.call.session(aliceID)
		h.start(o)
		h.rang(t)
		h.send(joined(alice, key1))
		h.epoch = time.Now()
		h.sleep(5 * time.Second)
		f(h)
	})
}

func (h *holdRun) send(evt *event.Event) { h.events <- evt; synctest.Wait() }
func (h *holdRun) sleep(d time.Duration) { time.Sleep(d); synctest.Wait() }
func (h *holdRun) setAudio(samples int)  { h.wa.mu.Lock(); h.wa.rxIn = samples; h.wa.mu.Unlock() }
func (h *holdRun) far(want ...string)    { h.t.Helper(); h.check("the far leg", h.wa.calls(), want) }
func (h *holdRun) check(what string, got, want []string) {
	h.t.Helper()
	if !slices.Equal(got, want) {
		h.t.Errorf("%s: %q, want %q", what, got, want)
	}
}

// wait is run.wait with the patience of virtual time.
func (h *holdRun) wait() Outcome {
	h.t.Helper()
	defer h.cancel()
	select {
	case o := <-h.out:
		return o
	case <-time.After(10 * time.Minute):
		h.t.Fatal("the call did not return")
		return Outcome{}
	}
}

// up fails if the call ended.
func (h *holdRun) up(when string) {
	h.t.Helper()
	select {
	case o := <-h.out:
		h.t.Fatalf("%s: the call ended: %q (%s)", when, o.Result, o.Reason)
	default:
	}
}

// ended is the outcome of a call that ended at (after epoch) for reason.
func (h *holdRun) ended(at time.Duration, reason string) Outcome {
	h.t.Helper()
	o := h.wait()
	if o.Result != Answered || o.Reason != reason {
		h.t.Errorf("ended %q (%s), want answered (%s)", o.Result, o.Reason, reason)
	}
	if got := o.Ended.Sub(h.epoch); got != at {
		h.t.Errorf("ended after %s, want %s", got, at)
	}
	return o
}

const nobodyBack = "connection lost: nobody came back to the Matrix call within 30s"

// Rule 1: whoever hung up in LiveKit ends the call with their leave, in either order.
func TestHoldHangup(t *testing.T) {
	t.Run("LiveKit first", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.call.goodbye(aliceID)
			h.sleep(20 * time.Millisecond)
			h.up("the goodbye alone")
			h.send(left(alice, key1))
			o := h.ended(5020*time.Millisecond, reasonEveryoneLeft)
			h.far("play", "answer", "hangup "+reasonEveryoneLeft)
			if !o.Lost.IsZero() {
				t.Error("a hangup counts as lost")
			}
			h.check("notices", h.room.posted(), []string{h.notice, "WhatsApp call from Alice (+491) ended after 0:05"})
		})
	})
	t.Run("leave first", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.send(left(alice, key1))
			h.sleep(41 * time.Millisecond)
			h.up("the leave alone")
			h.call.goodbye(aliceID)
			o := h.ended(5041*time.Millisecond, reasonEveryoneLeft)
			h.far("play", "answer", "pause", "hangup "+reasonEveryoneLeft)
			if !o.Lost.IsZero() {
				t.Error("a hangup counts as lost")
			}
		})
	})
	t.Run("late in the hold", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.send(left(alice, key1))
			h.sleep(20 * time.Second)
			h.call.goodbye(aliceID)
			h.ended(25*time.Second, reasonEveryoneLeft)
		})
	})
	t.Run("someone else's goodbye", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.send(left(alice, key1))
			h.call.goodbye("@alice:hs:DEV2")
			h.ended(35*time.Second, nobodyBack)
		})
	})
}

// Rule 2: a goodbye while the membership goes on is an old session's, closed at a rejoin;
// the loss of the new session is a loss.
func TestHoldOldSession(t *testing.T) {
	holdTest(t, nil, func(h *holdRun) {
		h.call.goodbye(aliceID)
		h.sleep(time.Minute)
		h.up("a goodbye with an active membership")
		h.call.session(aliceID)
		h.send(left(alice, key1))
		h.sleep(29 * time.Second)
		h.up("the new session's loss")
		h.ended(95*time.Second, nobodyBack)
	})
}

// Rule 3: a loss holds the call for 30 s and ends it with a reason and a notice of its own.
func TestHoldNobodyBack(t *testing.T) {
	holdTest(t, nil, func(h *holdRun) {
		h.send(left(alice, key1))
		h.sleep(10 * time.Second)
		h.send(left(alice, key1)) // a second leave does not start it again
		o := h.ended(35*time.Second, nobodyBack)
		if got := o.Lost.Sub(h.epoch); got != 5*time.Second {
			t.Errorf("lost at %s, want 5s", got)
		}
		h.far("play", "answer", "pause", "hangup "+nobodyBack)
		h.check("Matrix hangups", h.call.hungUp(), []string{nobodyBack})
		h.check("notices", h.room.posted(),
			[]string{h.notice, "WhatsApp call from Alice (+491) ended after 0:35 (your connection was lost)"})
	})
}

// Rule 3: a human back in the call resumes it, whichever membership and device it is, and
// each loss gets a full hold.
func TestHoldResume(t *testing.T) {
	for _, tc := range []struct {
		name string
		back *event.Event // nil: the same membership again
		id   string
		key  string
	}{
		{name: "same device", id: aliceID, key: key1},
		{name: "new device", id: "@alice:hs:DEV2", key: keyDev2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holdTest(t, nil, func(h *holdRun) {
				back := func() *event.Event { return joinedWith(alice, tc.key, tc.id[len("@alice:hs:"):]) }
				h.call.session(tc.id)
				h.send(left(alice, key1))
				h.sleep(10 * time.Second)
				h.send(back())
				h.far("play", "answer", "pause", "resume")
				h.sleep(40 * time.Second)
				h.up("after the resume")
				h.send(left(alice, tc.key))
				h.sleep(25 * time.Second)
				h.send(back())
				h.send(left(alice, tc.key))
				h.sleep(25 * time.Second)
				h.up("the third hold")
				h.send(back())
				h.sleep(time.Second)
				h.call.goodbye(tc.id)
				h.send(left(alice, tc.key))
				o := h.ended(106*time.Second, reasonEveryoneLeft)
				h.far("play", "answer", "pause", "resume", "pause", "resume", "pause", "resume", "hangup "+reasonEveryoneLeft)
				if !o.Lost.IsZero() {
					t.Error("a resumed call counts as lost")
				}
			})
		})
	}
}

// A human who is back as the hold ends keeps the call, whichever of the two is seen first.
func TestHoldBackAtTheEnd(t *testing.T) {
	for range 20 {
		var busy func()
		holdTest(t, func(h *holdRun, _ *CallOptions) { h.wa.onPause = func() { busy() } }, func(h *holdRun) {
			busy = func() { time.Sleep(31 * time.Second); busy = func() {} }
			h.events <- left(alice, key1)
			h.sleep(29 * time.Second)
			h.events <- joined(alice, key1)
			h.sleep(5 * time.Second)
			h.up("back before the end of the hold")
			h.call.goodbye(aliceID)
			h.send(left(alice, key1))
			h.ended(39*time.Second, reasonEveryoneLeft)
		})
	}
}

// What ends any call ends a held one at once.
func TestHoldOtherEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(*holdRun)
		res  Result
		why  string
	}{
		{"far side", func(h *holdRun) { h.wa.end("hangup by peer") }, Answered, "hangup by peer"},
		{"shutdown", func(h *holdRun) { h.cancel() }, Interrupted, "interrupted"},
		{"our LiveKit", func(h *holdRun) { h.call.die("livekit: gone") }, Answered, "livekit: gone"},
		{"max duration", func(*holdRun) {}, Answered, "max duration reached"},
		{"left the room", func(h *holdRun) { h.events <- leftRoom(alice, alice, time.Now().UnixMilli()) }, Answered, reasonEveryoneLeft},
		{"kicked", func(h *holdRun) { h.events <- leftRoom(bob, alice, time.Now().UnixMilli()) }, Answered, reasonEveryoneLeft},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holdTest(t, func(_ *holdRun, o *CallOptions) { o.MaxDuration = 15 * time.Second }, func(h *holdRun) {
				h.send(left(alice, key1))
				h.send(leftRoom(alice, alice, 1)) // long ago
				h.send(leftRoom(bob, bob, time.Now().UnixMilli()+1))
				at := 10 * time.Second
				if tc.name == "max duration" {
					at = 15 * time.Second
				}
				h.sleep(5 * time.Second)
				h.up("the hold")
				tc.end(h)
				o := h.wait()
				check(t, o, tc.res, tc.why)
				if got := o.Ended.Sub(h.epoch); got != at {
					t.Errorf("ended after %s, want %s", got, at)
				}
			})
		})
	}
}

// Leaving the room is no loss, with the membership still active too.
func TestHoldLeftRoom(t *testing.T) {
	holdTest(t, nil, func(h *holdRun) {
		h.call.session("") // nobody hung up
		h.send(leftRoom(alice, alice, time.Now().UnixMilli()))
		h.ended(5*time.Second, reasonEveryoneLeft)
		h.far("play", "answer", "hangup "+reasonEveryoneLeft)
	})
}

// Someone else is still there: one loss changes nothing, and the last one holds.
func TestHoldSeveralHumans(t *testing.T) {
	holdTest(t, nil, func(h *holdRun) {
		h.call.session("@bob:hs:DEV")
		h.send(joined(bob, keyBob))
		h.send(left(alice, key1))
		h.sleep(time.Minute)
		h.up("bob is there")
		h.far("play", "answer")
		h.send(left(bob, keyBob))
		h.send(leftRoom(alice, alice, time.Now().UnixMilli()+1)) // not who the hold is for
		h.sleep(29 * time.Second)
		h.up("bob's hold")
		h.ended(95*time.Second, nobodyBack)
	})
}

// An unanswered call is never held.
func TestHoldNotWhileRinging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRun()
		r.call.session(aliceID)
		r.call.present = nil
		r.dialOut(options(), nil, nil)
		time.Sleep(time.Second)
		r.events <- joined(alice, key1)
		time.Sleep(time.Second)
		at := time.Now()
		r.events <- left(alice, key1)
		o := r.wait(t)
		check(t, o, CallerGone, reasonEveryoneLeft)
		if o.Ended != at || !o.Lost.IsZero() {
			t.Errorf("ended %s after the leave, lost %v", o.Ended.Sub(at), o.Lost)
		}
	})
}

// NoHoldPause: the same hold, and the far side goes on getting media.
func TestHoldNoPause(t *testing.T) {
	holdTest(t, func(_ *holdRun, o *CallOptions) { o.NoHoldPause, o.Hold = true, 12*time.Second }, func(h *holdRun) {
		h.send(left(alice, key1))
		h.sleep(10 * time.Second)
		h.send(joined(alice, key1))
		h.send(left(alice, key1))
		why := "connection lost: nobody came back to the Matrix call within 12s"
		h.ended(27*time.Second, why)
		h.far("play", "answer", "hangup "+why)
	})
}

// The watchdog rests during a hold, and starts anew at the resume.
func TestHoldWatchdog(t *testing.T) {
	for _, noPause := range []bool{false, true} {
		holdTest(t, func(_ *holdRun, o *CallOptions) { o.NoHoldPause = noPause }, func(h *holdRun) {
			h.setAudio(0)
			h.sleep(20 * time.Second)
			h.send(left(alice, key1))
			h.sleep(29 * time.Second)
			h.up("20 s + 29 s of silence")
			h.send(joined(alice, key1))
			h.sleep(29 * time.Second)
			h.up("29 s after the resume")
			o := h.wait()
			check(t, o, Answered, "watchdog: no WhatsApp audio for 30s")
			if got := o.Ended.Sub(h.epoch); got < 84*time.Second || got > 85*time.Second {
				t.Errorf("ended after %s, want 30 s after the resume at 54 s", got)
			}
		})
	}
}

// Their media stopped: the far side's pauses at once and comes again with theirs, as long as
// the membership goes on, with no hold.
func TestLostMedia(t *testing.T) {
	holdTest(t, nil, func(h *holdRun) {
		h.call.media(aliceID, false)
		h.sleep(20 * time.Second)
		h.far("play", "answer", "pause")
		h.call.media(aliceID, false) // nothing new
		h.call.media(aliceID, true)
		h.sleep(0)
		h.far("play", "answer", "pause", "resume")
		h.sleep(time.Minute)
		h.up("back")
		h.call.goodbye(aliceID)
		h.send(left(alice, key1))
		if o := h.ended(85*time.Second, reasonEveryoneLeft); !o.Lost.IsZero() {
			t.Error("a hangup after a loss counts as lost")
		}
	})
}

// The two causes are one pause: the leave starts the hold in it, and a membership alone does
// not end it.
func TestLostMediaThenHold(t *testing.T) {
	t.Run("nobody back", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.call.media(aliceID, false)
			h.sleep(12 * time.Second)
			h.send(left(alice, key1))
			o := h.ended(47*time.Second, nobodyBack) // the hold is from the leave
			if got := o.Lost.Sub(h.epoch); got != 5*time.Second {
				t.Errorf("lost at %s, want 5s", got)
			}
			h.far("play", "answer", "pause", "hangup "+nobodyBack)
		})
	})
	t.Run("back", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.call.media(aliceID, false)
			h.sleep(12 * time.Second)
			h.send(left(alice, key1))
			h.sleep(20 * time.Second)
			h.send(joined(alice, key1))
			h.sleep(time.Minute)
			h.up("the hold is over")
			h.far("play", "answer", "pause")
			h.call.media(aliceID, true)
			h.sleep(0)
			h.far("play", "answer", "pause", "resume")
			h.send(left(alice, key1))
			h.ended(127*time.Second, nobodyBack)
		})
	})
	t.Run("hung up after all", func(t *testing.T) {
		holdTest(t, nil, func(h *holdRun) {
			h.call.media(aliceID, false)
			h.sleep(12 * time.Second)
			h.call.goodbye(aliceID)
			h.send(left(alice, key1))
			if o := h.ended(17*time.Second, reasonEveryoneLeft); !o.Lost.IsZero() {
				t.Error("a hangup counts as lost")
			}
		})
	})
}

// The far side pauses only while every human is lost; one who cannot be judged is there.
func TestLostMediaSeveralHumans(t *testing.T) {
	const bobID = "@bob:hs:DEV"
	holdTest(t, nil, func(h *holdRun) {
		h.send(joined(bob, keyBob)) // muted
		h.call.media(aliceID, false)
		h.sleep(time.Minute)
		h.far("play", "answer")
		h.call.media(bobID, false)
		h.sleep(0)
		h.far("play", "answer", "pause")
		h.call.media(aliceID, true)
		h.sleep(0)
		h.far("play", "answer", "pause", "resume")
		h.call.media(aliceID, false)
		h.sleep(0)
		h.send(joinedWith(alice, keyDev2, "DEV2")) // a second device
		h.far("play", "answer", "pause", "resume", "pause", "resume")
		h.call.session("@alice:hs:DEV2")
		h.send(left(alice, keyDev2)) // the lost ones are left
		h.far("play", "answer", "pause", "resume", "pause", "resume", "pause")
		h.sleep(time.Minute)
		h.up("their memberships go on")
		h.cancel()
		h.wait()
	})
}

// The call ends while they are lost, before their membership did: Lost says that their client
// may still rejoin.
func TestLostMediaFarEnds(t *testing.T) {
	for _, noPause := range []bool{false, true} {
		holdTest(t, func(_ *holdRun, o *CallOptions) { o.NoHoldPause = noPause }, func(h *holdRun) {
			h.call.media(aliceID, false)
			h.sleep(8 * time.Second)
			h.wa.end("hangup by peer")
			o := h.ended(13*time.Second, "whatsapp: hangup by peer")
			if got := o.Lost.Sub(h.epoch); got != 5*time.Second {
				t.Errorf("lost at %s, want 5s", got)
			}
			if h.call.media(aliceID, true); !noPause {
				h.far("play", "answer", "pause")
			} else {
				h.far("play", "answer")
			}
			h.check("notices", h.room.posted(),
				[]string{h.notice, "WhatsApp call from Alice (+491) ended after 0:13 (your connection was lost)"})
		})
	}
}

// The watchdog rests while the far side's media is paused and starts anew after it; without
// the pause it goes on.
func TestLostMediaWatchdog(t *testing.T) {
	for _, tc := range []struct {
		noPause bool
		ends    time.Duration
	}{{false, 84 * time.Second}, {true, 35 * time.Second}} {
		holdTest(t, func(_ *holdRun, o *CallOptions) { o.NoHoldPause = tc.noPause }, func(h *holdRun) {
			h.setAudio(0)
			h.sleep(20 * time.Second)
			h.call.media(aliceID, false)
			go func() {
				time.Sleep(29 * time.Second)
				h.call.media(aliceID, true)
			}()
			o := h.wait()
			check(t, o, Answered, "watchdog: no WhatsApp audio for 30s")
			if got := o.Ended.Sub(h.epoch); (got - tc.ends).Abs() > time.Second {
				t.Errorf("no pause %v: ended after %s, want about %s", tc.noPause, got, tc.ends)
			}
			time.Sleep(time.Minute) // for the goroutine
		})
	}
}

// Lost while the contact's phone rang: paused from the accept on.
func TestLostMediaBeforeTheAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRun()
		r.call.session(aliceID)
		r.dialOut(options(), nil, nil)
		time.Sleep(time.Second)
		r.events <- joined(alice, key1)
		time.Sleep(time.Second)
		r.call.media(aliceID, false)
		synctest.Wait()
		if slices.Contains(r.wa.calls(), "pause") {
			t.Error("paused while it rings")
		}
		close(r.wa.accepted)
		synctest.Wait()
		if !slices.Contains(r.wa.calls(), "pause") {
			t.Error("not paused at the accept")
		}
		r.wa.end("hangup by peer")
		r.wait(t)
	})
}
