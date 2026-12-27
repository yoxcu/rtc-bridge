package portal

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

func TestNilHub(t *testing.T) {
	if h := New(waNet, Config{}, Deps{}, zerolog.Nop()); h != nil {
		t.Fatal("New with calls disabled returned a hub")
	}
	var h *Hub
	if h.EventTypes() != nil || h.Bridged(loginA, "x") {
		t.Error("nil hub reports types or bridged calls")
	}
	h.OnEvent(context.Background(), member(roomA, owner, "DEV", true, 0))
	if l := h.Attach("k", loginA, owner, nil); l != nil {
		t.Errorf("a nil hub attached %v", l)
	}
	if log := h.LoginLog(loginA); log.GetLevel() != zerolog.Disabled {
		t.Error("a nil hub logs")
	}
	h.Detach("k")
	levels := map[event.Type]int{event.StateTopic: 0}
	h.PowerLevels(levels)
	h.GroupPowerLevels(owner, levels)
	if len(levels) != 1 {
		t.Errorf("nil hub changed the power levels: %v", levels)
	}
}

func TestEventTypes(t *testing.T) {
	h := New(waNet, Config{Enabled: true}, Deps{}, zerolog.Nop())
	want := []event.Type{
		{Type: "org.matrix.msc3401.call.member", Class: event.StateEventType},
		{Type: "m.room.member", Class: event.StateEventType},
		{Type: "org.matrix.msc4075.rtc.notification", Class: event.MessageEventType},
		{Type: "org.matrix.msc4310.rtc.decline", Class: event.MessageEventType},
		{Type: "m.call.invite", Class: event.MessageEventType},
		{Type: "org.matrix.msc4143.rtc.member", Class: event.MessageEventType},
	}
	if got := h.EventTypes(); !slices.Equal(got, want) {
		t.Errorf("EventTypes = %v, want %v", got, want)
	}
}

func TestDefaultPulse(t *testing.T) {
	if got := (Config{}).pulse(); got != DefaultRingRecipientPulse {
		t.Errorf("default pulse %v", got)
	}
}

func TestPowerLevels(t *testing.T) {
	h := New(waNet, Config{Enabled: true}, Deps{}, zerolog.Nop())
	levels := map[event.Type]int{event.StateTopic: 0, event.StateRoomName: 0}
	h.PowerLevels(levels)
	want := map[event.Type]int{event.StateTopic: 0, event.StateRoomName: 0,
		{Type: "org.matrix.msc3401.call.member", Class: event.StateEventType}: 0,
		{Type: "m.call.member", Class: event.StateEventType}:                  0}
	if len(levels) != len(want) {
		t.Fatalf("levels = %v, want %v", levels, want)
	}
	for k, v := range want {
		if got, ok := levels[k]; !ok || got != v {
			t.Errorf("levels[%s] = %d, %v; want %d", k.Type, got, ok, v)
		}
	}
}

// A group portal's entries come with the info sync of a user of group calls, else never (D83).
func TestGroupPowerLevels(t *testing.T) {
	cfg := groupCalls(true)
	cfg.Enabled = true
	h := New(waNet, cfg, Deps{}, zerolog.Nop())
	for user, want := range map[id.UserID]map[event.Type]int{owner: groupLevels, carol: {}} {
		levels := map[event.Type]int{}
		if h.GroupPowerLevels(user, levels); !maps.Equal(levels, want) {
			t.Errorf("%s: %v, want %v", user, levels, want)
		}
	}
}

// noDial checks that nothing was dialled and the ghost did not join, after a moment.
func (e *env) noDial(t *testing.T) {
	t.Helper()
	time.Sleep(100 * time.Millisecond)
	if n := e.sess.dials.Load(); n != 0 {
		t.Errorf("dialled %d times", n)
	}
	if len(e.calls) != 0 {
		t.Error("the ghost joined")
	}
}

func TestTriggerFilters(t *testing.T) {
	for _, tc := range []struct {
		name  string
		send  func(e *env)
		dials int32
	}{
		{"fresh trigger", func(e *env) { e.ownerJoins(roomA) }, 1},
		{"not a portal", func(e *env) { e.h.OnEvent(t.Context(), member(roomX, owner, "DEV", true, 0)) }, 0},
		{"someone else", func(e *env) { e.h.OnEvent(t.Context(), member(roomA, carol, "DEV", true, 0)) }, 0},
		{"the bot", func(e *env) { e.h.OnEvent(t.Context(), member(roomA, bot, BotDevice, true, 0)) }, 0},
		{"the ghost", func(e *env) { e.h.OnEvent(t.Context(), member(roomA, ghostA, GhostDevice, true, 0)) }, 0},
		{"a leave", func(e *env) { e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", false, 0)) }, 0},
		{"31 s old", func(e *env) { e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 31*time.Second)) }, 0},
		{"older than the hub", func(e *env) {
			e.h.start = time.Now().Add(time.Second)
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 0))
		}, 0},
		{"refresh of an active key", func(e *env) {
			// Seen active (too old to trigger), then refreshed: no transition.
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 40*time.Second))
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 0))
		}, 0},
		{"rejoin after a leave", func(e *env) {
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 40*time.Second))
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", false, 0))
			e.ownerJoins(roomA)
		}, 1},
		{"replay older than the key's leave", func(e *env) {
			// Within the age limit, but older than the leave already seen.
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", false, 0))
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 10*time.Second))
		}, 0},
		{"join after a replay", func(e *env) {
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", false, 0))
			e.h.OnEvent(t.Context(), member(roomA, owner, "DEV", true, 10*time.Second))
			time.Sleep(2 * time.Millisecond)
			e.ownerJoins(roomA)
		}, 1},
		{"resolver failure", func(e *env) {
			e.res.err = errors.New("db down")
			e.ownerJoins(roomA)
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{})
			e.attach()
			tc.send(e)
			if tc.dials == 0 {
				e.noDial(t)
				if !e.idle(roomA) {
					t.Error("roomA has a call or a pending decline")
				}
				return
			}
			if c := e.ghostJoined(t); c.mode != bridge.VideoBridged {
				t.Errorf("an outgoing call joined with %v (m6-plan D13: a voice call)", c.mode)
			}
			e.dialled(t)
			e.ownerLeaves(roomA)
			e.waitCallOver(roomA)
			if n := e.sess.dials.Load(); n != tc.dials {
				t.Errorf("dialled %d times, want %d", n, tc.dials)
			}
		})
	}
}

// D32: the trigger's intent decides the call (Element's button): "video" dials a
// WhatsApp video call and joins as one, anything else a voice call; the owner's voice
// setting limits it as for an incoming call.
func TestTriggerIntent(t *testing.T) {
	for _, tc := range []struct {
		intent  rtc.Intent
		setting string // "" = the default
		mode    bridge.VideoMode
		video   bool
	}{
		{rtc.IntentVideo, "", bridge.VideoCall, true},
		{rtc.IntentAudio, "", bridge.VideoBridged, false},
		{"", "", bridge.VideoBridged, false},
		{rtc.IntentVideo, "voice", bridge.VideoNone, false},
	} {
		e := newEnv(t, Config{})
		if tc.setting != "" {
			e.kv.set(waNet.settingKey(owner), tc.setting)
		}
		e.attach()
		e.ownerCalls(roomA, tc.intent)
		if c := e.ghostJoined(t); c.mode != tc.mode {
			t.Errorf("%q, setting %q: joined with %v, want %v", tc.intent, tc.setting, c.mode, tc.mode)
		}
		if leg := e.dialled(t); leg.video != tc.video {
			t.Errorf("%q, setting %q: dialled video=%v", tc.intent, tc.setting, leg.video)
		}
		if line := e.logs.line("outbound trigger: calling the contact on WhatsApp"); line["video_mode"] != tc.mode.String() ||
			line["start"] != "membership" {
			t.Errorf("%q: trigger line %v", tc.intent, line)
		}
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA)
	}
}

func TestSecondDeviceJoinsRunningCall(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	e.ownerJoins(roomA)
	e.ghostJoined(t)
	leg := e.dialled(t)
	e.h.OnEvent(t.Context(), member(roomA, owner, "PHONE", true, 0))
	time.Sleep(100 * time.Millisecond)
	if n := e.sess.dials.Load(); n != 1 {
		t.Errorf("dialled %d times, want 1", n)
	}
	leg.accept()
	e.ownerLeaves(roomA) // PHONE is still in the call
	time.Sleep(100 * time.Millisecond)
	if !e.inCall(roomA) {
		t.Fatal("the call ended while a second device of the owner was in it")
	}
	e.h.OnEvent(t.Context(), member(roomA, owner, "PHONE", false, 0))
	e.waitCallOver(roomA)
}

func TestRefusal(t *testing.T) {
	for _, tc := range []struct {
		name, notice string
		setup        func(e *env)
	}{
		{"busy", noticeBusy.text, func(e *env) { e.l.gate.Admit() }},
		{"not connected", noticeNotConnected.text, func(e *env) { e.sess.disconnected.Store(true) }},
		{"not attached", noticeNotConnected.text, func(e *env) { e.h.Detach(e.l.key); e.l = nil }},
		{"sweeping", noticeSweeping.text, func(e *env) {
			e.h.mu.Lock()
			e.l.sweeping = true
			e.h.mu.Unlock()
		}},
		{"calls off", noticeCallsOff("!wa").text, func(e *env) { e.kv.set(waNet.settingKey(owner), "off") }},
		{"setting unreadable", noticeSettingUnreadable.text, func(e *env) { e.kv.err = errors.New("db down") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{RingRecipientWorkaround: true})
			e.attach()
			tc.setup(e)
			trig := e.ownerJoins(roomA)
			// The notification comes after the refusal, as Element Call sends it.
			e.h.OnEvent(t.Context(), notification(roomA, carol, trig.ID))  // not the owner's
			e.h.OnEvent(t.Context(), notification(roomA, owner, "$other")) // not the trigger's
			n := notification(roomA, owner, trig.ID)
			e.h.OnEvent(t.Context(), n)
			waitFor(t, "two declines", func() bool { return len(e.hs.declines(roomA, n.ID)) == 2 })
			if got := e.hs.declines(roomA, n.ID); !slices.Equal(got, []id.UserID{bot, ghostA}) {
				t.Errorf("declines from %v, want bot then ghost", got)
			}
			waitFor(t, "the notice", func() bool { return len(e.hs.notices(roomA, bot)) == 1 })
			if got := e.hs.notices(roomA, bot); got[0] != tc.notice {
				t.Errorf("notice %q, want %q", got[0], tc.notice)
			}
			e.noDial(t)
			if len(e.hs.declines(roomA, "$other")) != 0 || !e.idle(roomA) {
				t.Error("an unrelated notification was declined, or the record is still open")
			}
			if logs := e.logs.String(); strings.Contains(logs, tc.notice) {
				t.Error("a log line carries the notice's text (m5-plan §10)")
			}
		})
	}
}

// An incoming call that ended while its ring was being answered: the owner's
// membership that arrives after the end is the late answer, not a call back.
func TestLateAnswer(t *testing.T) {
	for _, tc := range []struct {
		name     string
		answered bool          // the owner joined during the call
		wait     time.Duration // between the end and the owner's join
		dials    int32
	}{
		{"ended while ringing", false, 0, 0},
		{"after the window", false, 150 * time.Millisecond, 1},
		{"answered in Matrix", true, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{RingRecipientWorkaround: true})
			e.h.t.lateAnswer = 100 * time.Millisecond
			e.attach()
			leg := e.incoming(e.l, "CALL1", peerA, false)
			e.ghostJoined(t)
			waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
			if tc.answered {
				e.ownerJoins(roomA)
				waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
				e.ownerLeaves(roomA)
			} else {
				leg.end("caller hung up")
			}
			e.waitCallOver(roomA)
			time.Sleep(tc.wait)
			trig := e.ownerJoins(roomA)
			if tc.dials == 0 {
				n := notification(roomA, owner, trig.ID)
				e.h.OnEvent(t.Context(), n)
				waitFor(t, "two declines", func() bool { return len(e.hs.declines(roomA, n.ID)) == 2 })
				waitFor(t, "the notice", func() bool { return len(e.hs.notices(roomA, bot)) == 1 })
				if got := e.hs.notices(roomA, bot)[0]; got != noticeCallEnded.text {
					t.Errorf("notice %q", got)
				}
				e.noDial(t)
				return
			}
			e.ghostJoined(t)
			e.dialled(t)
			e.ownerLeaves(roomA)
			e.waitCallOver(roomA)
			if n := e.sess.dials.Load(); n != tc.dials {
				t.Errorf("dialled %d times, want %d", n, tc.dials)
			}
		})
	}
}

// Your phone answered the call while it rang in the portal (m5-plan R1): the ghost
// leaves as for a caller who hung up, its notice says where the call went, nothing is
// sent to WhatsApp, and your join that arrives afterwards is refused as a late answer:
// no call of the call your phone took, no call back.
func TestAnsweredElsewhere(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	e.ghostJoined(t)
	waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
	leg.end(bridge.AnsweredElsewhere)
	e.waitCallOver(roomA)
	if c := e.ghostState(roomA, ghostA); len(c) != 0 {
		t.Errorf("the ghost's call.member %v, want it left", c)
	}
	if got := e.hs.notices(roomA, ghostA); !slices.Equal(got, []string{"WhatsApp call from " + label + " answered on another device"}) {
		t.Errorf("ghost notices %q", got)
	}
	if got := leg.calls(); len(got) != 0 {
		t.Errorf("WhatsApp leg calls %q, want none", got)
	}

	trig := e.ownerJoins(roomA)
	n := notification(roomA, owner, trig.ID)
	e.h.OnEvent(t.Context(), n)
	waitFor(t, "two declines", func() bool { return len(e.hs.declines(roomA, n.ID)) == 2 })
	waitFor(t, "the notice", func() bool { return len(e.hs.notices(roomA, bot)) == 1 })
	if got := e.hs.notices(roomA, bot)[0]; got != noticeCallEnded.text {
		t.Errorf("bot notice %q", got)
	}
	e.noDial(t)
	e.noNumbers(t)
}

func TestBelongsUntil(t *testing.T) {
	h := New(waNet, Config{Enabled: true}, Deps{}, zerolog.Nop())
	now := time.Now()
	for _, tc := range []struct {
		name string
		out  bridge.Outcome
		want time.Time // zero: none; else about this
	}{
		{"never rang", bridge.Outcome{}, time.Time{}},
		{"answered", bridge.Outcome{Rang: now.Add(-time.Minute), FirstJoin: now.Add(-50 * time.Second)}, time.Time{}},
		{"ended while ringing", bridge.Outcome{Rang: now.Add(-time.Minute)}, now.Add(LateAnswerWindow)},
		{"ring expired first", bridge.Outcome{Rang: now.Add(-100 * time.Second)},
			now.Add(-100*time.Second + bridge.MaxRingTimeout + LateAnswerWindow)},
		{"your connection was lost", bridge.Outcome{Rang: now.Add(-time.Minute), FirstJoin: now.Add(-50 * time.Second),
			Lost: now.Add(-30 * time.Second)}, now.Add(LateRejoinWindow)},
	} {
		got := h.belongsUntil(tc.out)
		if tc.want.IsZero() != got.until.IsZero() || got.until.Sub(tc.want).Abs() > time.Second ||
			got.rejoin != !tc.out.Lost.IsZero() {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRefusalWithoutNotificationExpires(t *testing.T) {
	e := newEnv(t, Config{})
	e.h.t.pendingWait = 50 * time.Millisecond
	e.attach()
	e.l.gate.Admit()
	trig := e.ownerJoins(roomA)
	waitFor(t, "the record to expire", func() bool { return e.idle(roomA) })
	n := notification(roomA, owner, trig.ID)
	e.h.OnEvent(t.Context(), n)
	time.Sleep(100 * time.Millisecond)
	if d := e.hs.declines(roomA, n.ID); len(d) != 0 {
		t.Errorf("a late notification was declined by %v", d)
	}
}

func TestDialFailureDeclines(t *testing.T) {
	for _, before := range []bool{true, false} {
		name := "notification after the failure"
		if before {
			name = "notification before the failure"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, Config{RingRecipientWorkaround: true})
			e.sess.dialErr = errors.New("no keys for the callee")
			e.attach()
			var n *event.Event
			if before {
				// Hold the ghost's join until the notification is in.
				release := make(chan struct{})
				e.beforeJoin = func() { <-release }
				trig := e.ownerJoins(roomA)
				n = notification(roomA, owner, trig.ID)
				e.h.OnEvent(t.Context(), n)
				close(release)
			} else {
				trig := e.ownerJoins(roomA)
				n = notification(roomA, owner, trig.ID)
				defer e.h.OnEvent(t.Context(), n) // after the call is over, below
			}
			e.ghostJoined(t)
			e.waitCallOver(roomA)
			if !before {
				e.h.OnEvent(t.Context(), n)
			}
			waitFor(t, "the bot's decline", func() bool { return len(e.hs.declines(roomA, n.ID)) > 0 })
			time.Sleep(50 * time.Millisecond)
			if got := e.hs.declines(roomA, n.ID); !slices.Equal(got, []id.UserID{bot}) {
				t.Errorf("declines from %v, want only the bot (the ghost had joined)", got)
			}
			if before { // sent before the ghost's leave
				leave := e.hs.stateSent(roomA, rtc.CallMemberType)
				decl := e.hs.sent(roomA, rtc.DeclineType)
				if last := leave[len(leave)-1]; len(last.Body) != 0 || !decl[0].Done.Before(last.At) {
					t.Errorf("decline at %v, ghost's leave %v at %v", decl[0].Done, last.Body, last.At)
				}
			}
			if !strings.Contains(strings.Join(e.hs.notices(roomA, ghostA), "|"), "Call to "+label+" failed") {
				t.Errorf("ghost notices %q", e.hs.notices(roomA, ghostA))
			}
		})
	}
}

func TestWorkaroundDeclines(t *testing.T) {
	for _, tc := range []struct {
		name     string
		end      func(e *env, leg *fakeLeg)
		declined bool
	}{
		{"declined", func(_ *env, leg *fakeLeg) { leg.end("rejected") }, true},
		{"missed", func(_ *env, leg *fakeLeg) { leg.end("timeout") }, true},
		{"answered", func(e *env, leg *fakeLeg) {
			leg.accept()
			time.Sleep(50 * time.Millisecond)
			e.ownerLeaves(roomA)
		}, false},
		{"cancelled", func(e *env, _ *fakeLeg) { e.ownerLeaves(roomA) }, false},
	} {
		for _, on := range []bool{true, false} {
			t.Run(tc.name+map[bool]string{true: "", false: " (switch off)"}[on], func(t *testing.T) {
				e := newEnv(t, Config{RingRecipientWorkaround: on, RingRecipientPulse: time.Millisecond})
				e.attach()
				trig := e.ownerJoins(roomA)
				n := notification(roomA, owner, trig.ID)
				e.h.OnEvent(t.Context(), n)
				e.ghostJoined(t)
				tc.end(e, e.dialled(t))
				e.waitCallOver(roomA)
				time.Sleep(50 * time.Millisecond)
				want := []id.UserID(nil)
				if tc.declined && on {
					want = []id.UserID{bot}
				}
				if got := e.hs.declines(roomA, n.ID); !slices.Equal(got, want) {
					t.Errorf("declines from %v, want %v", got, want)
				}
				if !e.idle(roomA) {
					t.Error("roomA's record is still open")
				}
			})
		}
	}
}

// botKey is the bot's pulse state key.
var botKey = rtc.StateKey(bot, BotDevice, "10")

func TestPulse(t *testing.T) {
	isBotJoin := func(r hsReq) bool {
		return r.Method == http.MethodPut && r.User == bot && len(r.Body) > 0 &&
			strings.HasSuffix(r.Path, "/state/"+rtc.CallMemberType+"/"+botKey)
	}
	isBotLeave := func(r hsReq) bool {
		return r.Method == http.MethodPost && r.User == bot && strings.HasSuffix(r.Path, "/send")
	}

	t.Run("posts on accept, empties after the pulse", func(t *testing.T) {
		const pulse = 300 * time.Millisecond
		e := newEnv(t, Config{RingRecipientWorkaround: true, RingRecipientPulse: pulse})
		e.attach()
		e.ownerJoins(roomA)
		e.ghostJoined(t)
		leg := e.dialled(t)
		time.Sleep(50 * time.Millisecond)
		if len(e.hs.requests(isBotJoin)) != 0 {
			t.Fatal("the bot joined before the accept")
		}
		leg.accept()
		waitFor(t, "the bot's join", func() bool { return len(e.hs.requests(isBotJoin)) == 1 })
		if mode := <-e.botModes; mode != bridge.VideoNone {
			t.Errorf("the bot's pulse joined with %v, want none", mode)
		}
		var markers []marker
		waitFor(t, "the bot's leave", func() bool {
			if len(markers) < 2 {
				markers = e.kv.markers(t)
			}
			return len(e.hs.requests(isBotLeave)) == 1
		})
		join, leave := e.hs.requests(isBotJoin)[0], e.hs.requests(isBotLeave)[0]
		if d := leave.At.Sub(join.Done); d < pulse || d > pulse+200*time.Millisecond {
			t.Errorf("the bot left %v after the homeserver answered its join, want %v", d, pulse)
		}
		if len(markers) != 2 || markers[0].User != ghostA || markers[1].User != bot || markers[1].Device != BotDevice {
			t.Errorf("markers during the pulse %+v, want the ghost's and the bot's", markers)
		}
		if c := e.hs.content(roomA, rtc.CallMemberType, botKey); len(c) != 0 {
			t.Errorf("the bot's membership is %v after the pulse", c)
		}
		waitFor(t, "the bot's marker removed", func() bool { return len(e.kv.markers(t)) == 1 })
		if e.hs.devicePuts(bot) != 1 {
			t.Errorf("bot device created %d times", e.hs.devicePuts(bot))
		}
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA)
	})

	t.Run("hung up during the hold", func(t *testing.T) {
		e := newEnv(t, Config{RingRecipientWorkaround: true, RingRecipientPulse: time.Minute})
		e.attach()
		e.ownerJoins(roomA)
		e.ghostJoined(t)
		e.dialled(t).accept()
		waitFor(t, "the bot's join", func() bool { return len(e.hs.requests(isBotJoin)) == 1 })
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA) // waits for the pulse
		if c := e.hs.content(roomA, rtc.CallMemberType, botKey); len(c) != 0 {
			t.Errorf("the bot's membership is %v after the call", c)
		}
		if ms := e.kv.markers(t); len(ms) != 0 {
			t.Errorf("markers left: %+v", ms)
		}
	})

	t.Run("switch off", func(t *testing.T) {
		e := newEnv(t, Config{RingRecipientPulse: time.Millisecond})
		e.attach()
		e.ownerJoins(roomA)
		e.ghostJoined(t)
		e.dialled(t).accept()
		time.Sleep(100 * time.Millisecond)
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA)
		if len(e.hs.requests(isBotJoin)) != 0 {
			t.Error("the bot joined with the workaround off")
		}
	})
}

// TestInbound bridges a voice and a video offer alike (m6-plan D11).
func TestInbound(t *testing.T) {
	for _, video := range []bool{false, true} {
		t.Run(fmt.Sprintf("video=%v", video), func(t *testing.T) {
			e := newEnv(t, Config{})
			e.attach()
			leg := e.incoming(e.l, "CALL1", peerA, video)
			if !e.h.Bridged(loginA, "CALL1") {
				t.Fatal("not recorded as bridged")
			}
			if c := e.ghostJoined(t); c.mode != bridge.IncomingVideo(video) {
				t.Errorf("the ghost joined with %v (m6-plan D12)", c.mode)
			}
			waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
			e.ownerJoins(roomA)
			waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
			e.ownerLeaves(roomA)
			e.waitCallOver(roomA)
			if got := e.hs.notices(roomA, ghostA); len(got) != 1 || !strings.HasPrefix(got[0], "WhatsApp call from "+label+" ended after") {
				t.Errorf("ghost notices %q (no start notice, one end notice)", got)
			}
			if e.sess.dials.Load() != 0 {
				t.Error("an inbound call dialled")
			}
			if logs := e.logs.String(); strings.Contains(logs, label) || !strings.Contains(logs, "<sensitive content omitted>") {
				t.Error("a log line names the contact (m5-plan §10), or mautrix logged no request bodies")
			}
			e.noNumbers(t)
			if len(e.hs.stateSent(roomA, "m.room.power_levels")) != 0 {
				t.Error("a migrated portal's power levels were changed")
			}
		})
	}
}

func TestInboundUnbridged(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(e *env)
		peer  string
	}{
		{"no portal", func(*env) {}, "333@lid"},
		{"busy", func(e *env) { e.l.gate.Admit() }, peerA},
		{"resolver failure", func(e *env) { e.res.err = errors.New("db down") }, peerA},
		{"detached", func(e *env) { e.h.Detach(e.l.key) }, peerA},
		{"detached during the lookup", func(e *env) {
			// Detach finds no call to wait for, so the offer must not start one.
			e.res.inbound = func() { e.h.Detach(e.l.key) }
		}, peerA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{})
			e.attach()
			tc.setup(e)
			e.incoming(e.l, "CALL1", tc.peer, false)
			if e.h.Bridged(loginA, "CALL1") {
				t.Error("bridged")
			}
			e.noDial(t)
			if !e.idle(roomA) {
				t.Error("roomA has a call")
			}
		})
	}
}

func TestUnmigratedPowerLevelsFixedBeforeJoin(t *testing.T) {
	e := newEnv(t, Config{})
	e.hs.portal(roomA, ghostA, false)
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	e.ghostJoined(t)
	pls := e.hs.stateSent(roomA, "m.room.power_levels")
	joins := e.hs.stateSent(roomA, rtc.CallMemberType)
	if len(pls) != 1 || pls[0].User != bot || !pls[0].Done.Before(joins[0].At) {
		t.Fatalf("power levels %v sent before the ghost's join at %v", pls, joins[0].At)
	}
	pl := e.hs.content(roomA, "m.room.power_levels", "")
	events, _ := pl["events"].(map[string]any)
	if events["org.matrix.msc3401.call.member"] != float64(0) || events["m.call.member"] != float64(0) ||
		events["m.room.tombstone"] != float64(100) || pl["users"] == nil {
		t.Errorf("power levels after the fix: %v", pl)
	}
	if want := `"` + string(bot) + `":9001`; !strings.Contains(pls[0].Raw, want) { // an integer, as Synapse demands
		t.Errorf("sent %s, want %s in it", pls[0].Raw, want)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)

	// Fixed once: the next call sends none.
	leg = e.incoming(e.l, "CALL2", peerA, false)
	e.ghostJoined(t)
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	if n := len(e.hs.stateSent(roomA, "m.room.power_levels")); n != 1 {
		t.Errorf("power levels sent %d times", n)
	}
}

func TestDeviceOncePerProcess(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	call := func(callID string) {
		t.Helper()
		leg := e.incoming(e.l, callID, peerA, false)
		e.ghostJoined(t)
		leg.end("hung up by the peer")
		e.waitCallOver(roomA)
	}
	call("CALL1")
	call("CALL2")
	if n := e.hs.devicePuts(ghostA); n != 1 {
		t.Fatalf("ghost device created %d times, want once", n)
	}
	e.hs.dropDevice(ghostA, GhostDevice) // deleted by an admin
	call("CALL3")
	if n := e.hs.devicePuts(ghostA); n != 2 {
		t.Errorf("ghost device created %d times, want again after M_UNKNOWN_DEVICE", n)
	}
	if strings.Count(e.logs.String(), "the call device is gone") != 1 {
		t.Error("no log of the recreated device")
	}
}

func TestMarkers(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	var atJoin []marker
	e.beforeJoin = func() { atJoin = e.kv.markers(t) }
	leg := e.incoming(e.l, "CALL1", peerA, false)
	e.ghostJoined(t)
	if len(atJoin) != 1 || atJoin[0].Room != roomA || atJoin[0].User != ghostA || atJoin[0].Device != GhostDevice ||
		atJoin[0].ID == "" {
		t.Fatalf("markers at the join %+v", atJoin)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers after the teardown %+v", ms)
	}

	// An old generation's late teardown removes its own entry only, also when the new
	// call's entry has the same room, user and device.
	l2 := &login{login: loginA, log: zerolog.Nop()}
	unmarkOld := e.h.mark(e.l, marker{Room: roomA, User: ghostA, Device: GhostDevice})
	unmarkNew := e.h.mark(l2, marker{Room: roomA, User: ghostA, Device: GhostDevice})
	unmarkOld()
	if ms := e.kv.markers(t); len(ms) != 1 {
		t.Fatalf("markers %+v, want the new call's", ms)
	}
	unmarkNew()
	if _, ok := e.kv.m[waNet.markersKey(loginA)]; ok {
		t.Error("an empty marker list stays in the KV store")
	}
}

func TestSweep(t *testing.T) {
	e := newEnv(t, Config{})
	ghostKey := rtc.StateKey(ghostA, GhostDevice, "10")
	e.hs.mu.Lock()
	e.hs.setState(roomA, rtc.CallMemberType, ghostKey, ghostA, rtc.MemberContent(ghostA, GhostDevice, "https://lk.hs", roomA, rtc.IntentAudio))
	e.hs.setState(roomB, rtc.CallMemberType, rtc.StateKey(ghostB, GhostDevice, "10"), ghostB, map[string]any{})
	e.hs.mu.Unlock()
	e.kv.setMarkers(t,
		marker{Room: roomA, User: ghostA, Device: GhostDevice, ID: "1"}, // non-empty: cleared
		marker{Room: roomB, User: ghostB, Device: GhostDevice, ID: "2"}, // already empty
		marker{Room: roomB, User: bot, Device: BotDevice, ID: "3"})      // never sent
	release := make(chan struct{})
	defer func() { // a failed check must not leave the held request blocking the server's Close
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	held := make(chan struct{}, 1)
	e.hs.setHold(func(r hsReq) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.Path, ghostKey) {
			held <- struct{}{}
			<-release
		}
	})
	l := e.h.Attach("gen1", loginA, owner, e.sess)
	e.l = l
	<-held
	// Meanwhile the gate is held: an offer is not bridged, a trigger is refused.
	e.incoming(l, "CALL1", peerA, false)
	if e.h.Bridged(loginA, "CALL1") {
		t.Error("an offer during the sweep was bridged")
	}
	e.ownerJoins(roomB)
	waitFor(t, "the refusal notice", func() bool { return len(e.hs.notices(roomB, bot)) == 1 })
	if got := e.hs.notices(roomB, bot)[0]; got != noticeSweeping.text {
		t.Errorf("notice %q", got)
	}
	close(release)
	e.waitSwept(l)
	e.hs.setHold(nil)
	if c := e.ghostState(roomA, ghostA); len(c) != 0 {
		t.Errorf("roomA's ghost membership %v after the sweep", c)
	}
	puts := e.hs.requests(func(r hsReq) bool {
		return r.Method == http.MethodPut && strings.Contains(r.Path, "/state/"+rtc.CallMemberType+"/")
	})
	if len(puts) != 1 || puts[0].User != ghostA {
		t.Errorf("sweep sent %d memberships, want the one non-empty", len(puts))
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers after the sweep %+v", ms)
	}
	// Then the next trigger works.
	e.ownerLeaves(roomB)
	e.ownerJoins(roomA)
	e.ghostJoined(t)
	e.dialled(t)
	e.ownerLeaves(roomA)
	e.waitCallOver(roomA)
	if logs := e.logs.String(); !strings.Contains(logs, "cleared a call membership left over from the last run") ||
		!strings.Contains(logs, `"login":"`+logid.Hash(string(loginA))+`"`) {
		t.Error("no log of the cleared membership, or none names the login by its hash")
	}
	e.noNumbers(t)
}

func TestDetach(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	release := make(chan struct{})
	defer close(release)
	e.hangup = func() { <-release } // the Matrix leave hangs
	leg := e.incoming(e.l, "CALL1", peerA, false)
	call := e.ghostJoined(t)
	e.ownerJoins(roomA)
	waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })

	start := time.Now()
	e.h.Detach("gen1")
	if d := time.Since(start); d < DetachTimeout || d > DetachTimeout+time.Second {
		t.Errorf("Detach took %v, want the %v bound", d, DetachTimeout)
	}
	call.mu.Lock()
	matrixAt := call.hungUpAt
	call.mu.Unlock()
	leg.mu.Lock()
	waAt := leg.hungUpAt
	leg.mu.Unlock()
	if waAt.IsZero() || matrixAt.IsZero() || !waAt.Before(matrixAt) {
		t.Errorf("WhatsApp hung up at %v, Matrix at %v: want WhatsApp first", waAt, matrixAt)
	}
	start = time.Now()
	e.h.Detach("gen1") // the old key again
	e.h.Detach("unknown")
	if time.Since(start) > 50*time.Millisecond {
		t.Error("detaching an old key waited")
	}
	e.l = nil
}

func TestReattach(t *testing.T) {
	e := newEnv(t, Config{})
	l1 := e.attach()
	l2 := e.h.Attach("gen2", loginA, owner, e.sess) // without a Detach of gen1
	e.l = l2
	e.waitSwept(l2)
	if l1.ctx.Err() == nil {
		t.Error("the old generation is still attached")
	}
	e.h.Detach("gen1") // late, after re-login: a no-op
	e.ownerJoins(roomA)
	e.ghostJoined(t)
	e.dialled(t)
	e.ownerLeaves(roomA)
	e.waitCallOver(roomA)
}

func TestStickyMemberWarnsOnce(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	sticky := func(room id.RoomID) *event.Event {
		return &event.Event{Type: stickyMemberEventType, Sender: owner, RoomID: room, ID: "$sticky",
			Timestamp: time.Now().UnixMilli(), Content: event.Content{Raw: map[string]any{"msc4354_sticky_key": "x"}}}
	}
	e.h.OnEvent(t.Context(), sticky(roomA))
	e.h.OnEvent(t.Context(), sticky(roomA))
	e.h.OnEvent(t.Context(), sticky(roomB))
	if n := strings.Count(e.logs.String(), "Matrix 2.0 call membership"); n != 2 {
		t.Errorf("%d warnings, want one per room", n)
	}
	e.noDial(t)
	if len(e.hs.notices(roomA, bot)) != 0 {
		t.Error("the bot posted")
	}
}

func TestBridgedExpires(t *testing.T) {
	e := newEnv(t, Config{})
	e.h.t.recordMaxAge = 50 * time.Millisecond
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	if !e.h.Bridged(loginA, "CALL1") {
		t.Fatal("not bridged")
	}
	e.ghostJoined(t)
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	time.Sleep(60 * time.Millisecond)
	if e.h.Bridged(loginA, "CALL1") {
		t.Error("the record did not expire")
	}
	leg = e.incoming(e.l, "CALL2", peerA, false)
	e.ghostJoined(t)
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	e.h.mu.Lock()
	_, kept := e.h.bridged[bridgedKey{loginA, "CALL1"}]
	e.h.mu.Unlock()
	if kept {
		t.Error("the expired record was not dropped")
	}
}

func TestLegacyInviteRejected(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	invite := func(room id.RoomID, sender id.UserID) {
		e.h.OnEvent(t.Context(), &event.Event{Type: event.CallInvite, Sender: sender, RoomID: room, ID: "$inv",
			Content: event.Content{Raw: map[string]any{"call_id": "legacy1", "version": "1"}}})
	}
	invite(roomA, owner)
	waitFor(t, "the reject", func() bool { return len(e.hs.sent(roomA, event.CallReject.Type)) == 1 })
	r := e.hs.sent(roomA, event.CallReject.Type)[0]
	if r.User != ghostA || r.Body["call_id"] != "legacy1" || r.Body["party_id"] != string(GhostDevice) {
		t.Errorf("reject %+v", r)
	}
	invite(roomA, ghostA)
	invite(roomX, owner)
	time.Sleep(100 * time.Millisecond)
	if n := len(e.hs.sent(roomA, event.CallReject.Type)) + len(e.hs.sent(roomX, event.CallReject.Type)); n != 1 {
		t.Errorf("%d rejects, want 1", n)
	}
}

// The requests the hub makes as the ghost get no answer: the lines name the ghost without its
// number.
func TestGhostErrorsMasked(t *testing.T) {
	e := newEnv(t, Config{})
	e.h.d.NewClient = func(u id.UserID) *mautrix.Client {
		cli := e.client(u)
		cli.HomeserverURL.Host, cli.Log = "127.0.0.1:1", zerolog.Nop() // mautrix's own lines are not ours
		return cli
	}
	e.h.OnEvent(t.Context(), &event.Event{Type: event.CallInvite, Sender: owner, RoomID: roomA, ID: "$inv",
		Content: event.Content{Raw: map[string]any{"call_id": "legacy1", "version": "1"}}})
	e.h.sendDeclines(t.Context(), roomA, "$ring", []id.UserID{ghostA})
	masked := "whatsapp_pn-" + logid.Hash("4917300000001")
	for _, msg := range []string{"rejecting a legacy call invite failed", "declining the ring notification failed"} {
		waitFor(t, msg, func() bool { return e.logs.line(msg) != nil })
		if err, _ := e.logs.line(msg)["error"].(string); !strings.Contains(err, masked) || strings.Contains(err, "4917300000001") {
			t.Errorf("%s: the error %q, want the ghost masked", msg, err)
		}
	}
}

// TestDeclineRoutedToCall: a decline of the ghost's ring reaches the inbound call.
func TestDeclineRoutedToCall(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	call := e.ghostJoined(t)
	var ring id.EventID
	waitFor(t, "the ring", func() bool {
		call.mu.Lock()
		defer call.mu.Unlock()
		ring = call.ring
		return ring != ""
	})
	e.h.OnEvent(t.Context(), &event.Event{Type: rtc.DeclineEventType, Sender: owner, RoomID: roomA, ID: "$d",
		Content: event.Content{Raw: map[string]any{"m.relates_to": map[string]any{"rel_type": "m.reference",
			"event_id": string(ring)}}}})
	waitFor(t, "the reject", func() bool { return slices.Contains(leg.calls(), "reject") })
	e.waitCallOver(roomA)
	if got := e.hs.notices(roomA, ghostA); !slices.Equal(got, []string{"Declined WhatsApp call from " + label}) {
		t.Errorf("ghost notices %q", got)
	}
}

// videoCall is a MatrixCall that is a bridge.VideoTarget and a bridge.VideoSource.
type videoCall struct {
	bridge.MatrixCall
	bridge.VideoTarget
	bridge.VideoSource
}

// joinCall hands the core the join's own call, so bridge.Connect sees its optional
// interfaces, and keeps the sweep marker until the caller's unmark (m7-plan D37).
func TestJoinCallUnwrapped(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	inner := &videoCall{}
	e.h.join = func(context.Context, *mautrix.Client, id.RoomID, joinOptions, zerolog.Logger) (bridge.MatrixCall, error) {
		return inner, nil
	}
	call, unmark, err := e.h.joinCall(t.Context(), e.l, roomA, ghostA, GhostDevice, joinOptions{mode: bridge.VideoBridged}, e.h.log)
	if err != nil {
		t.Fatal(err)
	}
	if call != bridge.MatrixCall(inner) {
		t.Errorf("joinCall wrapped the call: %T", call)
	}
	if ms := e.kv.markers(t); len(ms) != 1 || ms[0].User != ghostA {
		t.Errorf("markers %+v, want the ghost's", ms)
	}
	unmark()
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers after unmark %+v", ms)
	}
}
