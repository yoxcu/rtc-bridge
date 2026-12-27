package portal

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// Group calls that someone else starts (D76).

const useYourPhone = "Incoming WhatsApp call from " + groupName + ". Use the WhatsApp app to answer: "

// rings are the ring notifications sent in roomG.
func (e *env) rings() int { return len(e.hs.sent(roomG, rtc.NotificationType)) }

func (e *env) waitRings(t *testing.T, n int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("ring %d", n), func() bool { return e.rings() == n })
}

// botNotices waits until the bot posted n notices in roomG and roomG's call is over.
func (e *env) botNotices(t *testing.T, n int) []string {
	t.Helper()
	e.waitCallOver(roomG)
	waitFor(t, "the bot's notices", func() bool { return len(e.hs.notices(roomG, bot)) >= n })
	got := e.hs.notices(roomG, bot)
	if len(got) != n {
		t.Fatalf("bot notices %q, want %d", got, n)
	}
	return got
}

// The bot rings the owner for the group, voice only, after the room's levels allow it;
// carol's join is no answer, the owner's is. It is the 1:1 path with the group as the chat:
// nothing is dialled or read from WhatsApp, and leaving hangs up.
func TestGroupOffer(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), true)
	leg := e.incoming(e.l, "CALL1", groupG, false)
	if !e.h.Bridged(loginA, "CALL1") {
		t.Fatal("not recorded as bridged")
	}
	c := e.ghostJoined(t)
	if c.cli.UserID != bot || c.cli.DeviceID != BotDevice || c.mode != bridge.VideoNone || c.people == nil {
		t.Errorf("joined as %s %s with %v, people %v", c.cli.UserID, c.cli.DeviceID, c.mode, c.people != nil)
	}
	if !c.For(owner) || c.For(carol) || c.For(ghostA) {
		t.Error("the call is not for the owner alone")
	}
	e.waitRings(t, 1)
	events, _ := e.hs.content(roomG, "m.room.power_levels", "")["events"].(map[string]any)
	if events[rtc.CallMemberType] != float64(0) || events[rtc.DeclineType] != float64(0) {
		t.Errorf("power levels %v", events)
	}
	e.joins(roomG, carol, "CDEV")
	time.Sleep(100 * time.Millisecond)
	if got := leg.calls(); len(got) != 0 {
		t.Fatalf("before the answer the leg got %q", got)
	}
	e.ownerJoins(roomG)
	waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
	e.ownerLeaves(roomG)
	got := e.botNotices(t, 1)[0]
	if !strings.HasPrefix(got, "WhatsApp call from "+groupName+" ended after ") || !strings.HasSuffix(got, ". "+groupLeaveHint) {
		t.Errorf("bot notice %q", got)
	}
	if got := leg.calls(); !slices.Equal(got, []string{"answer", "hangup everyone left the Matrix call"}) {
		t.Errorf("the leg got %q", got)
	}
	if e.sess.dials.Load() != 0 || e.sess.rosterReads.Load() != 0 {
		t.Error("an incoming call dialled, or read the group's members")
	}
	for _, g := range []id.UserID{ghostA, ghostB} {
		if e.hs.devicePuts(g) != 0 {
			t.Errorf("ghost %s took part", g)
		}
	}
	line := e.logs.line("incoming call: bridging it into the portal")
	if line["peer_jid"] != logid.Mask(groupG) || line["room_id"] != string(roomG) {
		t.Errorf("offer line %v", line)
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers left %+v", ms)
	}
	e.groupLogClean(t)
}

// A group call that others start as a video call rings as one where group video is on and the
// setting is video, with your camera in it; else as a voice call without (D84).
func TestGroupOfferVideo(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		video         bool
		want          bridge.VideoMode
	}{
		{"on", "video", true, bridge.VideoCall},
		{"the voice setting", "voice", true, bridge.VideoNone},
		{"group video off", "video", false, bridge.VideoNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := groupCalls(true)
			cfg.GroupCalls.Video = tc.video
			e := newGroupEnv(t, cfg, false)
			e.kv.set(waNet.settingKey(owner), tc.setting)
			leg := e.incoming(e.l, "CALL1", groupG, true)
			if !e.h.Bridged(loginA, "CALL1") {
				t.Fatal("not bridged")
			}
			if c := e.ghostJoined(t); c.mode != tc.want || c.peopleVideo != tc.want {
				t.Errorf("joined with %v, the tiles with %v, want %v", c.mode, c.peopleVideo, tc.want)
			}
			e.waitRings(t, 1)
			e.ownerJoins(roomG)
			waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
			leg.end("hung up by the peer")
			e.waitCallOver(roomG)
			e.groupLogClean(t)
		})
	}
}

// The members' tiles show their cameras in a voice call that others start, as in a plain
// `!wa call` (D73): not with the "calls voice" setting, nor while group video is off. Your
// camera is never part of it.
func TestGroupOfferCameras(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		video         bool
		people        bridge.VideoMode
	}{
		{"on", "video", true, bridge.VideoBridged},
		{"the voice setting", "voice", true, bridge.VideoNone},
		{"group video off", "video", false, bridge.VideoNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := groupCalls(true)
			cfg.GroupCalls.Video = tc.video
			e := newGroupEnv(t, cfg, false)
			e.kv.set(waNet.settingKey(owner), tc.setting)
			leg := e.incoming(e.l, "CALL1", groupG, false)
			if c := e.ghostJoined(t); c.mode != bridge.VideoNone || c.peopleVideo != tc.people {
				t.Errorf("joined with %v, the tiles with %v, want %v", c.mode, c.peopleVideo, tc.people)
			}
			leg.end("hung up by the peer")
			e.waitCallOver(roomG)
			if line := e.logs.line("incoming call: bridging it into the portal"); line["people_video_mode"] != tc.people.String() {
				t.Errorf("offer line %v", line)
			}
			e.groupLogClean(t)
		})
	}
}

// An offer that is not bridged leaves the room alone and one Info line; mautrix-whatsapp
// then posts its notice (Bridged is false).
func TestGroupOfferRefused(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cfg   Config
		video bool
		setup func(e *env)
		why   string
	}{
		{"not listed", Config{}, false, nil, "group calls are not switched on for this account"},
		{"another user's group calls", Config{GroupCalls: GroupCalls{Users: []id.UserID{carol}, Multi: true}}, false, nil,
			"group calls are not switched on for this account"},
		{"multi off", groupCalls(false), false, nil, "calls to groups with more than one other member are not switched on"},
		{"calls off", groupCalls(true), false, func(e *env) { e.kv.set(waNet.settingKey(owner), "off") },
			"calls are off for this account"},
		{"shared", groupCalls(true), false, func(e *env) { e.res.inboundErr = ErrSharedPortal }, ErrSharedPortal.Error()},
		{"no login", groupCalls(true), false, func(e *env) { e.res.inboundErr = fmt.Errorf("glue: %w", ErrNoLogin) },
			"glue: " + ErrNoLogin.Error()},
		{"no portal", groupCalls(true), false, func(e *env) { delete(e.res.rooms, roomG) }, ErrNoPortal.Error()},
		{"busy", groupCalls(true), false, func(e *env) { e.l.gate.Admit() }, "another call is active"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newGroupEnv(t, tc.cfg, false)
			if tc.setup != nil {
				tc.setup(e)
			}
			leg := e.incoming(e.l, "CALL1", groupG, tc.video)
			if e.h.Bridged(loginA, "CALL1") || !e.idle(roomG) {
				t.Error("bridged")
			}
			line := e.logs.line(notBridged)
			if line["why"] != tc.why || line["level"] != "info" {
				t.Errorf("line %v", line)
			}
			time.Sleep(50 * time.Millisecond)
			if len(e.calls) != 0 || len(e.hs.notices(roomG, bot)) != 0 || len(e.hs.stateSent(roomG, "m.room.power_levels")) != 0 ||
				len(leg.calls()) != 0 {
				t.Error("something was done about it")
			}
			e.groupLogClean(t)
		})
	}
}

// How an unanswered ring ends, what the room is told and what the leg is told: whatever
// ended it here also drops the call (EndLocally), a contact's call is left alone (D7).
func TestGroupOfferUnanswered(t *testing.T) {
	missed := "Missed WhatsApp call from " + groupName + ". " + groupLeaveHint
	for _, tc := range []struct {
		name   string
		end    func(e *env, c *fakeCall, leg *fakeLeg)
		notice string
		leg    []string
	}{
		{"nobody answers", func(*env, *fakeCall, *fakeLeg) {}, missed, []string{"drop"}},
		{"declined", func(e *env, c *fakeCall, _ *fakeLeg) { e.h.OnEvent(e.t.Context(), decline(roomG, rung(e.t, c))) },
			"Declined WhatsApp call from " + groupName + ". " + groupLeaveHint, []string{"reject"}},
		{"the caller hangs up", func(_ *env, _ *fakeCall, l *fakeLeg) { l.end("group_call_ended") }, missed, nil},
		{"your phone answers", func(_ *env, _ *fakeCall, l *fakeLeg) { l.end(bridge.AnsweredElsewhere) },
			"WhatsApp call from " + groupName + " answered on another device. " + groupLeaveHint, nil},
		{"shutdown", func(e *env, _ *fakeCall, _ *fakeLeg) { e.h.Detach(e.l.key) }, missed, []string{"drop"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newGroupEnv(t, groupCalls(true), false)
			if tc.name == "nobody answers" {
				e.h.t.ring = 200 * time.Millisecond
			}
			leg := e.incoming(e.l, "CALL1", groupG, false)
			c := e.ghostJoined(t)
			rung(t, c)
			tc.end(e, c, leg)
			if got := e.botNotices(t, 1)[0]; got != tc.notice {
				t.Errorf("notice %q", got)
			}
			if got := leg.calls(); !slices.Equal(got, tc.leg) {
				t.Errorf("the leg got %q, want %q", got, tc.leg)
			}
			if !e.h.Bridged(loginA, "CALL1") {
				t.Error("not recorded as bridged")
			}
		})
	}
	t.Run("a contact's call", func(t *testing.T) {
		e := newGroupEnv(t, groupCalls(true), false)
		e.h.t.ring = 200 * time.Millisecond
		leg := e.incoming(e.l, "CALL1", peerA, false)
		e.ghostJoined(t)
		e.waitCallOver(roomA)
		if got := leg.calls(); len(got) != 0 {
			t.Errorf("the leg got %q", got)
		}
	})
}

// Being in the room's Element call is no answer, nor is a client that may rejoin it by
// itself: the bot says so without joining, and the call is dropped here. A late answer to
// the last ring keeps no new one from ringing.
func TestGroupOfferNoAnswer(t *testing.T) {
	inCall := func(e *env) {
		evt := member(roomG, owner, "DEV", true, 0)
		e.hs.mu.Lock()
		e.hs.setState(roomG, rtc.CallMemberType, *evt.StateKey, owner, evt.Content.Raw)
		e.hs.mu.Unlock()
	}
	late := func(rejoin bool) func(e *env) {
		return func(e *env) {
			e.h.mu.Lock()
			e.h.late[roomG] = lateJoin{until: time.Now().Add(time.Minute), rejoin: rejoin}
			e.h.mu.Unlock()
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(e *env)
		why   bridge.NotRung // "": it rings
	}{
		{"you are in the call", inCall, bridge.AlreadyInCall},
		{"your client may rejoin", late(true), notRungRejoin},
		{"the call cannot be read", func(e *env) {
			e.hs.setHold(func(r hsReq) {
				if r.Method == http.MethodGet && r.Path == "v3/rooms/"+string(roomG)+"/state" {
					panic(http.ErrAbortHandler)
				}
			})
		}, notRungUnreadable},
		{"you left it a moment ago", func(e *env) { e.ownerLeaves(roomG) }, notRungRejoin},
		{"you left while its ring notification was awaited", func(e *env) {
			e.ownerJoins(roomG)
			e.ownerLeaves(roomG)
		}, notRungRejoin},
		{"you left longer ago", func(e *env) {
			e.h.t.lateRejoin = time.Millisecond
			e.ownerLeaves(roomG)
			time.Sleep(5 * time.Millisecond)
		}, ""},
		{"carol left", func(e *env) { e.h.OnEvent(context.Background(), member(roomG, carol, "CDEV", false, 0)) }, ""},
		{"a late answer may come", late(false), ""},
		{"carol is in the call", func(e *env) { e.joins(roomG, carol, "CDEV") }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newGroupEnv(t, groupCalls(true), false)
			tc.setup(e)
			leg := e.incoming(e.l, "CALL1", groupG, false)
			if !e.h.Bridged(loginA, "CALL1") {
				t.Error("mautrix-whatsapp would post its notice too")
			}
			if tc.why == "" {
				e.waitRings(t, 1)
				return
			}
			if got := e.botNotices(t, 1)[0]; got != useYourPhone+string(tc.why) {
				t.Errorf("notice %q", got)
			}
			if len(e.calls) != 0 || e.rings() != 0 || len(e.hs.stateSent(roomG, rtc.CallMemberType)) != 0 {
				t.Error("the bot joined or rang")
			}
			if got := leg.calls(); !slices.Equal(got, []string{"drop"}) {
				t.Errorf("the leg got %q", got)
			}
			e.groupLogClean(t)
		})
	}
}

// You join the room's Element call after that check and before the ring: still no answer.
func TestGroupOfferJoinBeforeRing(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.beforeJoin = func() { e.h.OnEvent(context.Background(), member(roomG, owner, "DEV", true, 0)) }
	leg := e.incoming(e.l, "CALL1", groupG, false)
	if got := e.botNotices(t, 1)[0]; got != useYourPhone+string(bridge.AlreadyInCall)+". "+groupLeaveHint {
		t.Errorf("notice %q", got)
	}
	if got := leg.calls(); e.rings() != 0 || !slices.Equal(got, []string{"drop"}) {
		t.Errorf("%d rings, the leg got %q", e.rings(), got)
	}
}

// The same call offered again after we stopped ringing rings again and repeats no notice;
// one that is not bridged then is not Bridged any more, so mautrix-whatsapp says something.
// While it runs, neither a repeat nor another login's offer of it changes its record.
func TestGroupOfferAgain(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.t.ring = 200 * time.Millisecond
	for n := 1; n <= 2; n++ {
		e.incoming(e.l, "CALL1", groupG, false)
		e.waitRings(t, n)
		if got := e.incoming(e.l, "CALL1", groupG, false).calls(); len(got) != 0 || !e.h.Bridged(loginA, "CALL1") {
			t.Errorf("a repeat while it rings: the leg got %q, bridged %v", got, e.h.Bridged(loginA, "CALL1"))
		}
		other := e.h.Attach("gen2", "other", owner, e.sess)
		e.waitSwept(other)
		e.incoming(other, "CALL1", groupG, false)
		if e.h.Bridged("other", "CALL1") || !e.h.Bridged(loginA, "CALL1") {
			t.Error("another login's offer of the call counts for this one")
		}
		e.h.Detach("gen2")
		e.botNotices(t, 1)
	}
	e.l.gate.Admit()
	e.incoming(e.l, "CALL1", groupG, false)
	e.l.gate.Release()
	if e.h.Bridged(loginA, "CALL1") {
		t.Error("an offer that is not bridged keeps the old record")
	}
}

// Hanging up in the call is no loss: the next call rings at once, also after a second leave
// event. A leave after the call ended may be one.
func TestGroupOfferAfterYouLeft(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.incoming(e.l, "CALL1", groupG, false)
	e.waitRings(t, 1)
	e.ownerJoins(roomG)
	e.ownerLeaves(roomG)
	e.botNotices(t, 1)
	e.ownerLeaves(roomG)

	leg := e.incoming(e.l, "CALL2", groupG, false)
	e.waitRings(t, 2)
	e.ownerJoins(roomG)
	waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
	leg.end("group_call_ended")
	e.botNotices(t, 2)
	e.ownerLeaves(roomG)

	leg = e.incoming(e.l, "CALL3", groupG, false)
	if got := e.botNotices(t, 3)[2]; got != useYourPhone+string(notRungRejoin) {
		t.Errorf("notice %q", got)
	}
	e.ownerJoins(roomG) // the rejoin
	if got := leg.calls(); e.rings() != 2 || slices.Contains(got, "answer") {
		t.Errorf("%d rings, the leg got %q", e.rings(), got)
	}
}

// Once the ring is over the call is not live any more, though our side takes a while to
// leave the room: offered again meanwhile it is not bridged, so mautrix-whatsapp says
// something. An answered one stays ours to the end.
func TestGroupOfferAgainDuringTheTeardown(t *testing.T) {
	for _, tc := range []struct {
		name     string
		peer     string
		answered bool
	}{{"unanswered", groupG, false}, {"answered", groupG, true}, {"a contact's", peerA, false}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newGroupEnv(t, groupCalls(true), false)
			room := roomG
			if tc.peer == peerA {
				room = roomA
			}
			hanging, release := make(chan struct{}), make(chan struct{})
			e.hangup = func() { close(hanging); <-release }
			leg := e.incoming(e.l, "CALL1", tc.peer, false)
			rung(t, e.ghostJoined(t))
			if tc.answered {
				e.ownerJoins(room)
				waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
			}
			leg.end("group_call_ended")
			<-hanging
			if !e.h.Bridged(loginA, "CALL1") {
				t.Error("the ended call got mautrix-whatsapp's notice too")
			}
			e.incoming(e.l, "CALL1", tc.peer, false)
			if got := e.h.Bridged(loginA, "CALL1"); got != tc.answered {
				t.Errorf("offered again: bridged %v, want %v", got, tc.answered)
			}
			close(release)
			e.waitCallOver(room)
		})
	}
}

// You join the room's Element call while the ring's request is under way: no answer. A room
// that cannot be rung ends the call at once, with a word, and frees the login.
func TestGroupOfferRingRequest(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fails bool
		why   bridge.NotRung
	}{{"a join meanwhile", false, bridge.AlreadyInCall}, {"it fails", true, bridge.RingFailed}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newGroupEnv(t, groupCalls(true), false)
			e.hs.setHold(func(r hsReq) {
				if r.Method != http.MethodPut || !strings.Contains(r.Path, rtc.NotificationType) {
					return
				}
				if tc.fails {
					panic(http.ErrAbortHandler)
				}
				e.h.OnEvent(context.Background(), member(roomG, owner, "DEV", true, 0))
			})
			leg := e.incoming(e.l, "CALL1", groupG, false)
			if got := e.botNotices(t, 1)[0]; got != useYourPhone+string(tc.why)+". "+groupLeaveHint {
				t.Errorf("notice %q", got)
			}
			if got := leg.calls(); !slices.Equal(got, []string{"drop"}) {
				t.Errorf("the leg got %q", got)
			}
		})
	}
}

// The login has one call at a time: while a group call rings, a contact's call is not
// bridged and none can be started.
func TestGroupOfferHoldsTheGate(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.incoming(e.l, "CALL1", groupG, false)
	e.waitRings(t, 1)
	e.incoming(e.l, "CALL2", peerA, false)
	if e.h.Bridged(loginA, "CALL2") {
		t.Error("a contact's call was bridged")
	}
	if got := e.call(roomA, owner); got != noticeBusy.text {
		t.Errorf("`!wa call`: %q", got)
	}
}
