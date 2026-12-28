package portal

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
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

// groupName is roomG's name (bridgev2's Portal.Name): its calls' label, never logged.
const groupName = "Family"

// groupCalls is a config with group calls on for the owner, multi as given (m8-plan D65).
func groupCalls(multi bool) Config {
	return Config{GroupCalls: GroupCalls{Users: []id.UserID{owner}, Multi: multi}}
}

// newGroupEnv is newEnv with roomG, the group portal of groupG (an announcement group if
// announce), whose members are membersG; loginA is attached.
func newGroupEnv(t *testing.T, cfg Config, announce bool) *env {
	e := newEnv(t, cfg)
	e.res.rooms[roomG] = Room{ID: roomG, Owner: owner, Peer: groupG, Group: true, Name: groupName}
	e.hs.groupPortal(roomG, announce)
	e.sess.targets = membersG
	e.attach()
	return e
}

// lateGroup is a setup after a call in roomG that a membership of yours may still belong to:
// your connection was lost in it, or nobody answered its ring.
func lateGroup(lost bool) func(*env) {
	return func(e *env) {
		e.h.mu.Lock()
		defer e.h.mu.Unlock()
		e.h.late[roomG] = lateJoin{until: time.Now().Add(time.Minute), rejoin: lost}
	}
}

// joins sends user's active call.member for device in room, as state and as the event.
func (e *env) joins(room id.RoomID, user id.UserID, device id.DeviceID) {
	evt := member(room, user, device, true, 0)
	e.hs.mu.Lock()
	e.hs.setState(room, rtc.CallMemberType, *evt.StateKey, user, evt.Content.Raw)
	e.hs.mu.Unlock()
	e.h.OnEvent(e.t.Context(), evt)
}

// groupLogClean fails t if the log names the group otherwise than by LogPeer, its old-style
// ID's number, or the group's name (m8-plan D55, D56); then noNumbers.
func (e *env) groupLogClean(t *testing.T) {
	t.Helper()
	log := e.logs.String()
	for _, s := range []string{groupID, "4917300000009", groupName} {
		if strings.Contains(log, s) {
			t.Errorf("the log holds %q", s)
		}
	}
	e.noNumbers(t)
}

func TestRoomGroup(t *testing.T) {
	dm := Room{ID: roomA, Ghost: ghostA, Owner: owner, Peer: peerA}
	g := Room{ID: roomG, Owner: owner, Peer: groupG, Group: true, Name: groupName}
	sess, h := newFakeSession(), New(waNet, Config{Enabled: true}, Deps{Bot: bot}, zerolog.Nop())
	if dm.Group || !g.Group {
		t.Error("Group")
	}
	if u, d := h.identity(dm); u != ghostA || d != GhostDevice {
		t.Errorf("a DM portal's identity %s %s", u, d)
	}
	if u, d := h.identity(g); u != bot || d != BotDevice {
		t.Errorf("a group portal's identity %s %s", u, d)
	}
	if dm.callers() != nil {
		t.Error("a DM portal names callers")
	}
	if c := g.callers(); !c(owner) || c(carol) || c(bot) || c(ghostA) {
		t.Error("a group portal's callers are not the owner alone")
	}
	if fmt.Sprint(dm.levels()) != fmt.Sprint(callLevels) || len(g.levels()) != len(callLevels)+1 ||
		g.levels()[rtc.DeclineEventType] != 0 {
		t.Errorf("levels: DM %v, group %v", dm.levels(), g.levels())
	}
	for typ, level := range callLevels {
		if l, ok := g.levels()[typ]; !ok || l != level {
			t.Errorf("groupLevels lack callLevels' %s", typ.Type)
		}
	}
	if got := dm.label(t.Context(), sess); got != label {
		t.Errorf("a DM portal's label %q", got)
	}
	if got := g.label(t.Context(), sess); got != groupName {
		t.Errorf("a group portal's label %q", got)
	}
	if got := (Room{Peer: groupG, Group: true}).label(t.Context(), sess); got != "the group" {
		t.Errorf("an unnamed group portal's label %q", got)
	}
}

// `!wa call` in a group portal (m8-plan D45-D51, D55, D57): the group reply; the bot
// joins as WABOT, voice only for the owner alone, after groupLevels are written (an
// announcement group keeps its other levels); carol's join dials nothing; the owner's
// dials the members read before the ring, once; the bot's end notice names the group and
// says to leave. No pulse, no ghost (the leg has no people here; see people_test.go), no
// group ID, number or name in the log.
func TestGroupCallCommand(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), true)
	if reply := e.call(roomG, owner); reply != replyGroupRing {
		t.Fatalf("reply %q", reply)
	}
	c := e.ghostJoined(t)
	if c.cli.UserID != bot || c.cli.DeviceID != BotDevice || c.mode != bridge.VideoNone {
		t.Errorf("joined as %s %s with %v", c.cli.UserID, c.cli.DeviceID, c.mode)
	}
	if !c.For(owner) || c.For(carol) || c.For(ghostA) {
		t.Error("the call is not for the owner alone")
	}
	ring := rung(t, c)
	pl := e.hs.content(roomG, "m.room.power_levels", "")
	events, _ := pl["events"].(map[string]any)
	for _, typ := range []string{rtc.CallMemberType, "m.call.member", rtc.DeclineType} {
		if events[typ] != float64(0) {
			t.Errorf("power level of %s: %v", typ, events[typ])
		}
	}
	if events["m.room.name"] != float64(50) || pl["events_default"] != float64(50) || pl["state_default"] != float64(99) {
		t.Errorf("the group's own levels changed: %v", pl)
	}
	var plAt, ringAt int
	for i, r := range e.hs.requests(func(hsReq) bool { return true }) {
		switch {
		case strings.HasPrefix(r.Path, "v3/rooms/"+string(roomG)+"/state/m.room.power_levels/"):
			plAt = i
		case strings.HasPrefix(r.Path, "v3/rooms/"+string(roomG)+"/send/"+rtc.NotificationType+"/"):
			ringAt = i
		}
	}
	if plAt == 0 || plAt > ringAt {
		t.Errorf("power levels at request %d, the ring at %d", plAt, ringAt)
	}
	if ring == "" {
		t.Error("no ring")
	}

	e.joins(roomG, carol, "CDEV")
	time.Sleep(100 * time.Millisecond)
	if n := e.sess.dials.Load(); n != 0 {
		t.Fatalf("carol's join dialled %d times", n)
	}
	e.ownerJoins(roomG) // the answer
	leg := e.dialled(t)
	if leg.group != groupG || !slices.Equal(leg.targets, membersG) || leg.video {
		t.Errorf("dialled %v %v video %v", leg.group, leg.targets, leg.video)
	}
	leg.accept()
	e.ownerLeaves(roomG)
	e.waitCallOver(roomG)
	if n, reads := e.sess.dials.Load(), e.sess.rosterReads.Load(); n != 1 || reads != 1 {
		t.Errorf("dialled %d times, read the roster %d times", n, reads)
	}
	if len(e.botModes) != 0 {
		t.Error("the bot pulsed")
	}
	got := e.hs.notices(roomG, bot)
	if len(got) != 1 || !strings.HasPrefix(got[0], "WhatsApp call to "+groupName+" ended after ") ||
		!strings.HasSuffix(got[0], ". "+groupLeaveHint) {
		t.Errorf("bot notices %q", got)
	}
	for _, g := range []id.UserID{ghostA, ghostB} {
		if n := e.hs.devicePuts(g); n != 0 || len(e.hs.notices(roomG, g)) != 0 {
			t.Errorf("ghost %s took part", g)
		}
	}
	line := e.logs.line("call command: ringing you, then calling the group on WhatsApp")
	if line["peer_jid"] != logid.Mask(groupG) || line["members"] != float64(len(membersG)) {
		t.Errorf("command line %v", line)
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers left %+v", ms)
	}
	e.groupLogClean(t)
}

// D51's 1:1 call: a group with one other member is called with multi off; the dial gets
// that one member (DialGroup makes it a 1:1 call).
func TestGroupCallCommandOneMember(t *testing.T) {
	e := newGroupEnv(t, groupCalls(false), false)
	e.sess.targets = membersG[:1]
	if reply := e.call(roomG, owner); reply != replyGroupRing {
		t.Fatalf("reply %q", reply)
	}
	rung(t, e.ghostJoined(t))
	e.ownerJoins(roomG)
	leg := e.dialled(t)
	if !slices.Equal(leg.targets, membersG[:1]) {
		t.Errorf("dialled %v", leg.targets)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomG)
	e.groupLogClean(t)
}

// A DM call has the mode it was given and no tiles; a group call has video only if group
// video is on: then it is a video call or has no video of yours, and its tiles have the mode.
func TestVideoModes(t *testing.T) {
	dm, g := Room{Ghost: ghostA, Peer: peerA}, Room{Peer: groupG, Group: true}
	for _, on := range []bool{false, true} {
		h := &Hub{cfg: Config{GroupCalls: GroupCalls{Video: on}}}
		for _, m := range []bridge.VideoMode{bridge.VideoBridged, bridge.VideoCall, bridge.VideoNone} {
			if yours, people := h.videoModes(dm, m); yours != m || people != bridge.VideoNone {
				t.Errorf("DM, %v: %v, people %v", m, yours, people)
			}
			wantYours, wantPeople := bridge.VideoNone, bridge.VideoNone
			if on {
				wantPeople = m
			}
			if on && m == bridge.VideoCall {
				wantYours = m
			}
			if yours, people := h.videoModes(g, m); yours != wantYours || people != wantPeople {
				t.Errorf("group, video %v, %v: %v, people %v", on, m, yours, people)
			}
		}
	}
}

// `!wa call video` in a group portal (m8b-plan 4.1): the bot joins and dials as a video call,
// also to a group's one other member; with the "calls voice" setting it is a voice call and
// the reply says why. The members' tiles show their cameras also in a plain `!wa call`, but
// not with that setting, nor while group video is off.
func TestGroupCallCommandVideo(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		args          []string
		members       int
		reply         string
		mode, people  bridge.VideoMode
	}{
		{"video", "", []string{"video"}, len(membersG), "Answer the ring here to call this group on WhatsApp as a " +
			"video call. Every member's phone rings, unless a call is already running in the group: then you join it.", bridge.VideoCall, bridge.VideoCall},
		{"any case, one member", "video", []string{"Video"}, 1, replyGroupVideoRing, bridge.VideoCall, bridge.VideoCall},
		{"the voice setting", "voice", []string{"video"}, len(membersG), "Answer the ring here to call this group on " +
			"WhatsApp. Every member's phone rings, unless a call is already running in the group: then you join it. It is a voice call and nobody sees your camera: video is off for you " +
			"(`!wa calls voice`).", bridge.VideoNone, bridge.VideoNone},
		{"no argument", "video", nil, len(membersG), replyGroupRing, bridge.VideoNone, bridge.VideoBridged},
		{"group video off", "video", nil, len(membersG), replyGroupRing, bridge.VideoNone, bridge.VideoNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := groupCalls(true)
			cfg.GroupCalls.Video = tc.name != "group video off"
			e := newGroupEnv(t, cfg, false)
			e.sess.targets = membersG[:tc.members]
			if tc.setting != "" {
				e.kv.set(waNet.settingKey(owner), tc.setting)
			}
			if reply := e.call(roomG, owner, tc.args...); reply != tc.reply {
				t.Fatalf("reply %q, want %q", reply, tc.reply)
			}
			c := e.ghostJoined(t)
			if c.mode != tc.mode || c.For(carol) || !c.For(owner) {
				t.Errorf("joined with %v, want %v, for the owner alone", c.mode, tc.mode)
			}
			if c.peopleVideo != tc.people {
				t.Errorf("the members' tiles join with %v, want %v", c.peopleVideo, tc.people)
			}
			rung(t, c)
			e.ownerJoins(roomG)
			leg := e.dialled(t)
			if leg.group != groupG || !slices.Equal(leg.targets, membersG[:tc.members]) ||
				leg.video != (tc.mode == bridge.VideoCall) {
				t.Errorf("dialled %v %v video %v", leg.group, leg.targets, leg.video)
			}
			leg.end("hung up by the peer")
			e.waitCallOver(roomG)
			line := e.logs.line("call command: ringing you, then calling the group on WhatsApp")
			if line["video_mode"] != tc.mode.String() || line["people_video_mode"] != tc.people.String() {
				t.Errorf("command line %v", line)
			}
			e.groupLogClean(t)
		})
	}
}

// Every group refusal is the command's reply before any ring: nothing joined or dialled,
// the room idle, the refusal logged by kind; the roster is read only when the checks
// before it passed: D65's list first (also for a shared portal or one without your
// login), then the local refusals in a DM portal's order.
func TestGroupCallCommandRefused(t *testing.T) {
	inCall := func(e *env) {
		evt := member(roomG, owner, "DEV", true, 0)
		e.hs.mu.Lock()
		e.hs.setState(roomG, rtc.CallMemberType, *evt.StateKey, owner, evt.Content.Raw)
		e.hs.mu.Unlock()
	}
	many := make([]string, 32)
	for i := range many {
		many[i] = fmt.Sprint(100000000000000+i, "@lid")
	}
	shared := func(e *env) { e.res.groupErr = ErrSharedPortal }
	noLogin := func(e *env) { e.res.groupErr = fmt.Errorf("glue: %w", ErrNoLogin) }
	for _, tc := range []struct {
		name, kind, reply string
		cfg               *Config // nil: groupCalls(true)
		args              []string
		reads             int32
		setup             func(e *env)
	}{
		{name: "not listed", kind: "group_calls_off", reply: replyGroupsOff.text, cfg: &Config{}},
		{name: "another user's group calls", kind: "group_calls_off", reply: replyGroupsOff.text,
			cfg: &Config{GroupCalls: GroupCalls{Users: []id.UserID{carol}, Multi: true}}},
		{name: "shared", kind: "shared", reply: replyShared.text, setup: shared},
		{name: "shared, not listed", kind: "group_calls_off", reply: replyGroupsOff.text, cfg: &Config{},
			setup: shared},
		{name: "no login", kind: "no_login", reply: "`!wa call` works only in a WhatsApp chat your account is in",
			setup: noLogin},
		{name: "no login, not listed", kind: "group_calls_off", reply: replyGroupsOff.text, cfg: &Config{},
			setup: noLogin},
		{name: "not connected", kind: "not_connected", reply: noticeNotConnected.text,
			setup: func(e *env) { e.sess.disconnected.Store(true) }},
		{name: "calls off, not connected", kind: "calls_off", reply: noticeCallsOff("!wa").text, setup: func(e *env) {
			e.kv.set(waNet.settingKey(owner), "off")
			e.sess.disconnected.Store(true)
		}},
		{name: "setting unreadable", kind: "setting_unreadable", reply: noticeSettingUnreadable.text,
			setup: func(e *env) { e.kv.set(waNet.settingKey(owner), "loud") }},
		{name: "roster unreadable", kind: "roster_unreadable", reply: replyRoster.text, reads: 1,
			setup: func(e *env) { e.sess.targetsErr = errors.New("iq timed out") }},
		{name: "no members", kind: "no_members", reply: replyNoMembers.text, reads: 1,
			setup: func(e *env) { e.sess.targets = nil }},
		{name: "32 members", kind: "too_large", reads: 1,
			reply: "A WhatsApp group call rings at most 31 other members; this group has 32.",
			setup: func(e *env) { e.sess.targets = many }},
		{name: "multi off", kind: "multi_off", reply: replyMultiOff.text, cfg: new(groupCalls(false)), reads: 1},
		{name: "you are in the call", kind: "in_element_call", reads: 1,
			reply: replyInElementCall("!wa").text, setup: inCall},
		{name: "call state unreadable", kind: "call_state_unreadable", reply: replyCallState.text, reads: 1,
			setup: func(e *env) {
				e.h.d.NewClient = func(u id.UserID) *mautrix.Client {
					cli := e.client(u)
					cli.HomeserverURL, _ = url.Parse("http://127.0.0.1:1") // refused
					return cli
				}
			}},
		{name: "video off", kind: "group_video_off", args: []string{"video"}, reply: "Group video calls are not switched " +
			"on yet on this bridge, so nobody was called. For a voice call, send `!wa call`."},
		{name: "video, one member, multi and video off", kind: "group_video_off", args: []string{"video"},
			reply: replyGroupVideoOff("!wa").text, cfg: new(groupCalls(false)),
			setup: func(e *env) { e.sess.targets = membersG[:1] }},
		{name: "video, not listed", kind: "group_calls_off", args: []string{"video"}, reply: replyGroupsOff.text,
			cfg: &Config{GroupCalls: GroupCalls{Multi: true, Video: true}}},
		{name: "video, multi off", kind: "multi_off", args: []string{"video"}, reply: replyMultiOff.text, reads: 1,
			cfg: &Config{GroupCalls: GroupCalls{Users: []id.UserID{owner}, Video: true}}},
		{name: "late answer", kind: "call_ended", reply: noticeGroupCallEnded("!wa", false).text, setup: lateGroup(false)},
		{name: "after a lost connection", kind: "call_ended", reply: noticeGroupCallEnded("!wa", true).text,
			setup: lateGroup(true)},
		{name: "calls off", kind: "calls_off", reply: noticeCallsOff("!wa").text,
			setup: func(e *env) { e.kv.set(waNet.settingKey(owner), "off") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := groupCalls(true)
			if tc.cfg != nil {
				cfg = *tc.cfg
			}
			e := newGroupEnv(t, cfg, false)
			if tc.setup != nil {
				tc.setup(e)
			}
			if reply := e.call(roomG, owner, tc.args...); reply != tc.reply {
				t.Errorf("reply %q, want %q", reply, tc.reply)
			}
			e.noDial(t)
			if !e.idle(roomG) {
				t.Error("roomG has a call or a pending decline")
			}
			if n := e.sess.rosterReads.Load(); n != tc.reads {
				t.Errorf("read the roster %d times, want %d", n, tc.reads)
			}
			if line := e.logs.line("call command refused"); line["why"] != tc.kind || line["start"] != "command" {
				t.Errorf("refusal line %v, want why=%s", line, tc.kind)
			}
			if tc.name == "roster unreadable" && e.logs.line("reading the group's members failed") == nil {
				t.Error("no Warn for the failed roster read")
			}
			if tc.name == "call state unreadable" && e.logs.line("reading the room's call memberships failed") == nil {
				t.Error("no Warn for the failed state read")
			}
			if strings.Contains(e.logs.String(), tc.reply) {
				t.Error("a log line carries the reply's text (m5-plan §10)")
			}
			if ok, why := e.l.gate.Admit(); !ok {
				t.Errorf("the gate is closed: %s", why)
			}
			e.l.gate.Release()
			e.groupLogClean(t)
		})
	}
}

// D50 counts only the room's callers: the bot's stale membership and carol in the room's
// call refuse nothing, and carol's membership does not answer the ring; the owner's does.
// A call already in the room refuses before any read.
func TestGroupCallCommandOthersInCall(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	stale := member(roomG, bot, BotDevice, true, time.Minute)
	e.hs.mu.Lock()
	e.hs.setState(roomG, rtc.CallMemberType, *stale.StateKey, bot, stale.Content.Raw)
	e.hs.mu.Unlock()
	e.joins(roomG, carol, "CDEV")
	if reply := e.call(roomG, owner); reply != replyGroupRing {
		t.Fatalf("reply %q", reply)
	}
	rung(t, e.ghostJoined(t))
	if reply := e.call(roomG, owner); reply != replyInCall.text {
		t.Errorf("second command: %q", reply)
	}
	time.Sleep(100 * time.Millisecond)
	if n, reads := e.sess.dials.Load(), e.sess.rosterReads.Load(); n != 0 || reads != 1 {
		t.Fatalf("dialled %d times, read the roster %d times", n, reads)
	}
	e.ownerJoins(roomG)
	e.dialled(t).end("hung up by the peer")
	e.waitCallOver(roomG)
}

// D50 holds at the admission too: your membership that arrives while the command reads
// the room's state (after the read saw none) refuses the command, which would otherwise
// take it for the answer. It is a renewed one here, as a new one calls by itself (D83).
func TestGroupCallCommandJoinDuringRead(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	var once sync.Once
	e.hs.setHold(func(r hsReq) {
		if r.Method == http.MethodGet && r.User == bot && r.Path == "v3/rooms/"+string(roomG)+"/state" {
			// The event, not the state: the read does not see it.
			once.Do(func() {
				evt := member(roomG, owner, "DEV", true, 0)
				evt.Content.Raw["created_ts"] = time.Now().Add(-time.Hour).UnixMilli()
				e.h.OnEvent(t.Context(), evt)
			})
		}
	})
	want := replyInElementCall("!wa").text
	if reply := e.call(roomG, owner); reply != want {
		t.Fatalf("reply %q", reply)
	}
	e.noDial(t)
	if !e.idle(roomG) {
		t.Error("roomG has a call")
	}
	if n := e.sess.rosterReads.Load(); n != 1 {
		t.Errorf("read the roster %d times", n)
	}
	if ok, why := e.l.gate.Admit(); !ok {
		t.Errorf("the gate is closed: %s", why)
	}
	e.l.gate.Release()
	// carol's membership in that window refuses nothing.
	e.hs.setHold(nil)
	e.ownerLeaves(roomG)
	e.hs.setHold(func(r hsReq) {
		if r.Method == http.MethodGet && r.User == bot && r.Path == "v3/rooms/"+string(roomG)+"/state" {
			e.h.OnEvent(t.Context(), member(roomG, carol, "CDEV", true, 0))
		}
	})
	if reply := e.call(roomG, owner); reply != replyGroupRing {
		t.Fatalf("with carol joining: reply %q", reply)
	}
	e.hs.setHold(nil)
	rung(t, e.ghostJoined(t))
	e.ownerJoins(roomG)
	e.dialled(t).end("hung up by the peer")
	e.waitCallOver(roomG)
}

// Element's call button in a group portal calls the group at once (D83): nobody rings here,
// no workaround pulse, and the dial is a video call with group video on, whichever button it
// was, unless your setting is voice. The bot's notice at the end says to leave.
func TestGroupButton(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		video         bool
		intent        rtc.Intent
		members       int
		mode, people  bridge.VideoMode
	}{
		{"video", "", true, rtc.IntentVideo, len(membersG), bridge.VideoCall, bridge.VideoCall},
		{"the voice button", "video", true, rtc.IntentAudio, len(membersG), bridge.VideoCall, bridge.VideoCall},
		{"one member", "video", true, "", 1, bridge.VideoCall, bridge.VideoCall},
		{"the voice setting", "voice", true, rtc.IntentVideo, len(membersG), bridge.VideoNone, bridge.VideoNone},
		{"group video off", "video", false, rtc.IntentVideo, len(membersG), bridge.VideoNone, bridge.VideoNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := groupCalls(true)
			cfg.RingRecipientWorkaround, cfg.GroupCalls.Video = true, tc.video
			e := newGroupEnv(t, cfg, true)
			e.sess.targets = membersG[:tc.members]
			if tc.setting != "" {
				e.kv.set(waNet.settingKey(owner), tc.setting)
			}
			e.ownerPresses(roomG, tc.intent)
			c := e.ghostJoined(t)
			if c.cli.UserID != bot || c.mode != tc.mode || c.peopleVideo != tc.people || !c.For(owner) || c.For(carol) {
				t.Errorf("joined as %s with %v, the tiles with %v", c.cli.UserID, c.mode, c.peopleVideo)
			}
			leg := e.dialled(t)
			if leg.group != groupG || !slices.Equal(leg.targets, membersG[:tc.members]) || leg.video != (tc.mode == bridge.VideoCall) {
				t.Errorf("dialled %v %v video %v", leg.group, leg.targets, leg.video)
			}
			if reply := e.call(roomG, owner); reply != replyInCall.text {
				t.Errorf("a command meanwhile: %q", reply)
			}
			e.h.OnEvent(t.Context(), member(roomG, owner, "DEV", true, 0)) // a refresh
			e.joins(roomG, owner, "DEV2")                                  // a second device
			leg.accept()
			time.Sleep(100 * time.Millisecond)
			leg.end("hung up by the peer")
			e.waitCallOver(roomG)
			if n, reads := e.sess.dials.Load(), e.sess.rosterReads.Load(); n != 1 || reads != 1 || e.rings() != 0 || len(e.calls) != 0 {
				t.Errorf("%d dials, %d roster reads, %d rings, %d more joins; want 1, 1, 0, 0", n, reads, e.rings(), len(e.calls))
			}
			if got := e.hs.notices(roomG, bot); len(got) != 1 || !strings.HasSuffix(got[0], ". "+groupLeaveHint) {
				t.Errorf("bot notices %q", got)
			}
			line := e.logs.line("outbound trigger: calling the group on WhatsApp")
			if line["video_mode"] != tc.mode.String() || line["people_video_mode"] != tc.people.String() {
				t.Errorf("line %v", line)
			}
			e.groupLogClean(t)
		})
	}
}

// What the button does not call for: nobody is dialled, nothing joins, the room and the
// gate are free after it, and what you did on purpose gets the bot's notice.
func TestGroupButtonRefused(t *testing.T) {
	joinsWith := func(change func(evt *event.Event)) func(e *env) {
		return func(e *env) {
			evt := member(roomG, owner, "DEV", true, 0)
			change(evt)
			e.h.OnEvent(t.Context(), evt)
		}
	}
	for _, tc := range []struct {
		name  string
		cfg   *Config // nil: groupCalls(true)
		setup func(e *env)
		joins func(e *env) // nil: ownerPresses
		want  string       // the bot's notice, "" for none
	}{
		{name: "not listed", cfg: &Config{}},
		{name: "shared, not listed", cfg: &Config{}, setup: func(e *env) { e.res.groupErr = ErrSharedPortal }},
		{name: "shared", setup: func(e *env) { e.res.groupErr = ErrSharedPortal }, want: replyShared.text},
		{name: "no login", setup: func(e *env) { e.res.groupErr = ErrNoLogin }},
		{name: "carol", joins: func(e *env) { e.joins(roomG, carol, "CDEV") }},
		{name: "the bot", joins: func(e *env) { e.joins(roomG, bot, BotDevice) }},
		{name: "a ghost", joins: func(e *env) { e.joins(roomG, ghostA, GhostDevice) }},
		{name: "a replay", joins: joinsWith(func(evt *event.Event) { evt.Timestamp -= time.Minute.Milliseconds() })},
		{name: "renewed after a restart", joins: joinsWith(func(evt *event.Event) {
			evt.Content.Raw["created_ts"] = time.Now().Add(-time.Hour).UnixMilli()
		})},
		{name: "calls off", setup: func(e *env) { e.kv.set(waNet.settingKey(owner), "off") }, want: noticeCallsOff("!wa").text},
		{name: "setting unreadable", setup: func(e *env) { e.kv.set(waNet.settingKey(owner), "loud") }, want: noticeSettingUnreadable.text},
		{name: "not connected", setup: func(e *env) { e.sess.disconnected.Store(true) }, want: noticeNotConnected.text},
		{name: "busy", setup: func(e *env) {
			e.ownerJoins(roomA)
			e.dialled(e.t)
			<-e.calls
		}, want: noticeBusy.text},
		{name: "late answer", setup: lateGroup(false), want: noticeGroupCallEnded("!wa", false).text},
		{name: "rejoin after a lost connection", setup: lateGroup(true), joins: func(e *env) { e.ownerJoins(roomG) },
			want: noticeRejoined("!wa").text},
		{name: "calls off after a lost connection", setup: func(e *env) {
			lateGroup(true)(e)
			e.kv.set(waNet.settingKey(owner), "off")
		}, want: noticeCallsOff("!wa").text},
		{name: "your client's own rejoin", joins: func(e *env) { e.ownerJoins(roomG) }, want: noticeRejoined("!wa").text},
		{name: "a rejoin beside another one's notification", joins: func(e *env) {
			e.ownerJoins(roomG)
			e.h.OnEvent(t.Context(), notification(roomG, owner, "$another"))
		}, want: noticeRejoined("!wa").text},
		{name: "a rejoin with calls off", setup: func(e *env) { e.kv.set(waNet.settingKey(owner), "off") },
			joins: func(e *env) { e.ownerJoins(roomG) }, want: noticeCallsOff("!wa").text},
		{name: "another device is there", setup: func(e *env) {
			evt := member(roomG, owner, "DEV2", true, 0)
			e.hs.mu.Lock()
			e.hs.setState(roomG, rtc.CallMemberType, *evt.StateKey, owner, evt.Content.Raw)
			e.hs.mu.Unlock()
		}, want: replyInElementCall("!wa").text},
		{name: "somebody else is there", setup: func(e *env) { e.joins(roomG, carol, "CDEV") },
			want: waNet.noticeJoinedOthers("!wa").text},
		{name: "somebody else is there, as Element does it", setup: func(e *env) { e.joins(roomG, carol, "CDEV") },
			joins: func(e *env) { e.ownerJoins(roomG) }, want: waNet.noticeJoinedOthers("!wa").text},
		{name: "roster unreadable", setup: func(e *env) { e.sess.targetsErr = errors.New("iq timed out") }, want: replyRoster.text},
		{name: "no members", setup: func(e *env) { e.sess.targets = nil }, want: replyNoMembers.text},
		{name: "multi off", cfg: new(groupCalls(false)), want: replyMultiOff.text},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := groupCalls(true)
			if tc.cfg != nil {
				cfg = *tc.cfg
			}
			e := newGroupEnv(t, cfg, false)
			e.h.t.pendingWait = 50 * time.Millisecond
			if tc.setup != nil {
				tc.setup(e)
			}
			dials := e.sess.dials.Load()
			if tc.joins != nil {
				tc.joins(e)
			} else {
				e.ownerPresses(roomG, rtc.IntentVideo)
			}
			if tc.want != "" {
				waitFor(t, "the bot's notice", func() bool { return len(e.hs.notices(roomG, bot)) == 1 })
			}
			time.Sleep(100 * time.Millisecond)
			e.waitCallOver(roomG)
			if got := e.hs.notices(roomG, bot); tc.want == "" && len(got) != 0 || tc.want != "" && !slices.Equal(got, []string{tc.want}) {
				t.Errorf("bot notices %q, want %q", got, tc.want)
			}
			if n := e.sess.dials.Load() - dials; n != 0 || len(e.calls) != 0 {
				t.Errorf("%d dials, %d joins", n, len(e.calls))
			}
			if tc.name != "busy" {
				if ok, why := e.l.gate.Admit(); !ok {
					t.Errorf("the gate is closed: %s", why)
				}
				e.l.gate.Release()
			}
			if e.logs.String() != "" {
				e.groupLogClean(t)
			}
		})
	}
}

// The events go on while the button's roster is read: your leave meanwhile calls nobody, though
// the ring notification was there.
func TestGroupButtonLeftDuringRead(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	reading, goOn := make(chan struct{}), make(chan struct{})
	var once sync.Once
	e.hs.setHold(func(r hsReq) {
		if r.Method == http.MethodGet && r.User == bot && r.Path == "v3/rooms/"+string(roomG)+"/state" {
			once.Do(func() { close(reading); <-goOn })
		}
	})
	e.ownerPresses(roomG, rtc.IntentVideo) // returns while the read is held
	<-reading
	e.ownerLeaves(roomG)
	close(goOn)
	time.Sleep(100 * time.Millisecond)
	if n := e.sess.dials.Load(); n != 0 || !e.idle(roomG) || len(e.hs.notices(roomG, bot)) != 0 {
		t.Errorf("dialled %d times, idle %v, bot notices %q", n, e.idle(roomG), e.hs.notices(roomG, bot))
	}
}

// Your leave ends the wait for the ring notification: the next press calls at once, with no
// notice of the first membership, whose notification calls nobody any more.
func TestGroupButtonWhileWaiting(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.t.pendingWait = 200 * time.Millisecond
	first := e.ownerJoins(roomG)
	e.ownerLeaves(roomG)
	if !e.idle(roomG) {
		t.Error("still waiting after your leave")
	}
	e.h.OnEvent(t.Context(), notification(roomG, owner, first.ID))
	e.ownerPresses(roomG, rtc.IntentVideo)
	e.ghostJoined(t)
	e.dialled(t)
	time.Sleep(300 * time.Millisecond)
	if n, got := e.sess.dials.Load(), e.hs.notices(roomG, bot); n != 1 || len(got) != 0 {
		t.Errorf("dialled %d times, bot notices %q", n, got)
	}
	e.ownerLeaves(roomG)
	e.waitCallOver(roomG)
}

// A second device that joins while the first one's notification is awaited is no press of its
// own: the first one's still calls, once.
func TestGroupButtonSecondDeviceWhileWaiting(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	evt := e.ownerJoins(roomG)
	e.h.OnEvent(t.Context(), member(roomG, owner, "DEV2", true, 0))
	e.h.OnEvent(t.Context(), notification(roomG, owner, evt.ID))
	e.ghostJoined(t)
	e.dialled(t).end("hung up by the peer")
	e.waitCallOver(roomG)
	if n := e.sess.dials.Load(); n != 1 {
		t.Errorf("dialled %d times", n)
	}
}

// Waiting for the notification takes no slot: a contact's call is bridged meanwhile, and a
// press whose notification comes then is refused as busy.
func TestGroupButtonWaitTakesNoSlot(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	evt := e.ownerJoins(roomG)
	leg := e.incoming(e.l, "CALL1", peerA, false)
	if !e.h.Bridged(loginA, "CALL1") {
		t.Fatal("the contact's call is not bridged")
	}
	e.ghostJoined(t)
	e.h.OnEvent(t.Context(), notification(roomG, owner, evt.ID))
	if got := e.botNotices(t, 1)[0]; got != noticeBusy.text {
		t.Errorf("notice %q", got)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	e.noDial(t)
}

// After an ordinary end the button works at once, whether you hung up or WhatsApp ended the
// call and you left Element's afterwards (D83). As seen live, the latter had every press
// refused: the leave after it was taken for a lost connection, and so was the one after each
// refused press.
func TestGroupButtonAgain(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	for _, youHangUp := range []bool{true, false, false, true} {
		e.ownerPresses(roomG, rtc.IntentVideo)
		e.ghostJoined(t)
		leg := e.dialled(t)
		leg.accept()
		if !youHangUp {
			time.Sleep(20 * time.Millisecond)
			leg.end("group_call_ended")
			e.waitCallOver(roomG)
		}
		e.ownerLeaves(roomG)
		e.waitCallOver(roomG)
	}
	if e.logs.line("outbound trigger refused: declining for the bot and the ghost") != nil {
		t.Error("a press was refused")
	}
}

// Your client's own rejoin calls nobody, however long the connection was gone, and the button
// works right after it: the call waits for the ring notification, which comes after the
// membership.
func TestGroupButtonAfterRejoin(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.t.pendingWait, e.h.t.lateRejoin = 100*time.Millisecond, time.Millisecond
	for n := 1; n <= 2; n++ {
		e.ownerJoins(roomG)
		if got := e.botNotices(t, n)[n-1]; got != noticeRejoined("!wa").text {
			t.Errorf("notice %q", got)
		}
		e.waitCallOver(roomG)
		e.ownerLeaves(roomG)
		time.Sleep(5 * time.Millisecond)
	}
	evt := e.ownerJoins(roomG)
	time.Sleep(20 * time.Millisecond)
	if n := e.sess.dials.Load(); n != 0 || len(e.calls) != 0 {
		t.Fatalf("%d dials, %d joins without a ring notification", n, len(e.calls))
	}
	for range 2 { // a repeated notification changes nothing
		e.h.OnEvent(t.Context(), notification(roomG, owner, evt.ID))
	}
	e.ghostJoined(t)
	e.dialled(t)
	e.ownerLeaves(roomG)
	e.waitCallOver(roomG)
}

// After a call that ended with your connection lost your client's rejoin calls nobody, the
// command waits for the minute, and a press calls at once (D83): also while the lost
// client's membership is still there, which a renewal of it does not.
func TestGroupButtonAfterLoss(t *testing.T) {
	for _, left := range []bool{true, false} {
		t.Run(fmt.Sprintf("left=%t", left), func(t *testing.T) {
			e := newGroupEnv(t, groupCalls(true), false)
			e.h.t.hold, e.h.t.pendingWait = 20*time.Millisecond, 100*time.Millisecond
			e.ownerPresses(roomG, rtc.IntentVideo)
			e.ghostJoined(t)
			e.dialled(t).accept()
			waitFor(t, "the answer", func() bool { return e.logs.line("the callee accepted the WhatsApp call") != nil })
			e.lost.Store(true)
			e.ownerLeaves(roomG)
			e.waitCallOver(roomG)
			e.lost.Store(false)
			if !left { // the call ended first (bridge.MatrixCall.Lost)
				e.h.mu.Lock()
				for key, m := range e.h.members[roomG] {
					m.active = m.sender == owner
					e.h.members[roomG][key] = m
				}
				e.h.mu.Unlock()
			}
			if reply := e.call(roomG, owner); reply != noticeGroupCallEnded("!wa", true).text {
				t.Errorf("the command's reply %q", reply)
			}
			if !left {
				evt := member(roomG, owner, "DEV", true, 0)
				evt.Content.Raw["created_ts"] = time.Now().UnixMilli()
				e.h.OnEvent(t.Context(), evt)
				time.Sleep(150 * time.Millisecond)
				if got := e.hs.notices(roomG, bot); len(got) != 1 {
					t.Errorf("notices after a renewal: %q", got)
				}
			}
			e.ownerJoins(roomG)
			if got := e.botNotices(t, 2)[1]; got != noticeRejoined("!wa").text {
				t.Errorf("notice %q", got)
			}
			e.waitCallOver(roomG)
			if left {
				e.ownerLeaves(roomG)
			}
			if n := e.sess.dials.Load(); n != 1 {
				t.Errorf("dialled %d times before the press, want 1", n)
			}
			e.ownerPresses(roomG, rtc.IntentVideo)
			e.ghostJoined(t)
			e.dialled(t)
			e.ownerLeaves(roomG)
			e.waitCallOver(roomG)
		})
	}
}

// A late answer to our ring calls nobody (D83).
func TestGroupLateAnswer(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.t.ring = 200 * time.Millisecond
	e.call(roomG, owner)
	e.ghostJoined(t)
	e.waitCallOver(roomG)
	e.ownerJoins(roomG)
	waitFor(t, "the bot's notice", func() bool { return len(e.hs.notices(roomG, bot)) == 2 })
	got := e.hs.notices(roomG, bot)
	if !strings.HasPrefix(got[0], "Call to "+groupName+" cancelled") || got[1] != noticeGroupCallEnded("!wa", false).text {
		t.Errorf("bot notices %q", got)
	}
	e.noDial(t)
}

// Hub.join, New's own, hands a group portal's callers to the call (m8-plan D46): the bot's
// real JoinCall rings the owner alone, and its For takes neither carol nor a ghost. The
// env's join fake takes every other group join.
func TestGroupJoinCallers(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.realGroup = make(chan bridge.MatrixCall, 1)
	if reply := e.call(roomG, owner); reply != replyGroupRing {
		t.Fatalf("reply %q", reply)
	}
	var c bridge.MatrixCall
	select {
	case c = <-e.realGroup:
	case <-time.After(5 * time.Second):
		t.Fatal("the bot never joined")
	}
	if !c.For(owner) || c.For(carol) || c.For(ghostA) || c.For(bot) {
		t.Error("the call is not for the owner alone")
	}
	isRing := func(r hsReq) bool {
		return r.Method == http.MethodPut && strings.HasPrefix(r.Path, "v3/rooms/"+string(roomG)+"/send/"+rtc.NotificationType+"/")
	}
	waitFor(t, "the ring", func() bool { return len(e.hs.requests(isRing)) == 1 })
	mentions, _ := e.hs.requests(isRing)[0].Body["m.mentions"].(map[string]any)
	if got := fmt.Sprint(mentions["user_ids"]); got != "["+string(owner)+"]" {
		t.Errorf("the ring mentions %s", got)
	}
	e.waitCallOver(roomG) // at ConnectMedia: the fake homeserver has no lk-jwt
	e.noDial(t)
	e.groupLogClean(t)
}

// A legacy m.call.invite in a group portal is left alone: there is no ghost to reject as
// (m8-plan D45).
func TestGroupLegacyInvite(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.h.OnEvent(t.Context(), &event.Event{Type: event.CallInvite, Sender: owner, RoomID: roomG, ID: "$inv",
		Content: event.Content{Raw: map[string]any{"call_id": "legacy1", "version": "1"}}})
	time.Sleep(100 * time.Millisecond)
	if n := len(e.hs.sent(roomG, event.CallReject.Type)); n != 0 {
		t.Errorf("%d rejects", n)
	}
	if e.logs.line("rejecting a legacy call invite failed") != nil {
		t.Error("an error for the invite")
	}
}
