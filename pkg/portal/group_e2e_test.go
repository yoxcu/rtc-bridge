//go:build e2e

package portal

// m8-plan §5.2's local e2e, E1-E11 (tests/m8/e2e.sh): the Hub as the harness Synapse's
// appservice, as TestE2E, in a group portal G next to one DM portal A. G is created by
// the bot as mautrix-whatsapp creates a group portal (v10, not direct, the bot at 9001 and
// the only service member, state_default 99 and no call entries), with three ghosts, bob
// (you, the owner, listed in group_calls with multi on) and alice (the second Matrix
// user). Its group is an old-style JID with a fake creator's number, its members two LIDs
// and one phone-number JID (§5.1's fixtures), its name one that must never be logged.
// The fake group leg has these three as its people (440, 550, 770 Hz; m8b-plan), the last
// two with a ghost in G, and records what it is sent; bob is lk-test (660 Hz) or raw client-API requests, alice too
// (1000 Hz).

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	// e2eGroupName is G's name (bridgev2's Portal.Name): its calls' label in the notices,
	// never in a log line (m8-plan D55, D56).
	e2eGroupName = "wrb e2e group Gamma"
	e2eSecondHz  = 1000 // what alice's lk-test publishes
	// e2eGroupCreator is the fake phone number in G's old-style group ID.
	e2eGroupCreator = "4917300000009"
	// e2ePNMember is the member without a known LID, a phone-number JID's number.
	e2ePNMember = "4917300000013"
)

var (
	e2eGroupHz = []int{e2eWAHz, 550, 770} // what the fake group leg's three members say
	// e2eGroupJID is G's group, old-style: its ID carries the creator's number.
	e2eGroupID  = e2eGroupCreator + "-1600000000"
	e2eGroupJID = e2eGroupID + "@g.us"
	// e2eGroupTargets are its members as GroupCallTargets reads them, LID first.
	e2eGroupTargets = []string{"100000000000011@lid", "100000000000012@lid",
		e2ePNMember + "@s.whatsapp.net"}
)

func TestE2EGroup(t *testing.T) {
	get := e2eGetenv(t, "tests/m8/e2e.sh")
	secondToken, secondPassword := get("WA_RTC_E2E_SECOND_TOKEN"), get("WA_RTC_E2E_SECOND_PASSWORD") // first: tests/m5 skips here
	e := newE2EEnv(t, get)
	e.second = e2eClient(t, e.hs, secondToken)
	e.secondPassword = secondPassword
	e.groupCalls = GroupCalls{Users: []id.UserID{e.human.UserID}, Multi: true}
	e.setupRooms(t, "A")
	e.setupGroup(t, id.NewUserID("whatsapp_e2eg1", e.botID.Homeserver()), id.NewUserID("whatsapp_e2eg2", e.botID.Homeserver()),
		id.NewUserID("whatsapp_"+e2ePNMember, e.botID.Homeserver()))
	start := time.Now()

	x := e.newHub(t, e.as.NewMautrixClient, nil, nil)
	e.res.members = map[string]id.UserID{e2eGroupTargets[1]: e.groupGhosts[1], e2eGroupTargets[2]: e.groupGhosts[2]}
	x.sess.groups = map[string][]string{e2eGroupJID: e2eGroupTargets}
	// E1 first: until its groupLevels are written, Synapse refuses bob's call.member in G.
	t.Run("E1-E3, E11: !wa call, alice's join dials nothing, bob's answer dials the group, audio, ending",
		func(t *testing.T) { e.testGroupCall(t, x) })
	t.Run("E5: bob's call.member in G calls the group, a refresh does not", func(t *testing.T) { e.testGroupButton(t, x) })
	t.Run("E4: !wa call refused while bob is in G's call, not for alice's", func(t *testing.T) { e.testGroupInCall(t, x) })
	t.Run("E5: a late answer gets no longer rings here", func(t *testing.T) { e.testGroupLateAnswer(t, x) })
	t.Run("E10: the far side ends; the next !wa call is refused", func(t *testing.T) { e.testGroupFarEnd(t, x) })
	t.Run("E6: a refused offer (server:427)", func(t *testing.T) { e.testGroupRefused(t, x) })
	t.Run("E6: a dial error naming a number and the group", func(t *testing.T) { e.testGroupDialError(t, x) })
	t.Run("E6: calls off", func(t *testing.T) { e.testGroupCallsOff(t, x) })
	t.Run("E6: a legacy m.call.invite in G", func(t *testing.T) { e.testGroupLegacyInvite(t, x) })
	t.Run("E5, E7: in DM portal A a call.member still dials; its power levels unchanged", func(t *testing.T) {
		e.testGroupDMUnchanged(t, x)
	})
	t.Run("E8: no group ID, number or group name in the log or a notice", func(t *testing.T) { e.testGroupLogRule(t, x, start) })
	x.h.Detach(x.l.key)
}

// setupGroup creates G as mautrix-whatsapp's wrapGroupInfo has it (a normal group: send
// level 0, state_default and ban 99, the metadata events at 0, one ghost a super admin),
// with ghosts, bob and alice joined.
func (e *e2eEnv) setupGroup(t *testing.T, ghosts ...id.UserID) {
	ctx := t.Context()
	for _, ghost := range ghosts {
		if err := e.as.Intent(ghost).EnsureRegistered(ctx); err != nil {
			t.Fatalf("register %s: %v", ghost, err)
		}
	}
	e.groupGhosts = ghosts
	nobody := 99
	resp, err := e.as.NewMautrixClient(e.botID).CreateRoom(ctx, &mautrix.ReqCreateRoom{
		Preset: "private_chat", RoomVersion: "10", Name: e2eGroupName,
		Topic:  fmt.Sprintf("rtc-bridge M8 e2e G %d", time.Now().Unix()),
		Invite: append([]id.UserID{e.human.UserID, e.second.UserID}, ghosts...),
		PowerLevelOverride: &event.PowerLevelsEventContent{Users: map[id.UserID]int{e.botID: 9001, ghosts[0]: 95},
			Events: maps.Clone(e2eGroupEvents), StateDefaultPtr: &nobody, BanPtr: &nobody},
		InitialState: []*event.Event{{Type: event.StateElementFunctionalMembers, StateKey: ptrTo(""),
			Content: event.Content{Raw: map[string]any{"service_members": []id.UserID{e.botID}}}}},
	})
	if err != nil {
		t.Fatalf("create room G: %v", err)
	}
	// Synapse limits the joins per room (rc_joins_per_room): the ghosts, who are exempt but
	// counted, come last.
	for _, cli := range []*mautrix.Client{e.human, e.second} {
		if _, err := cli.JoinRoomByID(ctx, resp.RoomID); err != nil {
			t.Fatalf("%s join: %v", cli.UserID, err)
		}
	}
	for _, g := range ghosts {
		if _, err := e.as.NewMautrixClient(g).JoinRoomByID(ctx, resp.RoomID); err != nil {
			t.Fatalf("ghost join: %v", err)
		}
	}
	room := Room{ID: resp.RoomID, Owner: e.human.UserID, Peer: e2eGroupJID, Group: true, Name: e2eGroupName}
	e.rooms["G"] = room
	e.res.mu.Lock()
	e.res.rooms[room.ID] = room
	e.res.mu.Unlock()
	e.log.Info().Str("portal", "G").Stringer("room_id", room.ID).Msg("group portal ready")
}

// e2eGroupEvents are wrapGroupInfo's event levels of a normal group (all at defaultPL).
var e2eGroupEvents = func() map[string]int {
	m := map[string]int{}
	for _, typ := range []event.Type{event.StateRoomName, event.StateRoomAvatar, event.StateTopic, event.EventEncrypted,
		event.EventReaction, event.EventRedaction, event.EventUnstablePollResponse, event.StateBeeperDisappearingTimer} {
		m[typ.Type] = 0
	}
	return m
}()

// testGroupCall (E1, E2, E3, E11): `!wa call` in G gets the group reply; the bot writes
// groupLevels before it joins as WABOT (voice) and rings bob alone.
// alice's join (lk-test) dials nothing; bob's (lk-test) dials G's members as one voice
// call. After the accept two members have their ghost's tile and bob hears each from it and
// the third from the bot; the leg gets bob's tone alone, never alice's (m8b-plan D68); a 1:1 offer
// on the same login meanwhile is not bridged (the gate); alice leaving first ends nothing;
// bob's leave hangs the leg up, the bot and the ghosts leave, and the bot posts the end
// notice with the group's name and the leave sentence.
func (e *e2eEnv) testGroupCall(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	ctx := t.Context()
	svc, err := rtc.ServiceURL(ctx, e.human)
	if err != nil {
		t.Fatal(err)
	}
	key := rtc.StateKey(e.human.UserID, "E2ERAW", "10")
	_, err = e.human.SendStateEvent(ctx, g.ID, rtc.CallMemberEventType, key,
		rtc.MemberContent(e.human.UserID, "E2ERAW", svc, g.ID, rtc.IntentAudio))
	if !errors.Is(err, mautrix.MForbidden) {
		t.Fatalf("bob's call.member in G before its first call: %v, want M_FORBIDDEN (state_default 99)", err)
	}
	time.Sleep(time.Second)

	start := time.Now()
	n := x.sess.dials.Load()
	if got := x.h.CallCommand(ctx, g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q, want %q", got, replyGroupRing)
	}
	ring := e.waitRing(t, start)
	e.checkGroupRing(t, ring, rtc.IntentAudio)
	tl := e.timeline(t, g.ID, start)
	botKey := rtc.StateKey(e.botID, BotDevice, "10")
	pl := slices.IndexFunc(tl, func(evt *event.Event) bool {
		return evt.Type == event.StatePowerLevels && evt.Sender == e.botID
	})
	join := slices.IndexFunc(tl, func(evt *event.Event) bool {
		return evt.Type.Type == rtc.CallMemberType && evt.StateKey != nil && *evt.StateKey == botKey &&
			len(evt.Content.Raw) > 0
	})
	rang := slices.IndexFunc(tl, func(evt *event.Event) bool { return evt.ID == ring.ID })
	t.Logf("G's timeline: the bot's power levels at %d, its WABOT join at %d, the ring at %d", pl, join, rang)
	if pl < 0 || join < 0 || rang < 0 || pl > join || join > rang {
		t.Errorf("power levels at %d, the bot's join at %d, the ring at %d: want that order", pl, join, rang)
	}
	e.checkGroupLevels(t, g.ID)
	if c := e.stateContent(t, g.ID, rtc.CallMemberType, botKey); c["m.call.intent"] != "audio" {
		t.Errorf("the bot's WABOT call.member has m.call.intent %v, want audio", c["m.call.intent"])
	}
	if e.notified(t, e.second, ring.ID) {
		t.Error("alice's /notifications list the ring")
	}

	dirA := e.dir(t, "group-alice")
	alice := e.lkTestIn(t, g.ID, e.secondPassword, e2eSecondHz, dirA, 32*time.Second, "-session",
		filepath.Join(e.workdir, "second-session.json"), "-hs", e.hs, "-user", string(e.second.UserID), "-device", "LKSECOND")
	e2eWaitFor(t, "alice's call.member", 20*time.Second, func() bool { return len(e.memberJoins(t, g.ID, e.second.UserID, start)) > 0 })
	time.Sleep(4 * time.Second)
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Fatalf("alice's join dialled %d times", d)
	}
	answered := time.Now()
	dirB := e.dir(t, "group-bob")
	bob := e.lkTestIn(t, g.ID, e.password, e2eHumanHz, dirB, 35*time.Second, "-session",
		filepath.Join(e.workdir, "human-session.json"), "-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	leg := x.sess.dialled(t, 20*time.Second)
	t.Logf("dialled %v after bob's lk-test started", time.Since(answered).Round(time.Millisecond))
	if d := x.sess.lastDial(); d.peer != e2eGroupJID || !slices.Equal(d.targets, e2eGroupTargets) || d.video {
		t.Errorf("dialled %v with %v, video %v; want G's group and its three members, voice", d.peer, d.targets, d.video)
	}
	time.Sleep(5 * time.Second) // the members' phones ring; bob hears the ringback
	accepted := time.Now()
	leg.accept()

	// E11: a 1:1 offer on the same login during the group call.
	time.Sleep(3 * time.Second)
	offered := time.Now()
	in := x.offer(t, "E2E-G-1TO1", e.rooms["A"].Peer, false)
	if x.h.Bridged(loginA, "E2E-G-1TO1") {
		t.Error("the 1:1 offer during the group call was bridged")
	}
	if line := e.lastLine(t, "not bridged; it keeps ringing on the phones"); line["call_id"] != "E2E-G-1TO1" ||
		line["why"] != "another call is active" {
		t.Errorf("the 1:1 offer's line %v, want why = the gate's", line)
	}

	alice.wait(t)
	aliceLeft := time.Now()
	time.Sleep(3 * time.Second)
	if got := leg.calls(); len(got) != 0 {
		t.Errorf("after alice left, the WhatsApp leg calls %q, want none", got)
	}
	x.h.mu.Lock()
	running := x.h.rooms[g.ID] != nil && x.h.rooms[g.ID].call != nil
	x.h.mu.Unlock()
	if !running {
		t.Error("alice's leave ended the call")
	}
	bob.wait(t)
	x.idle(t, g.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"hangup everyone left the Matrix call"}) {
		t.Errorf("WhatsApp leg calls %q, want bob's leave", got)
	}
	if d := x.sess.dials.Load() - n; d != 1 {
		t.Errorf("dialled %d times, want once", d)
	}
	e.checkLeft(t, g.ID, e.botID, BotDevice)
	e.checkGroupEnd(t, g.ID, start, "WhatsApp call to "+e2eGroupName+" ended after ")
	if l := e.callOverLine(t, start); l == nil || l["result"] != "answered" || l["start"] != "command" {
		t.Errorf("call over %v, want answered, start=command", l)
	}
	if line := e.lastLine(t, "call command: ringing you, then calling the group on WhatsApp"); line["members"] != float64(3) {
		t.Errorf("the command line %v, want members=3", line)
	}
	e.checkTiles(t, start, 2, 1)
	if !x.gateFree() {
		t.Error("the gate is still closed after the call")
	}
	if got := in.calls(); len(got) != 0 {
		t.Errorf("the 1:1 offer's leg calls %q, want none", got)
	}
	if rs := e.ringsIn(t, e.rooms["A"].ID, offered); len(rs) != 0 {
		t.Errorf("%d rings in DM portal A for the 1:1 offer", len(rs))
	}

	// E2: what the members hear: bob, with and without alice in the call.
	rec := leg.recorded()
	t.Logf("the leg recorded %.1f s from the accept; alice left %.1f s into it", float64(len(rec))/media.SampleRate,
		aliceLeft.Sub(accepted).Seconds())
	e2eTone(t, "fake group leg", e2eTrim(rec, 2*time.Second, time.Second), e2eHumanHz, append([]int{e2eSecondHz}, e2eGroupHz...)...)
	// What bob and alice hear: from the bot the ringback, then the member without a ghost;
	// from each ghost its member. The tiles are up well within the 3 s skipped.
	for _, r := range []struct{ who, dir string }{{"bob", dirB}, {"alice", dirA}} {
		rec := e.recordingOf(t, r.dir, "whatsappbot")
		if at := e2eRingbackThenAccept(t, rec); at > 0 {
			e2eTone(t, r.who+"'s recording of the bot after the accept", e2eTrim(rec[media.Samples(at):], 3*time.Second,
				time.Second), e2eGroupHz[0], e2eGroupHz[1], e2eGroupHz[2], e2eHumanHz, e2eSecondHz, e2eRingbackHz)
		}
		for i := 1; i < 3; i++ {
			e2eTone(t, fmt.Sprintf("%s's recording of member %d's ghost", r.who, i+1),
				e2eTrim(e.recordingOf(t, r.dir, e.groupGhosts[i].Localpart()), time.Second, time.Second),
				e2eGroupHz[i], e2eGroupHz[0], e2eGroupHz[3-i], e2eHumanHz, e2eSecondHz, e2eRingbackHz)
		}
	}
	time.Sleep(e2ePause)
}

// checkGroupRing: the bot rings bob alone (m8-plan D46) with a ring of intent and
// Synapse's msc4075 push actions.
func (e *e2eEnv) checkGroupRing(t *testing.T, r e2eRing, intent rtc.Intent) {
	t.Helper()
	mentions, _ := r.Content["m.mentions"].(map[string]any)
	if r.Sender != e.botID || !reflect.DeepEqual(mentions["user_ids"], []any{string(e.human.UserID)}) ||
		r.Content["notification_type"] != "ring" || r.Content["m.call.intent"] != string(intent) {
		t.Errorf("ring from %s: %v; want the bot ringing bob only, %s", r.Sender, r.Content, intent)
	}
	wantActions := []any{"notify", map[string]any{"set_tweak": "sound", "value": "ring"}}
	if !reflect.DeepEqual(r.Actions, wantActions) {
		t.Errorf("push actions = %v, want notify + sound ring", r.Actions)
	}
}

// checkGroupLevels: every groupLevels entry is in effect in G (m8-plan D57), the bot wrote
// only those stricter before (in this normal group call.member and m.call.member, which
// state_default 99 refused; rtc.decline was at events_default 0 already: an entry for it
// is written only in an announcement group, pkg/portal's TestGroupCallCommand), and G kept
// its own levels.
func (e *e2eEnv) checkGroupLevels(t *testing.T, room id.RoomID) {
	t.Helper()
	var raw map[string]any
	if err := e.human.StateEvent(t.Context(), room, event.StatePowerLevels, "", &raw); err != nil {
		t.Fatal(err)
	}
	pl := &event.PowerLevelsEventContent{}
	if err := e.human.StateEvent(t.Context(), room, event.StatePowerLevels, "", pl); err != nil {
		t.Fatal(err)
	}
	for typ, level := range groupLevels {
		if l := pl.GetEventLevel(typ); l != level {
			t.Errorf("G's power level of %s: %d, want %d", typ.Type, l, level)
		}
	}
	want := maps.Clone(e2eGroupEvents)
	want[rtc.CallMemberType], want["m.call.member"] = 0, 0
	if !maps.Equal(pl.Events, want) || raw["state_default"] != float64(99) || raw["ban"] != float64(99) ||
		pl.EventsDefault != 0 {
		t.Errorf("G's levels after the bot's write: %v, want events %v and the group's own", raw, want)
	}
}

// checkGroupEnd: the bot posted exactly one notice in room since start, starting with
// want and ending with the leave sentence (m8-plan D55).
func (e *e2eEnv) checkGroupEnd(t *testing.T, room id.RoomID, start time.Time, want string) {
	t.Helper()
	var got []string
	e2eWaitFor(t, "the end notice", 10*time.Second, func() bool {
		got = e.notices(t, room, e.botID, start)
		return len(got) > 0
	})
	if len(got) != 1 || !strings.HasPrefix(got[0], want) || !strings.HasSuffix(got[0], ". "+groupLeaveHint) {
		t.Errorf("bot notices %q, want one starting %q and ending with the leave sentence", got, want)
	}
}

// checkTiles: the call that began at start opened tiles for opened people and found noGhost
// without a ghost, every one of G's ghosts has left, none posted anything, and nothing is
// left for a sweep.
func (e *e2eEnv) checkTiles(t *testing.T, start time.Time, opened, noGhost int) {
	t.Helper()
	g := e.rooms["G"]
	if l := e.callOverLine(t, start); l == nil || e2eCount(l["tiles_opened"]) != opened || e2eCount(l["tiles_no_ghost"]) != noGhost {
		t.Errorf("call over %v, want tiles_opened %d, tiles_no_ghost %d", l, opened, noGhost)
	}
	for user, m := range e.present(t, g.ID) {
		if m.Active {
			t.Errorf("%s is still in the call: %+v", user, m)
		}
	}
	for _, evt := range e.timeline(t, g.ID, start) {
		if strings.HasPrefix(evt.Sender.Localpart(), "whatsapp_") && evt.Type == event.EventMessage {
			t.Errorf("ghost %s posted in G", evt.Sender)
		}
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers left: %+v", ms)
	}
}

// e2eCount is a count in a log line, 0 if absent.
func e2eCount(v any) int { n, _ := v.(float64); return int(n) }

// present is who is or was in room's call, by user (one device each).
func (e *e2eEnv) present(t *testing.T, room id.RoomID) map[id.UserID]rtc.CallMember {
	t.Helper()
	members, err := rtc.CallMembers(t.Context(), e.human, room, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	out := map[id.UserID]rtc.CallMember{}
	for _, m := range members {
		if m.Active || !out[m.Sender].Active {
			out[m.Sender] = m
		}
	}
	return out
}

// memberJoins are user's non-empty call.member events in room since since.
func (e *e2eEnv) memberJoins(t *testing.T, room id.RoomID, user id.UserID, since time.Time) []*event.Event {
	t.Helper()
	return slices.DeleteFunc(e.timeline(t, room, since), func(evt *event.Event) bool {
		return evt.Type.Type != rtc.CallMemberType || evt.Sender != user || len(evt.Content.Raw) == 0
	})
}

// notified reports whether cli's /notifications list evt.
func (e *e2eEnv) notified(t *testing.T, cli *mautrix.Client, evt id.EventID) bool {
	t.Helper()
	var resp struct {
		Notifications []struct {
			Event struct {
				ID id.EventID `json:"event_id"`
			} `json:"event"`
		} `json:"notifications"`
	}
	u := cli.BuildURLWithQuery(mautrix.ClientURLPath{"v3", "notifications"}, map[string]string{"limit": "20"})
	if _, err := cli.MakeRequest(t.Context(), http.MethodGet, u, nil, &resp); err != nil {
		t.Fatalf("GET /notifications as %s: %v", cli.UserID, err)
	}
	return slices.ContainsFunc(resp.Notifications, func(n struct {
		Event struct {
			ID id.EventID `json:"event_id"`
		} `json:"event"`
	}) bool {
		return n.Event.ID == evt
	})
}

// recordingOf is lk-test's one recording in dir of the identity containing who.
func (e *e2eEnv) recordingOf(t *testing.T, dir, who string) []float32 {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*"+who+"*.wav"))
	if len(files) != 1 {
		all, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
		t.Fatalf("lk-test recordings of %s %q (all: %q), want one", who, files, all)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// testGroupButton (E5, D83): bob's call.member in G with no call dials the group once its
// ring notification is there, without a ring of ours; a refresh (the same key, a later expiry) changes nothing.
func (e *e2eEnv) testGroupButton(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	start := time.Now()
	n := x.sess.dials.Load()
	key := e.rawPress(t, g.ID)
	leg := x.sess.dialled(t, 15*time.Second)
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	refresh := rtc.MemberContent(e.human.UserID, "E2ERAW", svc, g.ID, rtc.IntentAudio)
	refresh["expires"], refresh["created_ts"] = refresh["expires"].(int64)+60_000, start.UnixMilli()
	if _, err := e.human.SendStateEvent(t.Context(), g.ID, rtc.CallMemberEventType, key, refresh); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if d := x.sess.dials.Load() - n; d != 1 {
		t.Errorf("dialled %d times", d)
	}
	if r := e.ringsIn(t, g.ID, start); len(r) != 1 {
		t.Errorf("%d rings, want bob's alone", len(r))
	}
	leg.end("rejected")
	x.idle(t, g.ID, 15*time.Second)
	e.checkGroupEnd(t, g.ID, start, e2eGroupName+" declined the WhatsApp call")
	e.rawLeave(t, g.ID, key)
	x.noneIn(t, e, g.ID)
	time.Sleep(e2ePause)
}

// testGroupInCall (E4): with bob in G's Element call after a call that ended, `!wa call` is
// refused with D50's text and
// nothing rings; with only alice in it, it is not refused, the ring is bob's alone,
// her membership does not answer, and bob's decline ends the call as cancelled.
func (e *e2eEnv) testGroupInCall(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	key := e.rawPress(t, g.ID)
	x.sess.dialled(t, 15*time.Second).end("rejected")
	x.idle(t, g.ID, 15*time.Second)
	time.Sleep(e2ePause)
	start := time.Now()
	n := x.sess.dials.Load()
	if got, want := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil), replyInElementCall("!wa").text; got != want {
		t.Errorf("CallCommand with bob in the call = %q, want %q", got, want)
	}
	time.Sleep(2 * time.Second)
	if r, j := e.ringsIn(t, g.ID, start), e.memberJoins(t, g.ID, e.botID, start); len(r) != 0 || len(j) != 0 {
		t.Errorf("bob in the call: %d rings, %d joins of the bot's; want none", len(r), len(j))
	}
	e.rawLeave(t, g.ID, key)
	time.Sleep(e2ePause)

	akey, _ := e.rawJoinAs(t, e.second, g.ID, "E2ESECOND")
	time.Sleep(2 * time.Second)
	second := time.Now()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand with alice in the call = %q, want %q", got, replyGroupRing)
	}
	ring := e.waitRing(t, second)
	e.checkGroupRing(t, ring, rtc.IntentAudio)
	time.Sleep(4 * time.Second)
	if e.notified(t, e.second, ring.ID) {
		t.Error("alice's /notifications list the ring")
	}
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Fatalf("alice's membership answered: dialled %d times", d)
	}
	e.decline(t, g.ID, ring.ID)
	x.idle(t, g.ID, 15*time.Second)
	e.checkLeft(t, g.ID, e.botID, BotDevice)
	e.checkGroupEnd(t, g.ID, second, "Call to "+e2eGroupName+" cancelled")
	if l := e.callOverLine(t, second); l == nil || l["result"] != "caller gone" {
		t.Errorf("call over %v, want caller gone", l)
	}
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Errorf("dialled %d times", d)
	}
	e.rawLeaveAs(t, e.second, g.ID, akey)
	time.Sleep(e2ePause)
}

// testGroupLateAnswer (E5): `!wa call`'s ring runs out; bob's call.member inside the
// late-answer window gets the group's "no longer rings here"; nothing dials.
func (e *e2eEnv) testGroupLateAnswer(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	x.h.t.ring, x.h.t.lateAnswer = 5*time.Second, LateAnswerWindow // read by the call's goroutine, started after this
	defer func() {
		x.h.t.ring, x.h.t.lateAnswer = bridge.MaxRingTimeout, e2eLateAnswer
		x.h.mu.Lock()
		delete(x.h.late, g.ID)
		x.h.mu.Unlock()
	}()
	start := time.Now()
	n := x.sess.dials.Load()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	ring := e.waitRing(t, start)
	if lt, _ := ring.Content["lifetime"].(float64); lt != 5000 {
		t.Errorf("ring lifetime %v ms, want the 5 s ring timeout", ring.Content["lifetime"])
	}
	x.idle(t, g.ID, 15*time.Second)
	if l := e.callOverLine(t, start); l == nil || l["result"] != "caller gone" {
		t.Errorf("call over %v, want caller gone", l)
	}
	time.Sleep(2 * time.Second)
	late := time.Now()
	key, _ := e.rawJoin(t, g.ID)
	e2eWaitFor(t, "the late notice", 10*time.Second, func() bool { return len(e.notices(t, g.ID, e.botID, late)) > 0 })
	time.Sleep(time.Second)
	if got, want := e.notices(t, g.ID, e.botID, late), noticeGroupCallEnded("!wa", false).text; !slices.Equal(got, []string{want}) {
		t.Errorf("bot notices %q, want %q", got, want)
	}
	if j := e.memberJoins(t, g.ID, e.botID, late); len(j) > 0 {
		t.Error("the bot joined for the late answer")
	}
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Errorf("dialled %d times", d)
	}
	e.rawLeave(t, g.ID, key)
	time.Sleep(e2ePause)
}

// testGroupFarEnd (E10): the WhatsApp group call ends from its side after bob answered:
// the bot leaves, bob stays in G's call, the end notice says to leave it, and the next
// `!wa call` is refused with D50's text until he does.
func (e *e2eEnv) testGroupFarEnd(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	start := time.Now()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	e.waitRing(t, start)
	key, _ := e.rawJoin(t, g.ID) // the answer
	leg := x.sess.dialled(t, 15*time.Second)
	leg.accept()
	time.Sleep(3 * time.Second)
	leg.end("terminated by the peer")
	x.idle(t, g.ID, 15*time.Second)
	if got := leg.calls(); len(got) != 0 {
		t.Errorf("WhatsApp leg calls %q, want none (it ended itself)", got)
	}
	e.checkLeft(t, g.ID, e.botID, BotDevice)
	if c := e.stateContent(t, g.ID, rtc.CallMemberType, key); len(c) == 0 {
		t.Error("bob's membership is gone")
	}
	e.checkGroupEnd(t, g.ID, start, "WhatsApp call to "+e2eGroupName+" ended after ")
	if got, want := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil), replyInElementCall("!wa").text; got != want {
		t.Errorf("the next CallCommand = %q, want %q", got, want)
	}
	e.rawLeave(t, g.ID, key)
	time.Sleep(e2ePause)
}

// testGroupRefused (E6): WhatsApp's server refuses the group offer (a call already runs
// there): the call fails with the bot's notice, the leave sentence too.
func (e *e2eEnv) testGroupRefused(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	start := time.Now()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	e.waitRing(t, start)
	key, _ := e.rawJoin(t, g.ID)
	leg := x.sess.dialled(t, 15*time.Second)
	time.Sleep(time.Second)
	leg.end("server:427")
	x.idle(t, g.ID, 15*time.Second)
	e.checkLeft(t, g.ID, e.botID, BotDevice)
	e.checkGroupEnd(t, g.ID, start, "Call to "+e2eGroupName+" failed: whatsapp: server:427")
	if l := e.callOverLine(t, start); l == nil || l["result"] != "failed" {
		t.Errorf("call over %v, want failed", l)
	}
	e.rawLeave(t, g.ID, key)
	time.Sleep(e2ePause)
}

// testGroupDialError (E6, for E8): DialGroup fails with an error whose text names a
// member's number and G's raw group ID, as whatsmeow's and meowcaller's can, wrapped by
// logid.MaskError, as pkg/wa's are by its own rule (wa.MaskError): the call fails with the bot's notice, and
// E8 then finds neither in the log nor in the notice.
func (e *e2eEnv) testGroupDialError(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	raw := fmt.Errorf("place group call: usync %s@s.whatsapp.net in %s: %w", e2ePNMember, e2eGroupJID,
		errors.New("no devices"))
	x.sess.mu.Lock()
	x.sess.dialErr = logid.MaskError(raw)
	x.sess.mu.Unlock()
	start := time.Now()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	e.waitRing(t, start)
	key, _ := e.rawJoin(t, g.ID)
	x.idle(t, g.ID, 15*time.Second)
	e.checkLeft(t, g.ID, e.botID, BotDevice)
	masked := "Call to " + e2eGroupName + " failed: dialling WhatsApp: " + logid.Mask(raw.Error())
	e.checkGroupEnd(t, g.ID, start, masked)
	if l := e.callOverLine(t, start); l == nil || l["result"] != "failed" {
		t.Errorf("call over %v, want failed", l)
	}
	for _, s := range []string{e2ePNMember, e2eGroupID} {
		if !strings.Contains(raw.Error(), s) || strings.Contains(masked, s) {
			t.Errorf("the fixture: %q in the raw error %v, in the masked notice %v", s,
				strings.Contains(raw.Error(), s), strings.Contains(masked, s))
		}
	}
	e.rawLeave(t, g.ID, key)
	time.Sleep(e2ePause)
}

// testGroupCallsOff (E6): with bob's setting off, `!wa call` in G answers today's calls-off
// text and bob's call.member gets the same notice; nothing rings or dials.
func (e *e2eEnv) testGroupCallsOff(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	e.setting(t, x, "off")
	start := time.Now()
	n := x.sess.dials.Load()
	want := noticeCallsOff("!wa").text
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != want {
		t.Errorf("CallCommand with calls off = %q, want %q", got, want)
	}
	key, _ := e.rawJoin(t, g.ID)
	e2eWaitFor(t, "the notice", 10*time.Second, func() bool { return len(e.notices(t, g.ID, e.botID, start)) > 0 })
	time.Sleep(time.Second)
	if got := e.notices(t, g.ID, e.botID, start); !slices.Equal(got, []string{want}) {
		t.Errorf("bot notices %q, want %q", got, want)
	}
	if r, j := e.ringsIn(t, g.ID, start), e.memberJoins(t, g.ID, e.botID, start); len(r) != 0 || len(j) != 0 {
		t.Errorf("calls off: %d rings, %d joins of the bot's; want none", len(r), len(j))
	}
	if d := x.sess.dials.Load() - n; d != 0 {
		t.Errorf("dialled %d times", d)
	}
	e.rawLeave(t, g.ID, key)
	time.Sleep(e2ePause)
}

// testGroupLegacyInvite (E6): a legacy m.call.invite in G is left alone: no reject from
// anyone, no failure in the log.
func (e *e2eEnv) testGroupLegacyInvite(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	start := time.Now()
	log := func(s string) int { return strings.Count(e.logs.String(), s) }
	failed, rejected := log("rejecting a legacy call invite failed"), log("legacy call invite (m.call.invite) in a portal")
	if _, err := e.human.SendMessageEvent(t.Context(), g.ID, event.CallInvite, map[string]any{
		"call_id": "e2e-legacy-g", "party_id": "E2ERAW", "version": "1", "lifetime": 60000,
		"offer": map[string]any{"type": "offer", "sdp": "v=0\r\n"}}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	for _, evt := range e.timeline(t, g.ID, start) {
		if evt.Type == event.CallReject || evt.Type == event.CallHangup {
			t.Errorf("%s from %s", evt.Type.Type, evt.Sender)
		}
	}
	if log("rejecting a legacy call invite failed") != failed || log("legacy call invite (m.call.invite) in a portal") != rejected {
		t.Error("the hub acted on the legacy invite in G")
	}
	time.Sleep(e2ePause)
}

// testGroupDMUnchanged (E5's DM half, E7): bob's call.member in DM portal A still dials
// (a cancel), and A's power levels are byte for byte the same event before and after.
func (e *e2eEnv) testGroupDMUnchanged(t *testing.T, x *e2eHub) {
	a := e.rooms["A"]
	before, err := e.human.FullStateEvent(t.Context(), a.ID, event.StatePowerLevels, "")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	key, _ := e.rawJoin(t, a.ID)
	x.sess.dialled(t, 15*time.Second)
	if d := x.sess.lastDial(); d.peer != a.Peer || d.targets != nil {
		t.Errorf("dialled %v with targets %v, want A's contact", d.peer, d.targets)
	}
	time.Sleep(time.Second)
	e.rawLeave(t, a.ID, key)
	x.idle(t, a.ID, 15*time.Second)
	e.checkNotices(t, a.ID, a.Ghost, start, "Call to "+e2eContact+" cancelled")
	after, err := e.human.FullStateEvent(t.Context(), a.ID, event.StatePowerLevels, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("A's power levels: %s before, %s after (%d bytes)", before.ID, after.ID, len(after.Content.VeryRaw))
	if after.ID != before.ID || !bytes.Equal(after.Content.VeryRaw, before.Content.VeryRaw) {
		t.Errorf("A's power levels changed: %s %s → %s %s", before.ID, before.Content.VeryRaw, after.ID, after.Content.VeryRaw)
	}
	time.Sleep(e2ePause)
}

// testGroupLogRule (E8): since start, no hub log line holds G's raw group ID, its
// creator's number, the phone-number member's number or G's name (the group reaches the
// log as LogPeer writes it), and no notice
// in G or A holds the IDs or numbers, also E6's dial error that named them.
func (e *e2eEnv) testGroupLogRule(t *testing.T, x *e2eHub, start time.Time) {
	log := e.logs.String()
	for _, s := range []string{e2eGroupID, e2eGroupCreator, e2ePNMember, e2eGroupName} {
		if n := strings.Count(log, s); n > 0 {
			t.Errorf("the log holds %q %d times", s, n)
		}
	}
	masked := x.sess.LogPeer(t.Context(), e2eGroupJID)
	t.Logf("G's group in the log: %s, %d times", masked, strings.Count(log, masked))
	if !strings.Contains(log, `"peer_jid":"`+masked+`"`) {
		t.Errorf("no line names G's group as %s", masked)
	}
	notices := 0
	for _, room := range []Room{e.rooms["G"], e.rooms["A"]} {
		for _, evt := range e.timeline(t, room.ID, start) {
			body, _ := evt.Content.Raw["body"].(string)
			if evt.Type != event.EventMessage || body == "" {
				continue
			}
			notices++
			for _, s := range []string{e2eGroupID, e2eGroupCreator, e2ePNMember} {
				if strings.Contains(body, s) {
					t.Errorf("a notice holds %q: %q", s, body)
				}
			}
		}
	}
	t.Logf("%d notices checked, %d log bytes", notices, len(log))
}
