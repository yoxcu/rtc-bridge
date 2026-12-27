package portal

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"
)

const (
	ghostC = id.UserID("@whatsapp_4917300000003:hs")
	ghostD = id.UserID("@whatsapp_4917300000004:hs")
)

func (e *env) ring(room id.RoomID, sender id.UserID, args ...string) string {
	return e.h.RingCommand(e.t.Context(), room, sender, args)
}

// names gives roomG's ghosts their names there and the roster's people their ghosts; 777@lid
// has none, so the network's label names them.
func (e *env) names() {
	e.res.mu.Lock()
	e.res.members = map[string]id.UserID{"333@lid": ghostA, "444@lid": ghostB, "555@lid": ghostC, "666@lid": ghostD}
	e.res.mu.Unlock()
	e.hs.mu.Lock()
	defer e.hs.mu.Unlock()
	for ghost, name := range map[id.UserID]string{ghostA: "Anna Berg (WA)", ghostB: "Ann (WA)", ghostC: "*Zoë*  Berg (WA)",
		ghostD: "Ann (WA)"} {
		e.hs.setState(roomG, "m.room.member", string(ghost), ghost, map[string]any{"membership": "join", "displayname": name})
	}
}

func (l *fakeLeg) roster(in, away []string, ringErr error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.in, l.away, l.ringErr = in, away, ringErr
}

// `!wa ring` in a running group call, one you started and one of others: who is rung, once,
// or what the reply says instead.
func TestRingCommand(t *testing.T) {
	const how = "Send `!wa ring` and a name: "
	for _, tc := range []struct {
		name, args, why, reply string
		in, away               []string
		err                    error
		rung                   string
	}{
		{name: "the only one", in: []string{"333@lid"}, away: []string{"444@lid"}, rung: "444@lid",
			reply: `Ringing Ann \(WA\) on WhatsApp again.`},
		{name: "several, no name", in: []string{"333@lid"}, away: []string{"555@lid", "444@lid"}, why: "whom",
			reply: "Ring whom? " + how + `\*Zoë\*  Berg \(WA\), Ann \(WA\).`},
		{name: "part of a name, any case", args: "zoë* berg", in: []string{"333@lid"}, away: []string{"555@lid", "444@lid"},
			rung: "555@lid", reply: `Ringing \*Zoë\*  Berg \(WA\) on WhatsApp again.`},
		{name: "a whole name before a part", args: "ann (wa)", in: []string{"333@lid"}, away: []string{"444@lid"}, rung: "444@lid",
			reply: `Ringing Ann \(WA\) on WhatsApp again.`},
		{name: "ambiguous", args: "ann", in: []string{"333@lid"}, away: []string{"444@lid"}, why: "ambiguous_name",
			reply: `That name fits more than one person in this call: Ann \(WA\), Anna Berg \(WA\).`},
		{name: "the same name twice", args: "Ann (WA)", in: []string{"333@lid"}, away: []string{"444@lid", "666@lid"},
			why: "ambiguous_name", reply: `That name fits more than one person in this call: Ann \(WA\), Ann \(WA\).`},
		{name: "unknown", args: "Bob", in: []string{"333@lid"}, away: []string{"444@lid"}, why: "unknown_name",
			reply: "Nobody in this call has that name. " + how + `Ann \(WA\).`},
		{name: "connected", args: "anna", in: []string{"333@lid"}, away: []string{"444@lid"}, why: "connected",
			reply: `Anna Berg \(WA\) is in the call already.`},
		{name: "all connected", in: []string{"333@lid", "444@lid"}, why: "all_in", reply: waNet.replyAllIn().text},
		{name: "no ghost in the room", in: []string{"333@lid"}, away: []string{"777@lid"}, rung: "777@lid",
			reply: `Ringing Alice \(\+491\) on WhatsApp again.`},
		{name: "not running yet", away: []string{"333@lid"}, why: "no_group_call", reply: waNet.replyNoGroupCall().text},
		{name: "WhatsApp fails", in: []string{"333@lid"}, away: []string{"444@lid"}, err: errors.New("iq timed out"),
			rung: "444@lid", why: "ring_failed", reply: `Ringing Ann \(WA\) on WhatsApp failed.`},
	} {
		for _, inbound := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{true: ", others' call", false: ", your call"}[inbound], func(t *testing.T) {
				e := newGroupEnv(t, groupCalls(true), false)
				e.names()
				var leg *fakeLeg
				if inbound {
					leg = e.incoming(e.l, "CALL1", groupG, false)
					e.waitRings(t, 1)
				} else {
					e.call(roomG, owner)
					rung(t, e.ghostJoined(t))
					e.ownerJoins(roomG)
					leg = e.dialled(t)
					waitFor(t, "the leg", func() bool {
						e.h.mu.Lock()
						defer e.h.mu.Unlock()
						return e.h.rooms[roomG].call.ringer != nil
					})
				}
				leg.roster(tc.in, tc.away, tc.err)
				if got := e.ring(roomG, owner, strings.Fields(tc.args)...); got != tc.reply {
					t.Errorf("reply %q, want %q", got, tc.reply)
				}
				rings := slices.DeleteFunc(leg.calls(), func(s string) bool { return !strings.HasPrefix(s, "ring ") })
				if want := "ring " + tc.rung; tc.rung == "" && len(rings) != 0 || tc.rung != "" && !slices.Equal(rings, []string{want}) {
					t.Errorf("the leg got %q, want %q", rings, tc.rung)
				}
				if line := e.logs.line("ring command refused"); tc.why != "" && line["why"] != tc.why || tc.why == "" && line != nil {
					t.Errorf("refusal line %v, want why=%q", line, tc.why)
				}
				for _, s := range []string{"Ann", "Berg", "Bob"} {
					if strings.Contains(e.logs.String(), s) {
						t.Errorf("the log names %q", s)
					}
				}
				e.groupLogClean(t)
			})
		}
	}
}

// Who may not, and where: `call`'s rules, and only while a group call runs.
func TestRingCommandRefused(t *testing.T) {
	for _, tc := range []struct {
		name, why string
		cfg       Config
		room      id.RoomID
		sender    id.UserID
		setup     func(e *env)
	}{
		{"no call", "no_group_call", groupCalls(true), roomG, owner, nil},
		{"before the answer", "no_group_call", groupCalls(true), roomG, owner, func(e *env) {
			e.call(roomG, owner)
			rung(e.t, e.ghostJoined(e.t))
		}},
		{"a contact's chat", "not_portal", groupCalls(true), roomA, owner, nil},
		{"no portal", "not_portal", groupCalls(true), roomX, owner, nil},
		{"not the owner", "not_owner", groupCalls(true), roomA, carol, nil},
		{"not listed", "group_calls_off", Config{}, roomG, owner, nil},
		{"someone else in the group", "group_calls_off", groupCalls(true), roomG, carol, nil},
		{"shared", "shared", groupCalls(true), roomG, owner, func(e *env) { e.res.groupErr = ErrSharedPortal }},
		{"no login", "no_login", groupCalls(true), roomG, owner, func(e *env) { e.res.groupErr = ErrNoLogin }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newGroupEnv(t, tc.cfg, false)
			if tc.setup != nil {
				tc.setup(e)
			}
			if got := e.ring(tc.room, tc.sender, "Ann"); got == "" || strings.Contains(got, "`!wa call`") {
				t.Errorf("reply %q", got)
			}
			if line := e.logs.line("ring command refused"); line["why"] != tc.why {
				t.Errorf("refusal line %v, want why=%s", line, tc.why)
			}
		})
	}
	var off *Hub
	if got := off.RingCommand(t.Context(), roomG, owner, nil); got != "" {
		t.Errorf("a nil hub replies %q", got)
	}
}

// A reminder of a running call gets one notice per call and minute in the group's room and
// rings nobody; none where a group call would not ring, and none while a call is here.
func TestReminded(t *testing.T) {
	const said = "group call reminder: posting a notice"
	e := newGroupEnv(t, groupCalls(true), false)
	remind := func(callID string, posted int, why string) {
		t.Helper()
		refused := len(e.logs.lines("group call reminder: no notice"))
		e.h.Reminded(e.l, callID, groupG)
		if why == "" {
			waitFor(t, "the notice", func() bool { return len(e.hs.notices(roomG, bot)) == posted })
			return
		}
		waitFor(t, "the refusal", func() bool { return len(e.logs.lines("group call reminder: no notice")) == refused+1 })
		if line := e.logs.line("group call reminder: no notice"); line["why"] != why || len(e.logs.lines(said)) != posted {
			t.Errorf("%s: line %v, want why=%q", callID, line, why)
		}
	}
	remind("CALL1", 1, "")
	remind("CALL1", 1, "this call had a notice less than a minute ago")
	remind("CALL2", 2, "")
	e.h.mu.Lock()
	for k, at := range e.h.reminds {
		e.h.reminds[k] = at.Add(-remindGap)
	}
	e.h.mu.Unlock()
	remind("CALL1", 3, "")
	if got := e.hs.notices(roomG, bot); got[0] != waNet.noticeReminder().text {
		t.Errorf("notice %q", got[0])
	}
	if e.rings() != 0 || len(e.calls) != 0 || e.h.Bridged(loginA, "CALL1") {
		t.Error("a reminder rang, or counts as a bridged call")
	}

	leg := e.incoming(e.l, "CALL3", groupG, false)
	e.waitRings(t, 1)
	remind("CALL3", 3, "the portal has a call")
	leg.end("hung up by the peer")
	e.waitCallOver(roomG)

	e.kv.set(waNet.settingKey(owner), "off")
	remind("CALL4", 3, "calls are off for this account")
	e.res.mu.Lock()
	e.res.inboundErr = ErrSharedPortal
	e.res.mu.Unlock()
	remind("CALL4", 3, ErrSharedPortal.Error())
	e.groupLogClean(t)

	for _, cfg := range []Config{{}, groupCalls(false)} {
		e := newGroupEnv(t, cfg, false)
		e.h.Reminded(e.l, "CALL1", groupG)
		waitFor(t, "the refusal", func() bool { return e.logs.line("group call reminder: no notice") != nil })
		time.Sleep(20 * time.Millisecond)
		if len(e.hs.notices(roomG, bot)) != 0 {
			t.Error("a notice where group calls are off")
		}
	}
}
