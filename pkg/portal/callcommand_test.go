package portal

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// call sends `!wa call` as sender in room, as the glue does.
func (e *env) call(room id.RoomID, sender id.UserID, args ...string) string {
	return e.h.CallCommand(e.t.Context(), room, sender, args)
}

// rung waits for the ghost's ring in c and returns its event ID.
func rung(t *testing.T, c *fakeCall) id.EventID {
	t.Helper()
	var ring id.EventID
	waitFor(t, "the ring", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		ring = c.ring
		return ring != ""
	})
	return ring
}

// decline is the owner's decline of the ring notification ring.
func decline(room id.RoomID, ring id.EventID) *event.Event {
	return &event.Event{Type: rtc.DeclineEventType, Sender: owner, RoomID: room, ID: "$decline",
		Content: event.Content{Raw: map[string]any{"m.relates_to": map[string]any{"rel_type": "m.reference",
			"event_id": string(ring)}}}}
}

// `!wa call` (m7-plan D42): the ghost joins with a voice ring and no pending decline or
// pulse; nothing is dialled before your join, which dials a WhatsApp voice call once;
// the reply is empty and the log says start=command.
func TestCallCommand(t *testing.T) {
	for _, tc := range []struct {
		setting string
		mode    bridge.VideoMode
	}{{"", bridge.VideoBridged}, {"voice", bridge.VideoNone}} {
		e := newEnv(t, Config{RingRecipientWorkaround: true})
		if tc.setting != "" {
			e.kv.set(waNet.settingKey(owner), tc.setting)
		}
		e.attach()
		if reply := e.call(roomA, owner); reply != "" {
			t.Fatalf("reply %q, want none", reply)
		}
		c := e.ghostJoined(t)
		if c.mode != tc.mode { // both have the "audio" intent (bridge.VideoMode.intent)
			t.Errorf("setting %q: the ghost joined with %v, want %v", tc.setting, c.mode, tc.mode)
		}
		rung(t, c)
		e.h.mu.Lock()
		pending := e.h.rooms[roomA].pending
		e.h.mu.Unlock()
		if pending != nil {
			t.Error("a pending decline for a call nobody else rang")
		}
		time.Sleep(100 * time.Millisecond)
		if n := e.sess.dials.Load(); n != 0 {
			t.Fatalf("dialled %d times before the answer", n)
		}
		e.ownerJoins(roomA) // the answer
		leg := e.dialled(t)
		if leg.video {
			t.Error("dialled a WhatsApp video call")
		}
		leg.accept()
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA)
		if n := e.sess.dials.Load(); n != 1 {
			t.Errorf("dialled %d times, want 1", n)
		}
		if len(e.botModes) != 0 {
			t.Error("the bot pulsed")
		}
		if got := e.hs.notices(roomA, ghostA); len(got) != 1 || !strings.HasPrefix(got[0], "WhatsApp call to "+label+" ended") {
			t.Errorf("ghost notices %q", got)
		}
		if ok, why := e.l.gate.Admit(); !ok {
			t.Errorf("the gate is closed after the call: %s", why)
		}
		e.l.gate.Release()
		line := e.logs.line("call command: ringing you, then calling the contact on WhatsApp")
		over := e.logs.line("call over")
		if line["start"] != "command" || line["direction"] != "outbound" || line["peer_jid"] != peerA ||
			over["start"] != "command" {
			t.Errorf("command line %v, call over %v", line, over)
		}
		if tc.setting == "" && line["setting"] != "video" {
			t.Errorf("command line %v", line)
		}
		e.noNumbers(t)
	}
}

// A network without group calls has no `call video`: its help names no argument.
func TestCallCommandVideoWithoutGroups(t *testing.T) {
	e := newEnvOn(t, sigNet, Config{GroupCalls: GroupCalls{Video: true}})
	e.attach()
	if got := e.call(roomA, owner, "video"); got != sigNet.replyUsage(e.h.d.CommandPrefix).text {
		t.Errorf("reply %q", got)
	}
	e.noDial(t)
}

// An owner's membership already in the portal's call is the answer: no ring, the dial
// at once (M4's first-joiner rule, D42 "What dials").
func TestCallCommandSomeoneInCall(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	evt := member(roomA, owner, "DEV", true, 0)
	e.hs.mu.Lock()
	e.hs.setState(roomA, rtc.CallMemberType, *evt.StateKey, owner, evt.Content.Raw) // left from an earlier call
	e.hs.mu.Unlock()
	if reply := e.call(roomA, owner); reply != "" {
		t.Fatalf("reply %q", reply)
	}
	e.ghostJoined(t)
	e.dialled(t)
	if n := len(e.hs.sent(roomA, rtc.NotificationType)); n != 0 {
		t.Errorf("%d rings", n)
	}
	e.ownerLeaves(roomA)
	e.waitCallOver(roomA)
}

// Declined, or rung out: nothing dialled, caller gone with the ghost's "cancelled"
// notice; your membership inside the late window is no call, nor is the command.
func TestCallCommandUnanswered(t *testing.T) {
	t.Run("declined", func(t *testing.T) {
		e := newEnv(t, Config{})
		e.attach()
		e.call(roomA, owner)
		c := e.ghostJoined(t)
		e.h.OnEvent(t.Context(), decline(roomA, rung(t, c)))
		e.waitCallOver(roomA)
		if got := e.hs.notices(roomA, ghostA); !slices.Equal(got, []string{"Call to " + label + " cancelled"}) {
			t.Errorf("ghost notices %q", got)
		}
		if line := e.logs.line("call over"); line["result"] != string(bridge.CallerGone) {
			t.Errorf("call over %v", line)
		}
		if reply := e.call(roomA, owner); reply != noticeCallEnded.text {
			t.Errorf("a command inside the late window: %q", reply)
		}
		e.noDial(t)
	})
	t.Run("rung out", func(t *testing.T) {
		e := newEnv(t, Config{})
		e.h.t.ring = 200 * time.Millisecond
		e.attach()
		e.call(roomA, owner)
		e.ghostJoined(t)
		e.waitCallOver(roomA)
		e.ownerJoins(roomA) // a late answer to our ring
		waitFor(t, "the bot's notice", func() bool { return len(e.hs.notices(roomA, bot)) == 1 })
		if got := e.hs.notices(roomA, bot); got[0] != noticeCallEnded.text {
			t.Errorf("bot notice %q", got[0])
		}
		if line := e.logs.line("outbound trigger refused: declining for the bot and the ghost"); line["why"] != "call_ended" {
			t.Errorf("trigger refusal %v", line)
		}
		e.noDial(t)
	})
}

// Every refusal is the command's reply, with no join and the gate as it was: the
// command's own texts, then outboundRefusal's in turn, shared with the trigger.
func TestCallCommandRefused(t *testing.T) {
	for _, tc := range []struct {
		name, kind, reply string
		room              id.RoomID
		sender            id.UserID
		args              []string
		setup             func(e *env)
	}{
		{name: "an argument", kind: "usage", reply: "Usage: `!wa call [video]`", args: []string{"voice"}},
		{name: "two arguments", kind: "usage", reply: "Usage: `!wa call [video]`", args: []string{"video", "now"}},
		{name: "a video call to a contact", kind: "video_no_group", reply: "`!wa call video` works only in a WhatsApp " +
			"group's room. For a video call to this contact, use the video call button.", args: []string{"video"}},
		{name: "not a portal", kind: "not_portal", reply: "`!wa call` works only in a WhatsApp chat's room (a contact's or a group's)",
			room: roomX},
		{name: "lookup failed", kind: "not_portal", reply: "`!wa call` works only in a WhatsApp chat's room (a contact's or a group's)",
			setup: func(e *env) { e.res.err = errors.New("db down") }},
		{name: "not the owner", kind: "not_owner", reply: replyNotOwner.text, sender: carol},
		{name: "late answer", kind: "call_ended", reply: noticeCallEnded.text, setup: func(e *env) {
			e.h.mu.Lock()
			e.h.late[roomA] = lateJoin{until: time.Now().Add(time.Minute)}
			e.h.mu.Unlock()
		}},
		{name: "setting unreadable", kind: "setting_unreadable", reply: noticeSettingUnreadable.text,
			setup: func(e *env) { e.kv.err = errors.New("db down") }},
		{name: "calls off", kind: "calls_off", reply: noticeCallsOff("!wa").text,
			setup: func(e *env) { e.kv.set(waNet.settingKey(owner), "off") }},
		{name: "not connected", kind: "not_connected", reply: noticeNotConnected.text,
			setup: func(e *env) { e.sess.disconnected.Store(true) }},
		{name: "sweeping", kind: "sweeping", reply: noticeSweeping.text, setup: func(e *env) {
			e.h.mu.Lock()
			e.l.sweeping = true
			e.h.mu.Unlock()
		}},
		{name: "a call in another portal", kind: "busy", reply: noticeBusy.text, setup: func(e *env) {
			e.incoming(e.l, "CALL1", peerB, false)
			<-e.calls // roomB's ghost
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{})
			e.attach()
			if tc.setup != nil {
				tc.setup(e)
			}
			room, sender := cmp(tc.room, roomA), cmp(tc.sender, owner)
			if reply := e.call(room, sender, tc.args...); reply != tc.reply {
				t.Errorf("reply %q, want %q", reply, tc.reply)
			}
			e.noDial(t)
			if !e.idle(roomA) {
				t.Error("roomA has a call or a pending decline")
			}
			if line := e.logs.line("call command refused"); line["why"] != tc.kind || line["start"] != "command" {
				t.Errorf("refusal line %v, want why=%s", line, tc.kind)
			}
			if tc.name == "lookup failed" && e.logs.line("looking up the portal failed") == nil {
				t.Error("no Warn for the failed lookup")
			}
			if strings.Contains(e.logs.String(), tc.reply) {
				t.Error("a log line carries the reply's text (m5-plan §10)")
			}
		})
	}
}

// cmp is v, or def if v is its zero value.
func cmp[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}

// A call ringing or running in the portal stays as it is: a second command, or one
// during an incoming call, gets the "already" reply; the gate is untouched.
func TestCallCommandInCall(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	e.call(roomA, owner)
	c := e.ghostJoined(t)
	rung(t, c)
	if reply := e.call(roomA, owner); reply != replyInCall.text {
		t.Errorf("second command: %q", reply)
	}
	e.ownerJoins(roomA)
	e.dialled(t).accept()
	if reply := e.call(roomA, owner); reply != replyInCall.text {
		t.Errorf("command during the call: %q", reply)
	}
	time.Sleep(50 * time.Millisecond)
	if len(e.calls) != 0 || len(e.hs.sent(roomA, rtc.NotificationType)) != 1 || !e.inCall(roomA) {
		t.Error("the running call changed")
	}
	e.ownerLeaves(roomA)
	e.waitCallOver(roomA)

	leg := e.incoming(e.l, "CALL2", peerA, false)
	e.ghostJoined(t)
	if reply := e.call(roomA, owner); reply != replyInCall.text {
		t.Errorf("command during an incoming call: %q", reply)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
}

// The nil Hub (calls disabled) never gets the command; it answers nothing.
func TestCallCommandNilHub(t *testing.T) {
	var h *Hub
	if reply := h.CallCommand(t.Context(), roomA, owner, nil); reply != "" {
		t.Errorf("reply %q", reply)
	}
}
