package portal

import (
	"strings"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
)

// texts are every text the hub shows, by kind; groupTexts are those a network without
// Groups never shows.
func texts(n Network, prefix string) (all, groupTexts map[string]string) {
	return map[string]string{
		"busy":               n.noticeBusy().text,
		"call_ended":         n.noticeCallEnded().text,
		"call_help":          n.CallCommandHelp(),
		"calls_help":         n.CommandHelp(),
		"calls_off":          n.noticeCallsOff(prefix).text,
		"in_call":            n.replyInCall().text,
		"not_connected":      n.noticeNotConnected().text,
		"not_owner":          n.replyNotOwner().text,
		"not_portal":         n.replyNotPortal(prefix, CallCommandName).text,
		"setting_unreadable": n.noticeSettingUnreadable().text,
		"sweep_failed":       n.noticeSweepFailed("why").text,
		"sweeping":           n.noticeSweeping().text,
		"usage":              n.replyUsage(prefix).text,
	}, map[string]string{
		"call_ended_group":      n.noticeGroupCallEnded(prefix, false).text,
		"call_lost_group":       n.noticeGroupCallEnded(prefix, true).text,
		"call_state_unreadable": replyCallState.text,
		"group_calls_off":       replyGroupsOff.text,
		"group_ring":            n.replyGroupRing(),
		"group_video_off":       replyGroupVideoOff(prefix).text,
		"group_video_ring":      n.replyGroupVideoRing(),
		"group_voice_ring":      n.replyGroupVoiceRing(prefix),
		"in_element_call":       n.replyInElementCall(prefix).text,
		"joined_others":         n.noticeJoinedOthers(prefix).text,
		"leave_hint":            n.groupLeaveHint(),
		"multi_off":             replyMultiOff.text,
		"no_login":              n.replyNoLogin(prefix, CallCommandName).text,
		"no_members":            n.replyNoMembers().text,
		"rejoined":              n.noticeRejoined(prefix).text,
		"reminder":              n.noticeReminder(prefix, false).text,
		"reminder_joinable":     n.noticeReminder(prefix, true).text,
		"ring_all_in":           n.replyAllIn().text,
		"ring_ambiguous":        n.replyAmbiguousName([]string{"Ann", "Anna"}).text,
		"ring_connected":        n.replyConnected("Ann").text,
		"ring_all_ringing":      n.replyAllRinging(prefix, []string{"Ann", "Bob"}).text,
		"ring_help":             n.RingCommandHelp(),
		"ring_no_call":          n.replyNoGroupCall().text,
		"ring_not_portal":       n.replyNotPortal(prefix, RingCommandName).text,
		"ring_ringing":          n.replyRung([]string{"Ann", "Bob"}, []string{"Cem"}, []string{"Dan"}),
		"ring_unknown":          n.replyUnknownName(prefix, []string{"Ann", "Bob"}).text,
		"ring_unknown_all_in":   n.replyUnknownName(prefix, nil).text,
		"roster_unreadable":     n.replyRoster().text,
		"shared":                replyShared.text,
		"too_large":             n.replyTooLarge(40, 31).text,
		"video_no_group":        n.replyVideoNoGroup(prefix).text,
	}
}

// waTexts are WhatsApp's texts, word for word (SD77).
var waTexts = map[string]string{
	"busy":                  "Another WhatsApp call is active",
	"call_ended":            "The WhatsApp call has already ended. To call back, start a new call in a minute",
	"call_ended_group":      "This WhatsApp call no longer rings here. Wait a few seconds before you call again. To call this WhatsApp group, leave the Element call, then send `!wa call`. With Element the call button works too.",
	"call_lost_group":       "Your connection was lost in the last WhatsApp call here, and Element may still rejoin by itself. To call this WhatsApp group now, leave the Element call and press Element's call button. `!wa call` works again in a minute.",
	"call_help":             "Call this chat on WhatsApp as a voice call: you get a voice ring here; answer it and WhatsApp rings the contact, or in a group chat its members (where group calls are switched on for you). `video` calls a group with your camera (where group video is switched on). For a video call to a contact, use the video call button.",
	"call_state_unreadable": "Could not read this room's Element call: try again in a few seconds",
	"calls_help":            "Show or change how your WhatsApp calls are bridged: off, voice or video (the default).",
	"calls_off":             `WhatsApp calls are off for you. To turn them on, send "!wa calls video".`,
	"group_calls_off":       "Group calls are not switched on for your account on this bridge.",
	"group_ring":            "Answer the ring here to call this group on WhatsApp. Every member's phone rings, unless a call is already running in the group: then you join it.",
	"group_video_off":       "Group video calls are not switched on yet on this bridge, so nobody was called. For a voice call, send `!wa call`.",
	"group_video_ring":      "Answer the ring here to call this group on WhatsApp as a video call. Every member's phone rings, unless a call is already running in the group: then you join it.",
	"group_voice_ring":      "Answer the ring here to call this group on WhatsApp. Every member's phone rings, unless a call is already running in the group: then you join it. It is a voice call and nobody sees your camera: video is off for you (`!wa calls voice`).",
	"in_call":               "A WhatsApp call is already ringing or running in this chat: answer or join it",
	"joined_others":         "Someone else is in this room's Element call, so you joined that one and nobody was called on WhatsApp. To call this WhatsApp group, leave the Element call, then send `!wa call`.",
	"in_element_call":       "You are in this room's Element call. To call this WhatsApp group, leave the Element call, then send `!wa call`. With Element the call button works too.",
	"leave_hint":            "If you are still in the Element call, leave it: nobody on WhatsApp can join it any more.",
	"multi_off":             "Calls to groups with more than one other member are not switched on yet on this bridge.",
	"no_login":              "`!wa call` works only in a WhatsApp chat your account is in",
	"no_members":            "This WhatsApp group has no other members to call.",
	"not_connected":         "WhatsApp is not connected",
	"not_owner":             "Only the WhatsApp account of this chat can call from it",
	"not_portal":            "`!wa call` works only in a WhatsApp chat's room (a contact's or a group's)",
	"rejoined":              "Nobody was called: your client joined this room's Element call without ringing, as Element does when it rejoins by itself. To call this WhatsApp group, leave the Element call, then send `!wa call`. With Element the call button works too.",
	"reminder":              "WhatsApp reminds you of the call that is running in this group. Use the WhatsApp app to join it.",
	"reminder_joinable":     "WhatsApp reminds you of the call that is running in this group. To join it, use the call button here or send `!wa call`, or use the WhatsApp app.",
	"ring_all_in":           "Everyone in this WhatsApp call is connected: there is nobody to ring.",
	"ring_ambiguous":        "That name fits more than one person in this call, so nobody was rung: Ann, Anna.",
	"ring_connected":        "Ann is in the call already.",
	"ring_all_ringing":      "Everyone who is not in this WhatsApp call is being rung right now. To ring one person, send `!wa ring` and a name: Ann, Bob.",
	"ring_help":             "During a WhatsApp group call: ring again who is not in it. Without a name: everyone. With one: that person; a part of the name is enough, and a small typing error does no harm.",
	"ring_no_call":          "No WhatsApp group call is running here that you are in and someone has answered.",
	"ring_not_portal":       "`!wa ring` works only in a WhatsApp chat's room (a group's)",
	"ring_ringing":          "Ringing Ann, Bob on WhatsApp again. Ringing Cem on WhatsApp failed. Being rung already: Dan.",
	"ring_unknown":          "Nobody in this call has that name. To ring one person, send `!wa ring` and a name: Ann, Bob.",
	"ring_unknown_all_in":   "Nobody in this call has that name. Everyone in this WhatsApp call is connected: there is nobody to ring.",
	"roster_unreadable":     "Could not read this group's members from WhatsApp; try again.",
	"setting_unreadable":    "Reading your WhatsApp call setting failed: try again in a few seconds",
	"shared":                "Group calls are not bridged in a group that other Matrix users share through this bridge.",
	"sweep_failed":          "Ending a WhatsApp call left over from a restart failed: why",
	"sweeping":              "WhatsApp calls are cleaning up after a restart: try again in a few seconds",
	"too_large":             "A WhatsApp group call rings at most 31 other members; this group has 40.",
	"usage":                 "Usage: `!wa call [video]`",
	"video_no_group":        "`!wa call video` works only in a WhatsApp group's room. For a video call to this contact, use the video call button.",
}

func TestTexts(t *testing.T) {
	all, group := texts(waNet, "!wa")
	if len(all)+len(group) != len(waTexts) {
		t.Errorf("%d texts, want %d", len(all)+len(group), len(waTexts))
	}
	for _, m := range []map[string]string{all, group} {
		for kind, got := range m {
			if got != waTexts[kind] {
				t.Errorf("WhatsApp's %s:\n got %q\nwant %q", kind, got, waTexts[kind])
			}
		}
	}

	// Another network's name takes WhatsApp's place, and nothing else of it is left.
	all, group = texts(sigNet, "!signal")
	for kind, got := range all {
		if strings.Contains(strings.ToLower(got), "whatsapp") || strings.Contains(got, "!wa") || strings.Contains(got, "group") {
			t.Errorf("Signal's %s: %q", kind, got)
		}
		if want := strings.NewReplacer("WhatsApp", "Signal", "!wa ", "!signal ").Replace(waTexts[kind]); got != want &&
			kind != "call_help" && kind != "not_portal" && kind != "usage" { // without their words on groups
			t.Errorf("Signal's %s:\n got %q\nwant %q", kind, got, want)
		}
	}
	for kind, got := range group {
		if strings.Contains(strings.ToLower(got), "whatsapp") {
			t.Errorf("Signal's %s: %q", kind, got)
		}
	}
	if got, want := all["not_portal"], "`!signal call` works only in a Signal chat's room (a contact's)"; got != want {
		t.Errorf("Signal's not_portal %q, want %q", got, want)
	}
	if got, want := all["usage"], "Usage: `!signal call`"; got != want || sigNet.CallCommandArgs() != "" {
		t.Errorf("Signal's usage %q, want %q; arguments %q", got, want, sigNet.CallCommandArgs())
	}
}

// The names a network leaves in the bridge DB and in users' session lists: a changed one
// would lose the settings and the memberships to sweep, or leave a second device behind.
func TestNetworkNames(t *testing.T) {
	for _, tc := range []struct {
		n                         Network
		markers, setting, devices string
	}{
		{waNet, "wa_rtc_calls:4900000001", "wa_rtc_calls_setting:@alice:hs", "WhatsApp calls"},
		{sigNet, "signal_rtc_calls:4900000001", "signal_rtc_calls_setting:@alice:hs", "Signal calls"},
	} {
		if a, b, c := tc.n.markersKey(loginA), tc.n.settingKey(owner), tc.n.deviceName(); a != tc.markers ||
			b != tc.setting || c != tc.devices {
			t.Errorf("%s: %q %q %q", tc.n.Name, a, b, c)
		}
	}
}

// The core gets the network: its name in the notices, its codec, its dial timeout.
func TestCallOptionsNetwork(t *testing.T) {
	e := newEnvOn(t, sigNet, Config{})
	if o := e.h.callOptions(label, bridge.VideoCall, e.h.log); o.Network != sigNet.Network {
		t.Errorf("the core's network %+v, want %+v", o.Network, sigNet.Network)
	}
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	if c := e.ghostJoined(t); c.cli.DeviceID != sigNet.GhostDevice {
		t.Errorf("joined as device %s", c.cli.DeviceID)
	}
	if got := e.kv.m[sigNet.markersKey(loginA)]; !strings.Contains(got, string(sigNet.GhostDevice)) {
		t.Errorf("marker %q", got)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	if got := e.hs.notices(roomA, ghostA); len(got) != 1 || got[0] != "Missed Signal call from "+label {
		t.Errorf("notices %q", got)
	}
}

// No line of a Signal hub holds an account ID in full: not the ghost's, not the peer's, not
// the login's, also where a request fails and its error names the URL.
func TestSignalIDsMasked(t *testing.T) {
	const aci = "1a2b3c4d-0000-4000-8000-00000000abcd"
	ghost := id.UserID("@signal_" + aci + ":hs")
	e := newEnvOn(t, sigNet, Config{RingRecipientWorkaround: true})
	e.res.rooms[roomA] = Room{ID: roomA, Ghost: ghost, Owner: owner, Peer: aci}
	e.hs.portal(roomA, ghost, true)
	e.kv.set(sigNet.markersKey(aci), `[{"room":"!a:hs","user":"`+string(ghost)+`","device":"SIGVOICE","id":"1"}]`)
	e.res.login = aci
	e.l = e.h.Attach("gen1", aci, owner, e.sess)
	e.waitSwept(e.l)

	leg := e.incoming(e.l, "CALL1", aci, true)
	e.ghostJoined(t)
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	e.h.mu.Lock()
	clear(e.h.late)
	e.h.mu.Unlock()
	m := e.ownerJoins(roomA)
	e.ghostJoined(t)
	out := e.dialled(t)
	e.h.OnEvent(t.Context(), notification(roomA, owner, m.ID))
	out.end("rejected")
	e.waitCallOver(roomA)

	e.h.d.NewClient = func(u id.UserID) *mautrix.Client {
		cli := e.client(u)
		cli.HomeserverURL.Host = "refused.test"
		return cli
	}
	e.h.OnEvent(t.Context(), &event.Event{Type: event.CallInvite, Sender: owner, RoomID: roomA, ID: "$inv",
		Content: event.Content{Raw: map[string]any{"call_id": "legacy1", "version": "1"}}})
	waitFor(t, "the failed reject", func() bool { return e.logs.line("rejecting a legacy call invite failed") != nil })
	e.h.sendDeclines(t.Context(), roomA, "$ring", []id.UserID{ghost})

	ours, short := 0, 0
	for l := range strings.Lines(e.logs.String()) {
		if !strings.Contains(l, `"component":"calls"`) {
			continue // mautrix's own lines, whose logger the glue gives
		}
		ours++
		if strings.Contains(strings.ToLower(l), aci) {
			t.Errorf("a line holds the account ID: %s", l)
		}
		if strings.Contains(l, "1a2b3c4d") {
			short++
		}
	}
	if ours < 10 || short < 5 {
		t.Errorf("%d lines, %d of them name the contact", ours, short)
	}
}
