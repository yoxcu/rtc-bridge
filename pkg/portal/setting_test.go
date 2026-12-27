package portal

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

func TestSettingNames(t *testing.T) {
	for _, s := range []callSetting{settingOff, settingVoice, settingVideo} {
		if got, ok := parseSetting(s.String()); !ok || got != s {
			t.Errorf("parseSetting(%q) = %v, %v", s, got, ok)
		}
	}
	for _, bad := range []string{"", "Video", "on", "audio"} {
		if _, ok := parseSetting(bad); ok {
			t.Errorf("parseSetting(%q) succeeded", bad)
		}
	}
	if defaultSetting != settingVideo {
		t.Errorf("default %v, want video (m6-plan D21, SD73)", defaultSetting)
	}
}

// limit applies D21 only; D12's mirror is bridge.IncomingVideo's.
func TestSettingLimit(t *testing.T) {
	for _, tc := range []struct {
		s        callSetting
		in, want bridge.VideoMode
	}{
		{settingVideo, bridge.VideoCall, bridge.VideoCall},
		{settingVideo, bridge.VideoBridged, bridge.VideoBridged},
		{settingVoice, bridge.VideoCall, bridge.VideoNone},
		{settingVoice, bridge.VideoBridged, bridge.VideoNone},
		{settingOff, bridge.VideoCall, bridge.VideoNone},
	} {
		if got := tc.s.limit(tc.in); got != tc.want {
			t.Errorf("%v.limit(%v) = %v, want %v", tc.s, tc.in, got, tc.want)
		}
	}
}

// setting reads the key: no key is the default, an unknown value or a failed read an
// error; a read on a done context fails (the caller must pass a live one).
func TestHubSetting(t *testing.T) {
	e := newEnv(t, Config{})
	ctx := context.Background()
	if s, err := e.h.setting(ctx, owner); s != settingVideo || err != nil {
		t.Errorf("no key: %v, %v", s, err)
	}
	for _, s := range []callSetting{settingOff, settingVoice, settingVideo} {
		if err := e.h.setSetting(ctx, owner, s); err != nil {
			t.Fatal(err)
		}
		if got, err := e.h.setting(ctx, owner); got != s || err != nil {
			t.Errorf("stored %v: read %v, %v", s, got, err)
		}
	}
	if got := e.kv.m[waNet.settingKey(owner)]; got != "video" {
		t.Errorf("stored %q for video, want it stored explicitly", got)
	}
	if s, err := e.h.setting(ctx, carol); s != defaultSetting || err != nil {
		t.Errorf("another user: %v, %v (per Matrix account)", s, err)
	}
	e.kv.set(waNet.settingKey(owner), "loud")
	if _, err := e.h.setting(ctx, owner); !errors.Is(err, errUnknownSetting) {
		t.Errorf("unknown value: %v", err)
	}
	e.kv.err = errors.New("db down")
	if _, err := e.h.setting(ctx, owner); err == nil {
		t.Error("a failed read gave a setting")
	}
	e.kv.err = nil
	done, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := e.h.setting(done, owner); !errors.Is(err, context.Canceled) {
		t.Errorf("read on a cancelled context: %v", err)
	}
}

func TestCommand(t *testing.T) {
	e := newEnv(t, Config{})
	ctx := context.Background()
	const change = " Change it with `!wa calls off`, `!wa calls voice` or `!wa calls video`."
	// The fork's glue test asserts the voice text too (m7-plan D33, S11).
	const (
		video = "Calls ring in Matrix; a video call rings as one, shows the contact's camera, and the contact sees " +
			"yours while it is on."
		voice = "Calls ring in Matrix as voice calls, video calls included (you don't see the contact's camera, and " +
			"they don't see yours)."
	)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "Your WhatsApp calls: **video**. " + video + change},
		{[]string{"voice"}, "Your WhatsApp calls: **voice**, from the next call on. " + voice},
		{nil, "Your WhatsApp calls: **voice**. " + voice + change},
		{[]string{"OFF"}, "Your WhatsApp calls: **off**, from the next call on. Calls are not bridged: they ring " +
			"only on your phone, and you cannot call from Matrix."},
		{nil, "Your WhatsApp calls: **off**. Calls are not bridged: they ring only on your phone, and you cannot " +
			"call from Matrix." + change},
		{[]string{"maybe"}, "Usage: `!wa calls [off/voice/video]`"},
		{[]string{"video", "now"}, "Usage: `!wa calls [off/voice/video]`"},
		{[]string{"Video"}, "Your WhatsApp calls: **video**, from the next call on. " + video},
	} {
		if got := e.h.Command(ctx, owner, tc.args); got != tc.want {
			t.Errorf("calls %q:\n got %q\nwant %q", tc.args, got, tc.want)
		}
	}
	if s, _ := e.h.setting(ctx, owner); s != settingVideo {
		t.Errorf("setting %v after the commands", s)
	}

	e.kv.err = errors.New("db down")
	if got := e.h.Command(ctx, owner, nil); got != "Failed to read your call setting: db down" {
		t.Errorf("failed read: %q", got)
	}
	if got := e.h.Command(ctx, owner, []string{"off"}); got != "Failed to save your call setting: db down" {
		t.Errorf("failed write: %q", got)
	}
	e.kv.err = nil
	e.kv.set(waNet.settingKey(owner), "loud") // a broken value is shown as an error and can be overwritten
	if got := e.h.Command(ctx, owner, nil); !strings.HasPrefix(got, "Failed to read your call setting: ") {
		t.Errorf("unknown value: %q", got)
	}
	if got := e.h.Command(ctx, owner, []string{"voice"}); !strings.HasPrefix(got, "Your WhatsApp calls: **voice**") {
		t.Errorf("overwriting an unknown value: %q", got)
	}

	changes := e.logs.lines("call setting changed")
	if len(changes) != 4 {
		t.Fatalf("%d call setting changed lines, want 4", len(changes))
	}
	if c := changes[0]; c["user"] != logid.Mask(string(owner)) || c["setting"] != "voice" || c["was"] != "video" {
		t.Errorf("first change logged as %v", c)
	}
	if _, ok := changes[3]["was"]; ok {
		t.Errorf("a change over an unknown value logged was: %v", changes[3])
	}
	if logs := e.logs.String(); strings.Contains(logs, "Calls ring") || strings.Contains(logs, waNet.settingKey("")) {
		t.Error("a log line holds a reply or the key (m5-plan §10)")
	}
	if (*Hub)(nil).Command(ctx, owner, nil) != "" {
		t.Error("a nil hub replied")
	}
}

// The texts other code shows, built from settingNames and defaultSetting: the help line's
// arguments and description, the portal's notice, the unknown value's error.
func TestSettingTexts(t *testing.T) {
	if CommandArgs != "[off/voice/video]" {
		t.Errorf("CommandArgs %q", CommandArgs)
	}
	if help := waNet.CommandHelp(); help != "Show or change how your WhatsApp calls are bridged: off, voice or video (the default)." {
		t.Errorf("CommandHelp %q", help)
	}
	if want := "the stored call setting is none of off, voice or video"; errUnknownSetting.Error() != want {
		t.Errorf("errUnknownSetting %q", errUnknownSetting)
	}
	if n := noticeCallsOff("!wa"); n.kind != "calls_off" ||
		n.text != `WhatsApp calls are off for you. To turn them on, send "!wa calls video".` {
		t.Errorf("notice %+v", n)
	}
}

// Incoming: off is not bridged (upstream's notice); otherwise the mode is the setting's
// limit of D12's mirror.
func TestInboundSetting(t *testing.T) {
	for _, tc := range []struct {
		setting string // "" = none stored
		video   bool
		want    bridge.VideoMode
	}{
		{"", true, bridge.VideoCall},
		{"video", true, bridge.VideoCall},
		{"video", false, bridge.VideoBridged},
		{"voice", true, bridge.VideoNone},
		{"voice", false, bridge.VideoNone},
	} {
		e := newEnv(t, Config{})
		e.attach()
		if tc.setting != "" {
			e.kv.set(waNet.settingKey(owner), tc.setting)
		}
		leg := e.incoming(e.l, "CALL1", peerA, tc.video)
		if c := e.ghostJoined(t); c.mode != tc.want {
			t.Errorf("setting %q, video %v: joined with %v, want %v", tc.setting, tc.video, c.mode, tc.want)
		}
		want := tc.setting
		if want == "" {
			want = defaultSetting.String()
		}
		if line := e.logs.line("incoming call: bridging it into the portal"); line["setting"] != want {
			t.Errorf("offer line %v, want setting %s", line, want)
		}
		leg.end("hung up by the peer")
		e.waitCallOver(roomA)
	}

	for _, tc := range []struct {
		name  string
		setup func(e *env)
		log   string
	}{
		{"off", func(e *env) { e.kv.set(waNet.settingKey(owner), "off") }, "not bridged; it keeps ringing on the phones"},
		{"unreadable", func(e *env) { e.kv.err = errors.New("db down") }, "reading the call setting failed: not bridged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{})
			e.attach()
			tc.setup(e)
			e.incoming(e.l, "CALL1", peerA, true)
			if e.h.Bridged(loginA, "CALL1") || !e.idle(roomA) || len(e.calls) != 0 {
				t.Error("bridged")
			}
			line := e.logs.line(tc.log)
			if line == nil || (tc.name == "off" && line["why"] != "calls are off for this account") {
				t.Errorf("log line %v", line)
			}
			if ok, _ := e.l.gate.Admit(); !ok {
				t.Error("the gate was left closed")
			}
		})
	}
}

// Outgoing: the setting's limit of a voice call (unreadable is a refusal: TestRefusal).
func TestOutboundSetting(t *testing.T) {
	for setting, want := range map[string]bridge.VideoMode{"": bridge.VideoBridged, "video": bridge.VideoBridged,
		"voice": bridge.VideoNone} {
		e := newEnv(t, Config{})
		e.attach()
		if setting != "" {
			e.kv.set(waNet.settingKey(owner), setting)
		}
		e.ownerJoins(roomA)
		if c := e.ghostJoined(t); c.mode != want {
			t.Errorf("setting %q: joined with %v, want %v", setting, c.mode, want)
		}
		e.dialled(t)
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA)
	}
}

// A change during a call leaves that call as it was admitted and applies to the next.
func TestSettingChangeDuringCall(t *testing.T) {
	e := newEnv(t, Config{})
	e.attach()
	ctx := context.Background()
	e.beforeJoin = func() { e.h.Command(ctx, owner, []string{"voice"}) } // after the admission, before the join
	leg := e.incoming(e.l, "CALL1", peerA, true)
	if c := e.ghostJoined(t); c.mode != bridge.VideoCall {
		t.Errorf("the running call joined with %v, want its admission's video call", c.mode)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	e.beforeJoin = nil
	leg = e.incoming(e.l, "CALL2", peerA, true)
	if c := e.ghostJoined(t); c.mode != bridge.VideoNone {
		t.Errorf("the next call joined with %v, want none (voice)", c.mode)
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
}
