//go:build e2e

package main

// The local end-to-end of the !call router (m4-plan §4): mxbot.StartSync and the real router
// as the bot against the harness homeserver, with the human sending messages through
// the client API. It checks what reaches the main loop (dialCommand) and the notices,
// not the call (pkg/bridge's e2e runs RunOutbound). The harness script
// /home/vscode/.cache/m0-local/tests/m4/e2e.sh sets WA_RTC_E2E_HS, WA_RTC_E2E_ROOM,
// WA_RTC_E2E_BOT_TOKEN and WA_RTC_E2E_HUMAN_TOKEN.

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/internal/mxbot"
	"github.com/yoxcu/rtc-bridge/pkg/bridge"
)

// e2eQuiet is how long a message that must change nothing gets to show up.
const e2eQuiet = 3 * time.Second

// e2eRouter is the router of one bot process.
type e2eRouter struct {
	rt       *router
	gate     bridge.Gate
	commands chan dialCommand
	notices  chan string
	cancel   context.CancelFunc
}

func TestE2ERouter(t *testing.T) {
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s not set: run /home/vscode/.cache/m0-local/tests/m4/e2e.sh", k)
		}
		return v
	}
	hs, room, botToken := get("WA_RTC_E2E_HS"), id.RoomID(get("WA_RTC_E2E_ROOM")), get("WA_RTC_E2E_BOT_TOKEN")
	log := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}).With().Timestamp().Logger()
	human := e2eClient(t, hs, get("WA_RTC_E2E_HUMAN_TOKEN"))
	bot := e2eClient(t, hs, botToken)

	r := e2eStartRouter(t, hs, botToken, room, log)
	say := func(content map[string]any) id.EventID {
		t.Helper()
		resp, err := human.SendMessageEvent(t.Context(), room, event.EventMessage, content)
		if err != nil {
			t.Fatal(err)
		}
		return resp.EventID
	}
	text := func(body string) map[string]any { return map[string]any{"msgtype": "m.text", "body": body} }

	// Before WhatsApp is connected (run syncs Matrix first), a !call is refused.
	say(text("!call +49 173 1234567"))
	r.wantNotice(t, "Not connected to WhatsApp yet: try again in a moment")
	r.rt.ready.Store(true) // as run does once WhatsApp is connected

	// A number as pasted from Android (direction marks, NBSP, dashes) is a command.
	first := say(text("!call ‪+49 (173) 123‑4567‬"))
	r.wantCommand(t, "+491731234567", first)
	r.gate.Release() // the call is over

	// An edit of it, a notice, an emote, the bot's own message and other text change nothing.
	say(map[string]any{"msgtype": "m.text", "body": "* !call +49 173 7654321",
		"m.new_content": map[string]any{"msgtype": "m.text", "body": "!call +49 173 7654321"},
		"m.relates_to":  map[string]any{"rel_type": "m.replace", "event_id": first}})
	say(map[string]any{"msgtype": "m.notice", "body": "!call +49 173 7654321"})
	say(map[string]any{"msgtype": "m.emote", "body": "!call +49 173 7654321"})
	if _, err := bot.SendMessageEvent(t.Context(), room, event.EventMessage, text("!call +49 173 7654321")); err != nil {
		t.Fatal(err)
	}
	say(text("calling +49 173 7654321 later"))
	r.wantNothing(t)

	// Invalid numbers get the usage.
	say(text("!call 0173 1234567"))
	r.wantNotice(t, callUsage)
	say(text("!Call hello"))
	r.wantNotice(t, callUsage)

	// A reply (no fallback in the body, as Element X sends it) and Element X's
	// rich-text escapes are commands.
	reply := say(map[string]any{"msgtype": "m.text", "body": "!call +4917312345",
		"m.relates_to": map[string]any{"m.in_reply_to": map[string]any{"event_id": first}}})
	r.wantCommand(t, "+4917312345", reply)
	// ... and while that call is active, the next one is busy.
	say(text(`\!call \+49 173 1234567`))
	r.wantNotice(t, "A call is already active")
	r.gate.Release()
	escaped := say(text(`\!call \+49 173 1234567`))
	r.wantCommand(t, "+491731234567", escaped)
	r.gate.Release()

	// A restart of the bot (same device) within Synapse's 2 min initial-sync cache must
	// not replay the commands above (m4-verify §local-e2e).
	r.cancel()
	r = e2eStartRouter(t, hs, botToken, room, log)
	r.rt.ready.Store(true) // a replayed !call would be a command
	r.wantNothing(t)
}

// e2eStartRouter starts a bot process's sync with its own client (a restart starts
// from an empty store) and returns once the initial sync is done. Like run's, the
// router is not ready (WhatsApp not connected) until the caller says so.
func e2eStartRouter(t *testing.T, hs, token string, room id.RoomID, log zerolog.Logger) *e2eRouter {
	t.Helper()
	cli := e2eClient(t, hs, token)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	r := &e2eRouter{commands: make(chan dialCommand, 1), notices: make(chan string, 8), cancel: cancel}
	rt := (&router{self: cli.UserID, gate: &r.gate, commands: r.commands, log: log,
		notice: func(text string) { r.notices <- text }}).
		route(room, func(*event.Event) { t.Error("unexpected legacy call invite") })
	r.rt = rt
	first := make(chan struct{})
	closed := false
	cli.Syncer.(*mautrix.DefaultSyncer).OnSync(func(context.Context, *mautrix.RespSync, string) bool {
		if !closed {
			closed = true
			close(first)
		}
		return true
	})
	if err := mxbot.StartSync(ctx, cli, rt.Router, func(err error) { t.Errorf("sync: %v", err) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first:
	case <-time.After(30 * time.Second):
		t.Fatal("no initial sync")
	}
	return r
}

func (r *e2eRouter) wantCommand(t *testing.T, number string, evt id.EventID) {
	t.Helper()
	select {
	case c := <-r.commands:
		if c.number != number || c.event != evt {
			t.Errorf("command %s from %s, want %s from %s", c.number, c.event, number, evt)
		}
	case n := <-r.notices:
		t.Fatalf("notice %q, want the command %s", n, number)
	case <-time.After(10 * time.Second):
		t.Fatalf("no command %s", number)
	}
}

func (r *e2eRouter) wantNotice(t *testing.T, text string) {
	t.Helper()
	select {
	case n := <-r.notices:
		if n != text {
			t.Errorf("notice %q, want %q", n, text)
		}
	case c := <-r.commands:
		t.Fatalf("command %s from %s, want the notice %q", c.number, c.event, text)
	case <-time.After(10 * time.Second):
		t.Fatalf("no notice %q", text)
	}
}

func (r *e2eRouter) wantNothing(t *testing.T) {
	t.Helper()
	select {
	case c := <-r.commands:
		t.Errorf("command %s from %s, want none", c.number, c.event)
	case n := <-r.notices:
		t.Errorf("notice %q, want none", n)
	case <-time.After(e2eQuiet):
	}
}

func e2eClient(t *testing.T, hs, token string) *mautrix.Client {
	t.Helper()
	cli, err := mautrix.NewClient(hs, "", token)
	if err != nil {
		t.Fatal(err)
	}
	who, err := cli.Whoami(t.Context())
	if err != nil {
		t.Fatalf("whoami: %v", err)
	}
	cli.UserID, cli.DeviceID = who.UserID, who.DeviceID
	return cli
}
