package mxbot

import (
	"testing"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/internal/mxbot/mxbottest"
)

func textMessage(sender id.UserID, msgType event.MessageType, body string, rel *event.RelatesTo) *event.Event {
	evt := mxbottest.RoomEvent(testRoom, event.EventMessage, nil)
	evt.Sender = sender
	evt.Content = event.Content{Parsed: &event.MessageEventContent{MsgType: msgType, Body: body, RelatesTo: rel}}
	return evt
}

func TestCommandText(t *testing.T) {
	const bot = mxbottest.Bot
	for _, c := range []struct {
		name string
		evt  *event.Event
		ok   bool
	}{
		{"text", textMessage("@alice:hs", event.MsgText, "!call", nil), true},
		{"reply", textMessage("@alice:hs", event.MsgText, "!call", &event.RelatesTo{
			InReplyTo: &event.InReplyTo{EventID: "$orig"}}), true},
		{"thread", textMessage("@alice:hs", event.MsgText, "!call", &event.RelatesTo{
			Type: event.RelThread, EventID: "$root"}), true},
		{"the bot's own", textMessage(bot, event.MsgText, "!call", nil), false},
		{"a notice", textMessage("@alice:hs", event.MsgNotice, "!call", nil), false},
		{"an emote", textMessage("@alice:hs", event.MsgEmote, "!call", nil), false},
		{"an edit", textMessage("@alice:hs", event.MsgText, "!call", &event.RelatesTo{
			Type: event.RelReplace, EventID: "$orig"}), false},
		{"unparsed", mxbottest.RoomEvent(testRoom, event.EventMessage, nil), false},
	} {
		body, ok := CommandText(c.evt, bot)
		if ok != c.ok || (ok && body != "!call") || (!ok && body != "") {
			t.Errorf("%s: CommandText = %q, %v; want ok %v", c.name, body, ok, c.ok)
		}
	}
}

func TestCommandArgs(t *testing.T) {
	for _, c := range []struct{ body, rest string }{
		{"!call", ""},
		{"!CALL", ""},
		{"!Call", ""},
		{`\!call`, ""},
		{"!call  x ", "x"},
		{"  !call\tx y\n", "x y"},
		{"!call x", "x"}, // NBSP is a space
		{`\!call \+49`, "+49"},
	} {
		if rest, isCmd := CommandArgs(c.body, "!call"); !isCmd || rest != c.rest {
			t.Errorf("CommandArgs(%q) = %q, %v; want %q, true", c.body, rest, isCmd, c.rest)
		}
	}
	for _, body := range []string{
		"", "hi", "!caller", "!calls x", "x !call", "call", "* !call", `\\!call`,
	} {
		if rest, isCmd := CommandArgs(body, "!call"); isCmd || rest != "" {
			t.Errorf("CommandArgs(%q) = %q, %v; want no command", body, rest, isCmd)
		}
	}
}
