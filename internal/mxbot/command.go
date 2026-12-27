package mxbot

import (
	"strings"
	"unicode"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// CommandText is the body of evt if it can be a command for the bot self, as a
// Router's OnMessage sees it: only plain text (m.text) from someone other than the bot,
// not an edit, and only its body (replies and thread messages count). ok is false for
// any other message, which is ignored silently.
func CommandText(evt *event.Event, self id.UserID) (body string, ok bool) {
	msg := evt.Content.AsMessage() // never nil
	if evt.Sender == self || msg.MsgType != event.MsgText || msg.RelatesTo.GetReplaceID() != "" {
		return "", false
	}
	return msg.Body, true
}

// CommandArgs reads body as the command word (e.g. "!call") and its arguments. isCmd
// is false unless body's first word is word, compared case-insensitively; rest is the
// remainder with surrounding space trimmed. A \ before ASCII punctuation is dropped
// first, as Markdown would (Element X's rich-text mode may send "\!call \+49…";
// unverified).
func CommandArgs(body, word string) (rest string, isCmd bool) {
	body = strings.TrimSpace(unescapePunct(body))
	first := body
	if i := strings.IndexFunc(body, unicode.IsSpace); i >= 0 {
		first, rest = body[:i], body[i:]
	}
	if !strings.EqualFold(first, word) {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

// unescapePunct drops a \ in front of ASCII punctuation (CommonMark backslash escapes).
func unescapePunct(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && s[i+1] < unicode.MaxASCII &&
			(unicode.IsPunct(rune(s[i+1])) || unicode.IsSymbol(rune(s[i+1]))) {
			i++ // keep the escaped character, even a second \
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
