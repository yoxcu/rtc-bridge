package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// stderrOf runs fn with os.Stderr captured (the flag errors and the logger write there).
func stderrOf(t *testing.T, fn func() int) (int, string) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stderr
	os.Stderr = w
	text := make(chan string)
	go func() {
		b, _ := io.ReadAll(r)
		text <- string(b)
	}()
	code := fn()
	os.Stderr = saved
	w.Close()
	return code, <-text
}

// -watch takes only the session and logging flags: anything for a call is refused
// before WhatsApp is touched, and the refusal names the flags it does take.
func TestWatchFlags(t *testing.T) {
	const takes = "(it takes -db, -log-level, -presence, -wa-log-level)"
	for args, stray := range map[string]string{
		"-watch -dial +4917312345678 -video": "-dial, -video do not apply",
		"-watch -from +4917312345678":        "-from do not apply",
		"-watch -max-duration 4m":            "-max-duration do not apply",
		"-watch -play x.wav -db x.db":        "-play do not apply",
	} {
		code, text := stderrOf(t, func() int { return runWATest(strings.Fields(args)) })
		if code != 2 || !strings.Contains(text, stray+" to -watch "+takes) {
			t.Errorf("%s: exit %d, %q; want 2 and %q", args, code, text, stray)
		}
	}
	// An invalid value of a flag -watch takes is refused as it is without -watch.
	if code, text := stderrOf(t, func() int { return runWATest([]string{"-watch", "-presence", "away"}) }); code != 2 ||
		!strings.HasPrefix(text, "-presence: ") {
		t.Errorf("-presence away: exit %d, %q", code, text)
	}
}

// Every flag -watch takes passes (wa-test parses them all), and a session that is not
// paired is refused before connecting: -watch never shows a QR code.
func TestWatchUnpaired(t *testing.T) {
	db := filepath.Join(t.TempDir(), "wa.db")
	code, text := stderrOf(t, func() int {
		return runWATest([]string{"-watch", "-db", db, "-presence", "none", "-log-level", "info", "-wa-log-level", "warn"})
	})
	if code != 2 || !strings.Contains(text, "-watch needs a paired session") || strings.Contains(text, "do not apply") {
		t.Errorf("exit %d, %q", code, text)
	}
}

// The connection's ends whatsmeow does not reconnect after end the watch, each with a
// reason; a plain disconnect (whatsmeow reconnects) does not.
func TestWatchEnds(t *testing.T) {
	for _, evt := range []any{&events.StreamReplaced{}, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut},
		&events.TemporaryBan{Code: events.TempBanSentToTooManyPeople, Expire: time.Hour}, &events.ClientOutdated{},
		&events.ConnectFailure{Reason: events.ConnectFailureReason(418), Message: "+4917312345678"}} {
		w := &watcher{end: make(chan string, 1)}
		w.handle(&events.Disconnected{})
		w.handle(evt)
		select {
		case why := <-w.end:
			if why == "" || strings.Contains(why, "4917312345678") {
				t.Errorf("%T: end reason %q", evt, why)
			}
		default:
			t.Errorf("%T does not end the watch", evt)
		}
	}
	w := &watcher{end: make(chan string, 1)}
	w.handle(&events.Disconnected{})
	if len(w.end) != 0 {
		t.Error("a disconnect ends the watch")
	}
}

// -watch's fixtures (m8-plan §5.1): a 15-digit LID survives; the fake number and the
// group IDs never reach its lines.
var (
	watchLID   = types.JID{User: "123456789012345", Server: types.HiddenUserServer}
	watchPN    = types.NewJID("4917312345678", types.DefaultUserServer)
	watchGroup = types.NewJID(watchPN.User+"-1600000000", types.GroupServer)
	watchNew   = types.NewJID("120363000000000001", types.GroupServer)
)

// watchClient is a client on a fresh session store, with the store's LID map (a store
// sets it at pairing); it never connects.
func watchClient(t *testing.T) *whatsmeow.Client {
	t.Helper()
	cli, err := openClient(context.Background(), filepath.Join(t.TempDir(), "wa.db"), zerolog.Nop(), zerolog.Disabled)
	if err != nil {
		t.Fatal(err)
	}
	cli.Store.LIDs = cli.Store.Container.(*sqlstore.Container).LIDMap
	return cli
}

// The watch lines on fake events: a group call's notice through wa.Observe and a
// call-log record of the phone's (creator and group masked, participants counted).
func TestWatcher(t *testing.T) {
	cli := watchClient(t)
	cli.SynchronousAck = true
	var out bytes.Buffer
	w := &watcher{sess: wa.Observe(cli, zerolog.New(&out)), out: zerolog.New(&out), end: make(chan string, 1)}
	cli.AddEventHandler(w.handle)

	cli.DangerousInternals().HandleCallEvent(context.Background(), &waBinary.Node{Tag: "call",
		Attrs: waBinary.Attrs{"from": watchLID, "id": "s1", "t": "1"},
		Content: []waBinary.Node{{Tag: "offer_notice", Attrs: waBinary.Attrs{"call-id": "C1", "call-creator": watchLID,
			"caller_pn": watchPN, "group-jid": watchGroup, "media": "audio", "type": "group"}}}})
	cli.DangerousInternals().DispatchEvent(&events.AppState{Index: []string{"call_log"},
		SyncActionValue: &waSyncAction.SyncActionValue{CallLogAction: &waSyncAction.CallLogAction{
			CallLogRecord: &waSyncAction.CallLogRecord{
				CallID: proto.String("C1"), CallCreatorJID: proto.String(watchPN.String()), GroupJID: proto.String(watchNew.String()),
				CallResult: waSyncAction.CallLogRecord_MISSED.Enum(), IsIncoming: proto.Bool(true),
				Participants: []*waSyncAction.CallLogRecord_ParticipantInfo{
					{UserJID: proto.String(watchLID.String())}, {UserJID: proto.String(watchPN.String())}},
			}}}})
	cli.DangerousInternals().DispatchEvent(&events.AppState{Index: []string{"mute"}}) // not a call: no line

	lines := map[string]map[string]any{}
	for _, l := range bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n")) {
		var m map[string]any
		if err := json.Unmarshal(l, &m); err != nil {
			t.Fatalf("line %q: %v", l, err)
		}
		lines[m["message"].(string)] = m
	}
	if len(lines) != 2 {
		t.Errorf("want the notice and the record, got:\n%s", &out)
	}
	notice := lines["whatsapp call notice"]
	if notice["creator"] != watchLID.String() || notice["group"] != "pn-"+logid.Hash(watchPN.User)+"-pn-"+logid.Hash("1600000000")+"@g.us" {
		t.Errorf("notice %v", notice)
	}
	rec := lines["whatsapp call log record"]
	for k, v := range map[string]any{"call_id": "C1", "result": "MISSED", "creator": "pn-" + logid.Hash(watchPN.User) + "@s.whatsapp.net",
		"group": "pn-" + logid.Hash(watchNew.User) + "@g.us", "participants": 2.0, "incoming": true} {
		if rec[k] != v {
			t.Errorf("record %s = %v, want %v (%v)", k, rec[k], v, rec)
		}
	}
	for _, s := range []string{watchPN.User, "1600000000", watchNew.User} {
		if bytes.Contains(out.Bytes(), []byte(s)) {
			t.Errorf("%q logged:\n%s", s, &out)
		}
	}
}

// A record's JIDs as LogJID names them (a hosted LID kept, a legacy number masked), a
// text that is no JID masked as a text.
func TestWatcherLogJID(t *testing.T) {
	cli := watchClient(t)
	w := &watcher{sess: wa.Observe(cli, zerolog.Nop())}
	for in, want := range map[string]string{
		"":                                   "",
		watchLID.String():                    watchLID.String(),
		watchLID.User + ":99@hosted.lid":     watchLID.User + ":99@hosted.lid",
		watchPN.User + "@c.us":               "pn-" + logid.Hash(watchPN.User) + "@c.us",
		watchPN.User + ".1.2@s.whatsapp.net": "pn-" + logid.Hash(watchPN.User) + ".1.2@s.whatsapp.net", // no JID
		watchPN.User + "-1600000000@g.us":    w.sess.LogJID(context.Background(), watchGroup),
		watchPN.User:                         "pn-" + logid.Hash(watchPN.User), // no server
		watchPN.User + "@x":                  "pn-" + logid.Hash(watchPN.User) + "@x",
		watchPN.String():                     "pn-" + logid.Hash(watchPN.User) + "@s.whatsapp.net",
	} {
		if got := w.logJID(in); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
