package mxbot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"

	"github.com/yoxcu/rtc-bridge/internal/mxbot/mxbottest"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

func TestSyncFilter(t *testing.T) {
	raw, err := json.Marshal(SyncFilter("!r:hs", time.Unix(0, 42)))
	if err != nil {
		t.Fatal(err)
	}
	// As tested against mautrix v0.32.0 and Synapse's "*" handling (m3-verify §mautrix-lk-sync 1).
	none := `{"not_types":["*","rtc-bridge.start.42"]}`
	want := `{"account_data":` + none + `,"presence":` + none + `,"room":{"account_data":` + none +
		`,"ephemeral":` + none + `,"rooms":["!r:hs"],"timeline":{"limit":50}}}`
	if string(raw) != want {
		t.Fatalf("got  %s\nwant %s", raw, want)
	}
}

func TestSyncRoutesRoomEvents(t *testing.T) {
	hs := &mxbottest.FakeSyncHS{T: t, Initial: mxbottest.Initial, Next: mxbottest.Next}
	cli := mxbottest.Client(t, hs)
	r, f := testRouter()
	ch := make(chan *event.Event, 8)
	r.SetActive(ch)
	ctx, cancel := context.WithCancel(context.Background())
	fatal := make(chan error, 1)
	if err := StartSync(ctx, cli, r, func(err error) { fatal <- err }); err != nil {
		t.Fatal(err)
	}

	var got []string
	for len(got) < 3 {
		select {
		case evt := <-ch:
			got = append(got, evt.ID.String()+" "+evt.Type.String())
		case err := <-fatal:
			t.Fatal(err)
		case <-time.After(5 * time.Second):
			t.Fatalf("got only %v", got)
		}
	}
	// The initial sync is skipped, the state section comes before the timeline, other
	// rooms, to-device events and other types are not forwarded.
	want := []string{"$gap " + rtc.CallMemberType, "$join " + rtc.CallMemberType, "$decline " + rtc.DeclineType}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v\nwant %v", got, want)
	}
	select {
	case evt := <-f.rejects:
		if evt.ID != "$invite" {
			t.Fatalf("rejected %s", evt.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("invite not rejected")
	}

	cancel()
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-fatal:
		t.Fatalf("shutdown reported as fatal: %v", err)
	case evt := <-ch:
		t.Fatalf("extra event %s", evt.ID)
	default:
	}
	// "hi" went to OnMessage, and nothing else did.
	if len(f.messages) != 1 || (<-f.messages).ID != "$msg" {
		t.Fatal("OnMessage did not get exactly $msg")
	}
	filter, used := hs.Filter()
	if filter == "" || !strings.Contains(filter, `"rooms":["!call:hs"]`) || used != "f1" {
		t.Fatalf("filter %s, used %q", filter, used)
	}
}

func TestSyncFatal(t *testing.T) {
	for _, c := range []struct {
		name string
		hs   *mxbottest.FakeSyncHS
		ok   func(error) bool
		log  string // what LogSyncFatal says
	}{
		// Creating the filter is tried once; its failure ends sync.
		{"filter refused", &mxbottest.FakeSyncHS{FilterStatus: http.StatusInternalServerError},
			func(err error) bool { return strings.Contains(err.Error(), "HTTP 500") }, `"message":"matrix sync stopped"`},
		// run tells the user to delete the session file for this one.
		{"token revoked", &mxbottest.FakeSyncHS{SyncStatus: http.StatusUnauthorized,
			SyncBody: `{"errcode":"M_UNKNOWN_TOKEN","error":"Invalid access token"}`},
			func(err error) bool { return errors.Is(err, mautrix.MUnknownToken) },
			`"message":"the homeserver no longer accepts the token in s.json (logged out?): delete the file and run again to log in"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.hs.T = t
			r, _ := testRouter()
			fatal := make(chan error, 1)
			if err := StartSync(context.Background(), mxbottest.Client(t, c.hs), r, func(err error) { fatal <- err }); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-fatal:
				if !c.ok(err) {
					t.Fatalf("unexpected error %v", err)
				}
				var buf bytes.Buffer
				LogSyncFatal(zerolog.New(&buf), err, "s.json")
				if !strings.Contains(buf.String(), c.log) || !strings.Contains(buf.String(), `"level":"error"`) {
					t.Errorf("logged %s, want %s", buf.String(), c.log)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no fatal error")
			}
		})
	}
}

// noticeRoom fails its notices with err.
type noticeRoom struct {
	texts []string
	err   error
}

func (r *noticeRoom) Notice(ctx context.Context, text string) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("no deadline")
	}
	r.texts = append(r.texts, text)
	return r.err
}

func TestNotifier(t *testing.T) {
	var buf bytes.Buffer
	room := &noticeRoom{}
	Notifier(room, zerolog.New(&buf))("hello")
	room.err = errors.New("HTTP 429")
	Notifier(room, zerolog.New(&buf))("again")
	if strings.Join(room.texts, ",") != "hello,again" {
		t.Errorf("posted %q", room.texts)
	}
	if out := buf.String(); strings.Count(out, "\n") != 1 || !strings.Contains(out, `"text":"again"`) ||
		!strings.Contains(out, `"message":"posting the notice failed"`) {
		t.Errorf("logged %s", out)
	}
}
