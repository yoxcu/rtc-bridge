package mxbot

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"
)

// fakeLoginHS answers /login and /whoami; whoami reports who for the token "tok".
func fakeLoginHS(t *testing.T, who string) (*httptest.Server, *map[string]any) {
	var login map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/_matrix/client/v3/login":
			if err := json.NewDecoder(r.Body).Decode(&login); err != nil {
				t.Error(err)
			}
			if login["password"] != "pw" {
				w.WriteHeader(http.StatusForbidden)
				w.Write([]byte(`{"errcode":"M_FORBIDDEN","error":"Invalid password"}`))
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"user_id": "@bot:hs", "device_id": login["device_id"], "access_token": "tok"})
		case "/_matrix/client/v3/account/whoami":
			if r.Header.Get("Authorization") != "Bearer tok" {
				w.WriteHeader(http.StatusUnauthorized)
				w.Write([]byte(`{"errcode":"M_UNKNOWN_TOKEN","error":"Invalid access token"}`))
				return
			}
			w.Write([]byte(who))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &login
}

func pw(s string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return s, nil }
}

func TestMatrixLoginFirstRun(t *testing.T) {
	srv, login := fakeLoginHS(t, "")
	path := filepath.Join(t.TempDir(), "s.json")
	f := LoginFlags{Session: path, HS: srv.URL, User: "@bot:hs", Device: "WARTCBRIDGE"}
	cli, err := Login(context.Background(), f, pw("pw"), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if cli.UserID != "@bot:hs" || cli.DeviceID != "WARTCBRIDGE" || cli.AccessToken != "tok" {
		t.Fatalf("client %s %s %s", cli.UserID, cli.DeviceID, cli.AccessToken)
	}
	l := *login
	if l["type"] != "m.login.password" || l["initial_device_display_name"] != "rtc-bridge" ||
		l["identifier"].(map[string]any)["user"] != "@bot:hs" {
		t.Fatalf("login body %v", l)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("session file: %v %v", fi, err)
	}
	var s matrixSession
	raw, _ := os.ReadFile(path)
	if err := json.Unmarshal(raw, &s); err != nil || s != (matrixSession{srv.URL, "@bot:hs", "WARTCBRIDGE", "tok", false}) {
		t.Fatalf("session %+v %v", s, err)
	}

	// No flags and no password needed the second time.
	noPW := func(context.Context) (string, error) { return "", errors.New("asked for a password") }
	srv2, _ := fakeLoginHS(t, `{"user_id":"@bot:hs","device_id":"WARTCBRIDGE"}`)
	rewriteHS(t, path, srv2.URL)
	if cli, err = Login(context.Background(), LoginFlags{Session: path}, noPW, zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	if cli.DeviceID != "WARTCBRIDGE" || cli.UserID != "@bot:hs" {
		t.Fatalf("restored %s %s", cli.UserID, cli.DeviceID)
	}
}

// An appservice session masquerades as the ghost on its device in every request.
func TestMatrixLoginAppService(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Header.Get("Authorization") != "Bearer as-tok" || q.Get("user_id") != "@ghost:hs" || q.Get("device_id") != "WAVOICE" {
			t.Errorf("request %s %v", r.URL.Path, q)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"user_id":"@ghost:hs","device_id":"WAVOICE"}`))
	}))
	t.Cleanup(srv.Close)
	path := filepath.Join(t.TempDir(), "ghost.json")
	if err := writeSession(path, matrixSession{srv.URL, "@ghost:hs", "WAVOICE", "as-tok", true}); err != nil {
		t.Fatal(err)
	}
	cli, err := Login(context.Background(), LoginFlags{Session: path}, pw(""), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if !cli.SetAppServiceUserID || !cli.SetAppServiceDeviceID {
		t.Error("client does not masquerade")
	}
}

func rewriteHS(t *testing.T, path, hs string) {
	raw, _ := os.ReadFile(path)
	var s matrixSession
	json.Unmarshal(raw, &s)
	s.Homeserver = hs
	os.Remove(path)
	if err := writeSession(path, s); err != nil {
		t.Fatal(err)
	}
}

func TestMatrixLoginErrors(t *testing.T) {
	dir := t.TempDir()
	srv, _ := fakeLoginHS(t, `{"user_id":"@bot:hs","device_id":"OTHER"}`)
	saved := func(name, token string) string {
		path := filepath.Join(dir, name)
		if err := writeSession(path, matrixSession{srv.URL, "@bot:hs", "WARTCBRIDGE", token, false}); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, c := range []struct {
		name string
		f    LoginFlags
		pw   string
		want string
	}{
		{"no flags", LoginFlags{Session: filepath.Join(dir, "none")}, "pw", "pass -hs and -user"},
		{"bad password", LoginFlags{Session: filepath.Join(dir, "x"), HS: srv.URL, User: "@bot:hs", Device: "D"}, "nope", "M_FORBIDDEN"},
		{"unknown token", LoginFlags{Session: saved("old.json", "revoked")}, "", "delete the file"},
		{"other device", LoginFlags{Session: saved("dev.json", "tok")}, "", "token belongs to @bot:hs/OTHER"},
		{"other user", LoginFlags{Session: saved("user.json", "tok"), User: "@else:hs"}, "", "not -user @else:hs"},
	} {
		_, err := Login(context.Background(), c.f, pw(c.pw), zerolog.Nop())
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.name, err, c.want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "x")); err == nil {
		t.Error("failed login wrote a session file")
	}
	if err := writeSession(filepath.Join(dir, "dev.json"), matrixSession{}); err == nil {
		t.Error("writeSession overwrote a session file")
	}
}

// Ctrl+C at the password prompt cancels ctx; the prompt must give up without Enter.
func TestReadCtxCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	block := make(chan struct{})
	defer close(block)
	aborted := false
	done := make(chan error)
	go func() {
		_, err := readCtx(ctx, func() ([]byte, error) { <-block; return nil, nil }, func() { aborted = true })
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !aborted {
			t.Fatalf("err %v, aborted %v", err, aborted)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("prompt still waiting after ctx ended")
	}
	if b, err := readCtx(context.Background(), func() ([]byte, error) { return []byte("pw"), nil }, func() {}); string(b) != "pw" || err != nil {
		t.Fatalf("read %q, %v", b, err)
	}
}

func TestLoginFlagsCheck(t *testing.T) {
	for _, c := range []struct {
		user, arg, err string
	}{
		{"", "!r:hs", ""},
		{"@bot:hs", "!r:hs", ""},
		{"bot", "!r:hs", "bad -user"},
		{"", "#alias:hs", "not a room ID"},
	} {
		f := LoginFlags{User: id.UserID(c.user)}
		room, err := f.Check(c.arg)
		switch {
		case c.err == "" && (err != nil || room != id.RoomID(c.arg)):
			t.Errorf("%q %q: %q %v", c.user, c.arg, room, err)
		case c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)):
			t.Errorf("%q %q: got %v, want %q", c.user, c.arg, err, c.err)
		}
	}
}

// loginErrors is every error text that names a login flag, for f.
func loginErrors(t *testing.T, f LoginFlags) []string {
	t.Helper()
	dir := t.TempDir()
	srv, _ := fakeLoginHS(t, `{"user_id":"@bot:hs","device_id":"WARTCBRIDGE"}`)
	user := filepath.Join(dir, "user.json")
	if err := writeSession(user, matrixSession{srv.URL, "@bot:hs", "WARTCBRIDGE", "tok", false}); err != nil {
		t.Fatal(err)
	}
	var got []string
	none := f
	none.Session, none.HS, none.User = filepath.Join(dir, "none"), "", ""
	_, err := Login(context.Background(), none, pw("pw"), zerolog.Nop())
	got = append(got, strings.ReplaceAll(fmt.Sprint(err), dir, "DIR"))
	other := f
	other.Session, other.User = user, "@else:hs"
	_, err = Login(context.Background(), other, pw(""), zerolog.Nop())
	got = append(got, strings.ReplaceAll(fmt.Sprint(err), dir, "DIR"))
	bad := f
	bad.User = "bot"
	_, err = bad.Check("!r:hs")
	return append(got, fmt.Sprint(err))
}

// The empty prefix gives rtc-bridge's texts byte for byte (sg3-plan SR29).
func TestLoginFlagsNoPrefix(t *testing.T) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	var f LoginFlags
	f.Register(fs, Defaults{Session: "matrix-session.json", Device: "WARTCBRIDGE"})
	for name, def := range map[string]string{"session": "matrix-session.json", "hs": "", "user": "", "device": "WARTCBRIDGE"} {
		if fl := fs.Lookup(name); fl == nil || fl.DefValue != def {
			t.Errorf("flag -%s: %v, want default %q", name, fl, def)
		}
	}
	_, _, parseErr := id.UserID("bot").Parse()
	want := []string{
		"no session file DIR/none yet: pass -hs and -user to log in",
		"session file DIR/user.json is for @bot:hs, not -user @else:hs: delete it or use another -session",
		"bad -user: " + parseErr.Error(),
	}
	if got := loginErrors(t, f); !slices.Equal(got, want) {
		t.Errorf("errors\n%q\nwant\n%q", got, want)
	}
}

// sig-test's "matrix-" prefix names its own flags (SD44).
func TestLoginFlagsPrefix(t *testing.T) {
	fs := flag.NewFlagSet("sig-test", flag.ContinueOnError)
	var f LoginFlags
	f.Register(fs, Defaults{Prefix: "matrix-", Session: "s.json", Device: "SIGRTC"})
	if err := fs.Parse([]string{"-matrix-hs", "https://hs", "-matrix-user", "@bot:hs"}); err != nil {
		t.Fatal(err)
	}
	if f.HS != "https://hs" || f.User != "@bot:hs" || f.Session != "s.json" || f.Device != "SIGRTC" {
		t.Fatalf("parsed %+v", f)
	}
	for _, name := range []string{"session", "hs", "user", "device"} {
		if fs.Lookup(name) != nil || fs.Lookup("matrix-"+name) == nil {
			t.Errorf("flag -%s registered without the prefix, or -matrix-%s missing", name, name)
		}
	}
	_, _, parseErr := id.UserID("bot").Parse()
	want := []string{
		"no session file DIR/none yet: pass -matrix-hs and -matrix-user to log in",
		"session file DIR/user.json is for @bot:hs, not -matrix-user @else:hs: delete it or use another -matrix-session",
		"bad -matrix-user: " + parseErr.Error(),
	}
	if got := loginErrors(t, f); !slices.Equal(got, want) {
		t.Errorf("errors\n%q\nwant\n%q", got, want)
	}
}
