// Package mxbot holds the Matrix side the standalone binaries (rtc-bridge's lk-test
// and run, sig-test -bridge) share: the bot's login and session file, /sync of the call
// room, the router that hands its events to the active call, and the per-second
// LiveKit log line (sg3-plan SD44). It is standalone-only: scripts/sync-fork.sh never
// copies a root internal/ into a fork, where bridgev2 has its own login and sync.
package mxbot

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/rs/zerolog"
	"golang.org/x/term"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"
)

// matrixSession is what lk-test keeps between runs, so the bot logs in once and keeps
// its device (a fixed device ID is also its fixed LiveKit identity).
type matrixSession struct {
	Homeserver  string      `json:"homeserver"`
	UserID      id.UserID   `json:"user_id"`
	DeviceID    id.DeviceID `json:"device_id"`
	AccessToken string      `json:"access_token"`
	// AppService: AccessToken is an appservice's as_token and the client masquerades as
	// UserID on DeviceID (user_id + device_id query parameters), as a bridge ghost
	// does (M5). Such files are written by hand, never by a login.
	AppService bool `json:"appservice,omitempty"`
}

// LoginFlags are the Matrix login flags of a command. Only Session matters once the
// session file exists. Register sets the flags' prefix, which the error texts name.
type LoginFlags struct {
	Session, HS string
	User        id.UserID
	Device      id.DeviceID
	prefix      string
}

// Defaults are a command's flag prefix and default values: rtc-bridge has no
// prefix, sig-test "matrix-" (its -device-name is the Signal device's).
type Defaults struct {
	Prefix  string
	Session string
	Device  id.DeviceID
}

// Register adds the flags to fs, named with d.Prefix.
func (f *LoginFlags) Register(fs *flag.FlagSet, d Defaults) {
	f.prefix = d.Prefix
	fs.StringVar(&f.Session, d.Prefix+"session", d.Session, "Matrix session file (0600); written by the first login")
	fs.StringVar(&f.HS, d.Prefix+"hs", "", "homeserver base URL for the first login, e.g. https://matrix.example.org")
	fs.StringVar((*string)(&f.User), d.Prefix+"user", "", "bot user ID for the first login, e.g. @wa-rtc:example.org (password: WA_RTC_PASSWORD or prompt)")
	fs.StringVar((*string)(&f.Device), d.Prefix+"device", string(d.Device), "device ID for the first login; it is also the bot's LiveKit identity")
}

// flag is the flag name as the user types it, e.g. "-hs" or "-matrix-hs".
func (f LoginFlags) flag(name string) string { return "-" + f.prefix + name }

// Check validates -user and the command's one argument, the call room's ID, and
// returns the room ID.
func (f LoginFlags) Check(arg string) (id.RoomID, error) {
	if f.User != "" {
		if _, _, err := f.User.Parse(); err != nil {
			return "", fmt.Errorf("bad %s: %w", f.flag("user"), err)
		}
	}
	if !strings.HasPrefix(arg, "!") {
		return "", fmt.Errorf("%q is not a room ID: pass the room ID (!…:server; Element: Room settings → "+
			"Advanced → Internal room ID), not an alias", arg)
	}
	return id.RoomID(arg), nil
}

// Login restores the session file or, if there is none, logs in with the password
// from password(ctx) and writes it. The returned client carries UserID and DeviceID,
// which is all pkg/matrix/rtc needs.
func Login(ctx context.Context, f LoginFlags, password func(context.Context) (string, error), log zerolog.Logger) (*mautrix.Client, error) {
	raw, err := os.ReadFile(f.Session)
	switch {
	case err == nil:
		return restoreSession(ctx, f, raw, log)
	case !errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("read session file: %w", err)
	}
	if f.HS == "" || f.User == "" {
		return nil, fmt.Errorf("no session file %s yet: pass %s and %s to log in", f.Session, f.flag("hs"), f.flag("user"))
	}
	pw, err := password(ctx)
	if err != nil {
		return nil, err
	}
	cli, err := mautrix.NewClient(f.HS, "", "")
	if err != nil {
		return nil, fmt.Errorf("homeserver URL: %w", err)
	}
	cli.Log = log.With().Str("mod", "mautrix").Logger()
	resp, err := cli.Login(ctx, &mautrix.ReqLogin{
		Type:                     mautrix.AuthTypePassword,
		Identifier:               mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: string(f.User)},
		Password:                 pw,
		DeviceID:                 f.Device,
		InitialDeviceDisplayName: "rtc-bridge",
		StoreCredentials:         true,
	})
	if err != nil {
		return nil, fmt.Errorf("login as %s: %w", f.User, err)
	}
	if resp.DeviceID != f.Device { // the LiveKit identity would change on every login
		return nil, fmt.Errorf("homeserver assigned device %s instead of %s", resp.DeviceID, f.Device)
	}
	s := matrixSession{Homeserver: f.HS, UserID: resp.UserID, DeviceID: resp.DeviceID, AccessToken: resp.AccessToken}
	if err := writeSession(f.Session, s); err != nil {
		return nil, err
	}
	log.Info().Stringer("user", s.UserID).Stringer("device", s.DeviceID).Str("session", f.Session).
		Msg("logged in to Matrix; session saved")
	return cli, nil
}

func restoreSession(ctx context.Context, f LoginFlags, raw []byte, log zerolog.Logger) (*mautrix.Client, error) {
	var s matrixSession
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("session file %s: %w", f.Session, err)
	}
	if s.Homeserver == "" || s.UserID == "" || s.DeviceID == "" || s.AccessToken == "" {
		return nil, fmt.Errorf("session file %s is incomplete: delete it and log in again", f.Session)
	}
	if f.User != "" && f.User != s.UserID {
		return nil, fmt.Errorf("session file %s is for %s, not %s %s: delete it or use another %s",
			f.Session, s.UserID, f.flag("user"), f.User, f.flag("session"))
	}
	cli, err := mautrix.NewClient(s.Homeserver, s.UserID, s.AccessToken)
	if err != nil {
		return nil, fmt.Errorf("session file %s: homeserver URL: %w", f.Session, err)
	}
	cli.DeviceID = s.DeviceID
	cli.SetAppServiceUserID, cli.SetAppServiceDeviceID = s.AppService, s.AppService
	cli.Log = log.With().Str("mod", "mautrix").Logger()
	who, err := cli.Whoami(ctx)
	if errors.Is(err, mautrix.MUnknownToken) {
		return nil, fmt.Errorf("the homeserver no longer accepts the token in %s (logged out?): delete the file and log in again", f.Session)
	} else if err != nil {
		return nil, fmt.Errorf("whoami: %w", err)
	}
	if who.UserID != s.UserID || who.DeviceID != s.DeviceID {
		return nil, fmt.Errorf("session file %s says %s/%s but the token belongs to %s/%s: delete the file and log in again",
			f.Session, s.UserID, s.DeviceID, who.UserID, who.DeviceID)
	}
	log.Info().Stringer("user", s.UserID).Stringer("device", s.DeviceID).Bool("appservice", s.AppService).Msg("restored Matrix session")
	return cli, nil
}

// writeSession creates the file 0600 (it holds an access token) and never overwrites one.
func writeSession(path string, s matrixSession) error {
	raw, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("save session: %w", err)
	}
	if _, err := f.Write(append(raw, '\n')); err != nil {
		f.Close()
		return fmt.Errorf("save session: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("save session: %w", err)
	}
	return nil
}

// PasswordFromEnvOrTTY reads the bot's password from WA_RTC_PASSWORD or, without it,
// from the terminal without echo. /dev/tty rather than stdin: the output is usually
// piped through tee, and docker needs -it for it. The prompt gives up when ctx ends:
// lk-test turns Ctrl+C into that, and the read itself would wait for Enter.
func PasswordFromEnvOrTTY(user id.UserID) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		if pw := os.Getenv("WA_RTC_PASSWORD"); pw != "" {
			return pw, nil
		}
		tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
		if err != nil {
			return "", fmt.Errorf("no WA_RTC_PASSWORD and no terminal to ask for the password (docker run -it): %w", err)
		}
		defer tty.Close()
		fd := int(tty.Fd())
		state, err := term.GetState(fd)
		if err != nil {
			return "", fmt.Errorf("read password: %w", err)
		}
		fmt.Fprintf(tty, "Matrix password for %s: ", user)
		pw, err := readCtx(ctx, func() ([]byte, error) { return term.ReadPassword(fd) },
			func() { _ = term.Restore(fd, state) }) // ReadPassword would restore the echo only on return
		fmt.Fprintln(tty)
		if err != nil {
			return "", fmt.Errorf("read password: %w", err)
		}
		if s := strings.TrimRight(string(pw), "\r\n"); s != "" {
			return s, nil
		}
		return "", errors.New("empty password")
	}
}

// readCtx returns what read returns, or ctx's error once ctx ends; then it runs abort
// first and leaves read blocked behind (the process is about to exit).
func readCtx(ctx context.Context, read func() ([]byte, error), abort func()) ([]byte, error) {
	type result struct {
		b   []byte
		err error
	}
	ch := make(chan result, 1)
	go func() {
		b, err := read()
		ch <- result{b, err}
	}()
	select {
	case r := <-ch:
		return r.b, r.err
	case <-ctx.Done():
		abort()
		return nil, ctx.Err()
	}
}
