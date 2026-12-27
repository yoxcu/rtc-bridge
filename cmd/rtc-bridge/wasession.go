package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// openWhatsApp opens the session store at db and connects, pairing via a QR code on
// stdout first if the store holds no linked device yet, and announces presence. The
// caller disconnects (sess.WA.Disconnect).
func openWhatsApp(ctx context.Context, db string, log zerolog.Logger, waLevel zerolog.Level) (*wa.Session, error) {
	sess, err := openSession(ctx, db, log, waLevel)
	if err != nil {
		return nil, err
	}
	if err := connectWhatsApp(ctx, sess.WA, types.PresenceAvailable, log); err != nil {
		sess.WA.Disconnect()
		return nil, err
	}
	return sess, nil
}

// openSession opens or creates the session store at dbPath (sqlite) and attaches the
// call layer, without connecting. waLevel is the level for whatsmeow's own (chatty) logs.
func openSession(ctx context.Context, dbPath string, log zerolog.Logger, waLevel zerolog.Level) (*wa.Session, error) {
	cli, err := openClient(ctx, dbPath, log, waLevel)
	if err != nil {
		return nil, err
	}
	return wa.Attach(cli, log)
}

// openClient is openSession's whatsmeow client, without the call layer (wa-test -watch
// observes it with wa.Observe instead).
func openClient(ctx context.Context, dbPath string, log zerolog.Logger, waLevel zerolog.Level) (*whatsmeow.Client, error) {
	// Shown in the phone's "Linked devices" list; same shape as mautrix-whatsapp's
	// defaults (os_name, browser_name: unknown) so M5 looks no different. Read at
	// pairing time only.
	store.DeviceProps.Os = proto.String("rtc-bridge")
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_UNKNOWN.Enum()

	waLogger := log.With().Str("mod", "whatsmeow").Logger().Level(waLevel)
	container, err := sqlstore.New(ctx, "sqlite3",
		"file:"+dbPath+"?_foreign_keys=on&_busy_timeout=5000&_journal_mode=WAL",
		waLog.Zerolog(waLogger.With().Str("sub", "db").Logger()))
	if err != nil {
		return nil, fmt.Errorf("open session store %s: %w", dbPath, err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		return nil, fmt.Errorf("load device: %w", err)
	}
	return whatsmeow.NewClient(device, waLog.Zerolog(waLogger)), nil
}

// pushNameWait bounds how long connectWhatsApp waits for the account's push name
// before it gives up on presence (after a pairing it comes with the first app state sync).
const pushNameWait = 60 * time.Second

// connectWhatsApp logs in, pairing first via a QR code on stdout if the store holds no
// linked device yet, waits until the session is authenticated and sends presence ("" =
// none). The server delivers call signalling to an available device; whether it does
// to an unavailable one is what wa-test -presence finds out (m5-plan S1). Presence
// carries the account's push name, so as mautrix-whatsapp it is sent only once WhatsApp
// sent that name (at most pushNameWait, else skipped); it never makes one up.
func connectWhatsApp(ctx context.Context, cli *whatsmeow.Client, presence types.Presence, log zerolog.Logger) error {
	ready := make(chan error, 1)
	report := func(err error) {
		select { // never block whatsmeow's dispatcher; the first outcome wins
		case ready <- err:
		default:
		}
	}
	names := make(chan string, 1)
	hid := cli.AddEventHandler(func(evt any) {
		if name := pushName(evt, cli.Store); name != "" {
			select { // any one name will do
			case names <- name:
			default:
			}
		}
		switch e := evt.(type) {
		case *events.Connected:
			report(nil)
		case *events.LoggedOut:
			report(fmt.Errorf("logged out by WhatsApp (reason %v); delete the session DB and pair again", e.Reason))
		case *events.TemporaryBan:
			report(fmt.Errorf("WhatsApp temporary ban: %s", e))
		case *events.ConnectFailure:
			report(fmt.Errorf("connect failure: %v %s", e.Reason, e.Message))
		}
	})
	defer cli.RemoveEventHandler(hid)

	if cli.Store.ID == nil {
		log.Info().Msg("not paired yet: on the phone with the throwaway SIM open WhatsApp → Settings → " +
			"Linked devices → Link a device, and scan the QR code below")
		qr, err := cli.GetQRChannel(ctx)
		if err != nil {
			return fmt.Errorf("qr channel: %w", err)
		}
		if err := cli.Connect(); err != nil {
			return fmt.Errorf("connect: %w", err)
		}
		for item := range qr {
			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				probe.ShowQR(item.Code, item.Timeout, log)
			case whatsmeow.QRChannelSuccess.Event:
				log.Info().Msg("pairing succeeded")
			case whatsmeow.QRChannelEventPasskeyRequest, whatsmeow.QRChannelEventPasskeyResponse:
				return errors.New("this account wants passkey confirmation for linking, which a headless " +
					"device cannot do; remove the passkey in WhatsApp (Settings → Account → Passkeys) and retry")
			case whatsmeow.QRChannelEventError:
				return fmt.Errorf("pairing failed: %w", item.Error)
			default:
				return fmt.Errorf("pairing ended: %s", item.Event)
			}
		}
	} else if err := cli.Connect(); err != nil {
		return fmt.Errorf("connect: %w", err)
	}

	// After pairing the server forces a reconnect (515); events.Connected only fires
	// once the reconnected session is authenticated.
	select {
	case err := <-ready:
		if err != nil {
			return err
		}
	case <-time.After(60 * time.Second):
		return errors.New("not connected after 60 s")
	case <-ctx.Done():
		return ctx.Err()
	}
	if presence != "" {
		switch name, err := awaitPushName(ctx, names, pushNameWait); {
		case err != nil:
			return err
		case name == "":
			log.Warn().Str("presence", string(presence)).Dur("waited", pushNameWait).
				Msg("WhatsApp sent no push name: not sending presence; incoming calls may not reach this device")
			presence = ""
		default:
			if err := cli.SendPresence(ctx, presence); err != nil {
				log.Warn().Err(err).Str("presence", string(presence)).
					Msg("send presence failed; incoming calls may not reach this device")
			}
		}
	}
	log.Info().Str("jid", cli.Store.GetJID().String()).Str("lid", cli.Store.GetLID().String()).
		Str("presence", cmp.Or(string(presence), "none")).Msg("connected to WhatsApp")
	return nil
}

// pushName is the account's push name if evt tells it, as mautrix-whatsapp reads it: at
// connect if the store has one, from a push name change, and after the critical_block
// full sync, which sets the store's name without an events.PushNameSetting (whatsmeow
// emits none on a full sync). "" otherwise. It runs on whatsmeow's dispatcher, after
// whatsmeow wrote st.PushName.
func pushName(evt any, st *store.Device) string {
	switch e := evt.(type) {
	case *events.PushNameSetting:
		return e.Action.GetName()
	case *events.Connected:
		return st.PushName
	case *events.AppStateSyncComplete:
		if e.Name == appstate.WAPatchCriticalBlock {
			return st.PushName
		}
	}
	return ""
}

// awaitPushName is the first push name from names within wait, or "" if none came; an
// error only if ctx ends first.
func awaitPushName(ctx context.Context, names <-chan string, wait time.Duration) (string, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case name := <-names:
		return name, nil
	case <-timer.C:
		return "", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// parsePresence reads wa-test's -presence: "available" (as run), "unavailable", or
// "none" (send nothing), returned as "".
func parsePresence(s string) (types.Presence, error) {
	switch p := types.Presence(s); p {
	case types.PresenceAvailable, types.PresenceUnavailable:
		return p, nil
	case "none":
		return "", nil
	}
	return "", fmt.Errorf("%q is not available, unavailable or none", s)
}
