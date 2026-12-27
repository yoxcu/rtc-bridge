package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// The standalone bridge names its linked device itself (wa.Attach no longer does) and
// opens an unpaired store without connecting.
func TestOpenSession(t *testing.T) {
	saved := proto.Clone(store.DeviceProps).(*waCompanionReg.DeviceProps)
	t.Cleanup(func() { store.DeviceProps = saved })
	sess, err := openSession(context.Background(), filepath.Join(t.TempDir(), "wa.db"), zerolog.Nop(), zerolog.Disabled)
	if err != nil {
		t.Fatal(err)
	}
	if store.DeviceProps.GetOs() != "rtc-bridge" || store.DeviceProps.GetPlatformType() != waCompanionReg.DeviceProps_UNKNOWN {
		t.Errorf("DeviceProps %v", store.DeviceProps)
	}
	if sess.WA.Store.ID != nil || sess.WA.IsConnected() || sess.Calls == nil {
		t.Errorf("paired %v, connected %v, calls %v", sess.WA.Store.ID, sess.WA.IsConnected(), sess.Calls)
	}
}

func TestParsePresence(t *testing.T) {
	for _, c := range []struct {
		flag string
		want types.Presence
		ok   bool
	}{
		{"available", types.PresenceAvailable, true},
		{"unavailable", types.PresenceUnavailable, true},
		{"none", "", true},
		{"", "", false},
		{"away", "", false},
	} {
		got, err := parsePresence(c.flag)
		if got != c.want || (err == nil) != c.ok {
			t.Errorf("%q: got %q, %v", c.flag, got, err)
		}
	}
}

// The push name comes from where mautrix-whatsapp takes it: a stored one at connect, a
// change, or the store after the critical_block full sync; nothing else names one.
func TestPushName(t *testing.T) {
	named, unnamed := &store.Device{PushName: "Mick"}, &store.Device{}
	change := &events.PushNameSetting{Action: &waSyncAction.PushNameSetting{Name: proto.String("New")}}
	for _, c := range []struct {
		name string
		evt  any
		st   *store.Device
		want string
	}{
		{"connected, stored", &events.Connected{}, named, "Mick"},
		{"connected, none stored", &events.Connected{}, unnamed, ""},
		{"push name change", change, unnamed, "New"},
		{"empty change", &events.PushNameSetting{}, named, ""},
		{"critical_block synced", &events.AppStateSyncComplete{Name: appstate.WAPatchCriticalBlock}, named, "Mick"},
		{"critical_block synced, no name", &events.AppStateSyncComplete{Name: appstate.WAPatchCriticalBlock}, unnamed, ""},
		{"other patch synced", &events.AppStateSyncComplete{Name: appstate.WAPatchRegular}, named, ""},
		{"other event", &events.OfflineSyncCompleted{}, named, ""},
	} {
		if got := pushName(c.evt, c.st); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

// Presence waits for the push name, a bounded time; without one it is skipped, never
// sent under a made-up name.
func TestAwaitPushName(t *testing.T) {
	ctx := context.Background()
	names := make(chan string, 1)
	names <- "Mick"
	if got, err := awaitPushName(ctx, names, time.Hour); got != "Mick" || err != nil {
		t.Errorf("name ready: %q, %v", got, err)
	}
	go func() { time.Sleep(10 * time.Millisecond); names <- "Late" }()
	if got, err := awaitPushName(ctx, names, time.Hour); got != "Late" || err != nil {
		t.Errorf("name later: %q, %v", got, err)
	}
	start := time.Now()
	if got, err := awaitPushName(ctx, make(chan string), 20*time.Millisecond); got != "" || err != nil {
		t.Errorf("no name: %q, %v", got, err)
	} else if d := time.Since(start); d < 20*time.Millisecond {
		t.Errorf("gave up after %s", d)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := awaitPushName(cctx, make(chan string), time.Hour); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}
