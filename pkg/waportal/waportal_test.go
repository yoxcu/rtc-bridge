package waportal

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

const number = "4917300000001"

var (
	lid    = types.NewJID("100000000000001", types.HiddenUserServer)
	pn     = types.NewJID(number, types.DefaultUserServer)
	mapped = types.NewJID("4917300000002", types.DefaultUserServer) // lid's number in mem
	group  = types.NewJID(number+"-1600000000", types.GroupServer)
)

func device(jid types.JID, n uint16) types.JID { jid.Device = n; return jid }

// mem is a store that maps lid to mapped.
type mem struct{ store.NoopStore }

func (mem) GetLIDForPN(_ context.Context, j types.JID) (types.JID, error) {
	if j.User == mapped.User {
		return device(lid, j.Device), nil
	}
	return types.EmptyJID, nil
}

func (mem) GetPNForLID(_ context.Context, j types.JID) (types.JID, error) {
	if j.User == lid.User {
		return device(mapped, j.Device), nil
	}
	return types.EmptyJID, nil
}

func newSession() session {
	m := &mem{}
	cli := whatsmeow.NewClient(&store.Device{LIDs: m, Contacts: m}, nil)
	return session{wa.Observe(cli, zerolog.Nop())}
}

// A peer names its JID without loss: a dial must reach the very device or account the
// offer or the portal named.
func TestPeerRoundTrip(t *testing.T) {
	for _, jid := range []types.JID{
		lid, pn, group, device(lid, 7), device(pn, 65535),
		types.NewADJID(number, 1, 2), types.NewADJID(number, 1, 0),
		{User: number, Device: 99, Server: types.HostedServer},
		{User: lid.User, Device: 99, Server: types.HostedLIDServer},
		types.NewJID("120363000000000001", types.GroupServer),
	} {
		if got, err := parse(jid.String()); err != nil || got != jid {
			t.Errorf("%#v as a peer reads back as %#v, %v", jid, got, err)
		}
	}
	all := []types.JID{lid, device(pn, 3)}
	if got, err := parseAll([]string{all[0].String(), all[1].String()}); err != nil || !slices.Equal(got, all) {
		t.Errorf("parseAll = %v, %v", got, err)
	}
}

// The logs name a peer by wa's rule (wa.Session.LogJID), without its device and never by
// a number; the notices by its label.
func TestSessionNames(t *testing.T) {
	s := newSession()
	for _, tc := range []struct{ name, peer, log, label string }{
		{"LID device", device(lid, 3).String(), lid.String(), "+" + mapped.User},
		{"number with a LID", device(mapped, 3).String(), lid.String(), "+" + mapped.User},
		{"number without a LID", device(pn, 3).String(), "pn-" + logid.Hash(number) + "@s.whatsapp.net", "+" + number},
		{"old-style group", group.String(),
			"pn-" + logid.Hash(number) + "-pn-" + logid.Hash("1600000000") + "@g.us", "an unknown caller"},
		{"no JID", number + ".x@lid", "pn-" + logid.Hash(number) + ".x@lid", "an unknown caller"},
	} {
		if got := s.LogPeer(t.Context(), tc.peer); got != tc.log {
			t.Errorf("%s: LogPeer %q, want %q", tc.name, got, tc.log)
		}
		if got := s.Label(t.Context(), tc.peer); got != tc.label {
			t.Errorf("%s: Label %q, want %q", tc.name, got, tc.label)
		}
	}
}

// A peer that is no JID is refused before WhatsApp is asked, with an error a notice may
// show, and as a nil leg.
func TestSessionBadPeer(t *testing.T) {
	s, ctx, bad, log := newSession(), t.Context(), number+"."+number+"x@lid", zerolog.Nop()
	leg, err := s.Dial(ctx, bad, false, nil, log)
	gleg, gerr := s.DialGroup(ctx, bad, nil, false, log)
	mleg, merr := s.DialGroup(ctx, group.String(), []string{lid.String(), bad}, false, log)
	_, terr := s.GroupCallTargets(ctx, bad)
	if leg != nil || gleg != nil || mleg != nil {
		t.Error("a leg to no JID")
	}
	for i, err := range []error{err, gerr, merr, terr} {
		if err == nil || strings.Contains(err.Error(), number) || errors.Unwrap(err) == nil {
			t.Errorf("error %d: %v, want a masked one", i, err)
		}
	}
}

// IsGroupCall is wa's rule on peers.
func TestIsGroupCall(t *testing.T) {
	s := session{}
	for _, tc := range []struct {
		targets []string
		want    bool
	}{
		{nil, true}, {[]string{lid.String()}, false}, {[]string{lid.String(), pn.String()}, true},
		{[]string{"a.b.c@lid"}, true},
	} {
		if got := s.IsGroupCall(tc.targets); got != tc.want {
			t.Errorf("IsGroupCall(%q) = %v", tc.targets, got)
		}
	}
	if n := s.MaxGroupTargets(); n != 31 {
		t.Errorf("MaxGroupTargets = %d; the config's comment says 31", n)
	}
}

// What the running bridges' rooms, databases and sessions hold: never change it.
func TestNetwork(t *testing.T) {
	want := portal.Network{Network: bridge.Network{Name: "WhatsApp", Codec: media.H264},
		GhostDevice: "WAVOICE", BotDevice: "WABOT", KVPrefix: "wa_rtc_calls", Groups: true}
	if Network != want {
		t.Errorf("Network = %+v, want %+v", Network, want)
	}
}

func TestAttachNilHub(t *testing.T) {
	if err := Attach(nil, "k", "login", "@alice:hs", nil); err != nil {
		t.Error(err)
	}
}
