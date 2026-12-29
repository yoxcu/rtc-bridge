// Package waportal is WhatsApp's half of pkg/portal: it attaches a login's WhatsApp client
// to the hub. pkg/portal itself reaches no WhatsApp code, so that a bridge of another
// network can use it (sg5: a mautrix-signal fork must not compile whatsmeow or meowcaller).
//
// A peer (portal.Room.Peer, portal.Offer.Peer, a group call's person) is a JID's String,
// which types.ParseJID reads back unchanged.
package waportal

import (
	"context"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// Network is WhatsApp as the hub sees it.
var Network = portal.Network{
	Network:     bridge.Network{Name: "WhatsApp", Codec: media.H264},
	GhostDevice: "WAVOICE",
	BotDevice:   "WABOT",
	KVPrefix:    "wa_rtc_calls",
	Groups:      true,
}

// Attach attaches the call layer to the new WhatsApp client of lk, a login of owner, which must not be
// connected yet (portal.Hub.Attach). key identifies this generation for Hub.Detach (the
// glue passes its *WhatsAppClient). Call it before mautrix-whatsapp registers its event
// handler, so meowcaller sees every call stanza. A nil h (calls disabled) does nothing.
func Attach(h *portal.Hub, key any, lk portal.LoginKey, owner id.UserID, cli *whatsmeow.Client) error {
	if h == nil {
		return nil
	}
	log := h.LoginLog(lk)
	s, err := wa.Attach(cli, log)
	if err != nil {
		return err
	}
	attach(h, key, lk, owner, s)
	log.Info().Msg("meowcaller attached")
	return nil
}

// attach attaches s to h and hands its incoming calls and its reminders over.
func attach(h *portal.Hub, key any, lk portal.LoginKey, owner id.UserID, s *wa.Session) *portal.Login {
	l := h.Attach(key, lk, owner, session{s})
	s.OnIncomingCall(func(o wa.Offer) { h.Offer(context.Background(), l, offer(s, o)) })
	s.OnReminder(func(callID string, group types.JID, joinable bool) { h.Reminded(l, callID, group.String(), joinable) })
	return l
}

// offer is o, of s, for the hub: a group call rings in its group (D76).
func offer(s *wa.Session, o wa.Offer) portal.Offer {
	return portal.Offer{CallID: o.Call.ID(), Peer: o.Chat().String(), Video: o.Call.IsVideo(), At: o.At,
		NewLeg: func(log zerolog.Logger) bridge.InboundLeg { return s.NewLeg(o.Call, wa.DefaultRing, log) }}
}

// session is a *wa.Session as a portal.Session.
type session struct{ s *wa.Session }

var (
	_ portal.GroupSession = session{}
	_ portal.LocalEnder   = (*wa.Leg)(nil) // a group call we stop ringing for may be offered again (D76)
	_ portal.MemberRinger = (*wa.Leg)(nil) // D78
)

func (w session) Connected() bool { return w.s.WA.IsConnected() && w.s.WA.IsLoggedIn() }

// Dial never calls offering: mautrix-whatsapp posts no notice for a call placed here.
func (w session) Dial(ctx context.Context, peer string, video bool, _ func(string), log zerolog.Logger) (
	bridge.OutboundLeg, error) {
	jid, err := parse(peer)
	if err != nil {
		return nil, err
	}
	leg, err := w.s.Dial(ctx, jid, video, log)
	if err != nil {
		return nil, err // not leg: a typed nil would read as a leg
	}
	return leg, nil
}

func (w session) GroupCallTargets(ctx context.Context, group string) ([]string, error) {
	jid, err := parse(group)
	if err != nil {
		return nil, err
	}
	targets, err := w.s.GroupCallTargets(ctx, jid)
	if err != nil {
		return nil, err
	}
	peers := make([]string, len(targets))
	for i, t := range targets {
		peers[i] = t.String()
	}
	return peers, nil
}

func (w session) DialGroup(ctx context.Context, group string, targets []string, video bool,
	log zerolog.Logger) (bridge.OutboundLeg, error) {
	jid, err := parse(group)
	if err != nil {
		return nil, err
	}
	members, err := parseAll(targets)
	if err != nil {
		return nil, err
	}
	leg, err := w.s.DialGroup(ctx, jid, members, video, log)
	if err != nil {
		return nil, err // as Dial's
	}
	return leg, nil
}

func (w session) GroupCallOver(ctx context.Context, group string) <-chan struct{} {
	jid, err := parse(group)
	if err != nil {
		return nil
	}
	return w.s.GroupCallOver(ctx, jid)
}

// IsGroupCall is wa.IsGroupCall. Targets that are no JIDs count as a group call, the
// stricter answer; DialGroup refuses them.
func (session) IsGroupCall(targets []string) bool {
	members, err := parseAll(targets)
	return err != nil || wa.IsGroupCall(members)
}

func (session) MaxGroupTargets() int { return meowcaller.MaxGroupCallTargets }

func (w session) Label(ctx context.Context, peer string) string {
	jid, err := parse(peer)
	if err != nil {
		jid = types.EmptyJID // an unknown caller
	}
	return w.s.Label(ctx, jid, "")
}

// LogPeer names the contact (the account, not the device) as wa.Session.LogJID does.
func (w session) LogPeer(ctx context.Context, peer string) string {
	jid, err := parse(peer)
	if err != nil {
		return logid.Mask(peer)
	}
	return w.s.LogJID(ctx, jid.ToNonAD())
}

// parse is the JID peer names. Its error may reach a notice, so it is masked.
func parse(peer string) (types.JID, error) {
	jid, err := types.ParseJID(peer)
	return jid, wa.MaskError(err)
}

func parseAll(peers []string) ([]types.JID, error) {
	jids := make([]types.JID, len(peers))
	for i, p := range peers {
		var err error
		if jids[i], err = parse(p); err != nil {
			return nil, err
		}
	}
	return jids, nil
}
