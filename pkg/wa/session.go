// Package wa is the WhatsApp side: the call layer attached to a whatsmeow client
// (Attach) and the call Leg around meowcaller. Who creates, pairs and connects the
// client stays outside: cmd/ for the standalone bridge, mautrix-whatsapp in the fork
// (§7b), so this package needs no store driver and sets no whatsmeow globals.
package wa

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// MaxOfferAge is how old an offer may be and still be answered. whatsmeow replays
// offers that arrived while we were offline; those calls are long over (design §0).
// meowcaller drops an offer that the server says it queued for 30 s; that the server always
// says so is not proven, so the offer's own time counts here.
const MaxOfferAge = 45 * time.Second

// labelTimeout bounds Label's store lookups.
const labelTimeout = 5 * time.Second

// Session is one linked WhatsApp device with meowcaller attached (Attach), or only
// watched (Observe: Calls is nil).
type Session struct {
	WA    *whatsmeow.Client
	Calls *meowcaller.Client
	dial  dialer // Calls, the seam of Dial, DialGroup and GroupCallTargets; nil after Observe
	log   zerolog.Logger
	// signalling is the level of the offer and accept lines; see SetSignallingLevel.
	signalling zerolog.Level
	reminded   func(callID string, group types.JID, joinable bool) // OnReminder's

	mu     sync.Mutex
	offers map[string]offered   // call ID → what its offer said, until OnIncomingCall consumes it
	calls  map[string]*incoming // incoming call ID → the call meowcaller surfaced, until it ends
	// running is each group's last call, until WhatsApp says that it ended (noteRunning).
	running map[types.JID]runningCall
	over    map[types.JID]chan struct{} // GroupCallOver's, by group; closed as its call leaves running
}

// offered is what admit needs of an offer and meowcaller does not say.
type offered struct {
	at time.Time
	// group is the group the stanza names, empty if none. Only a call with a roster is a
	// group call: a plain 1:1 offer may name a group too.
	group       types.JID
	lightweight bool // reportedly a voice chat, which rings nobody
	own         bool // our own account started the call, on another device
}

// Offer is an incoming call that OnIncomingCall admitted.
type Offer struct {
	Call *meowcaller.Call
	At   time.Time // when it was offered
	// Group is the WhatsApp group of a group call that someone else started (D76); empty
	// for a 1:1 call.
	Group types.JID
}

// Chat is where the call rings: its group, or the caller.
func (o Offer) Chat() types.JID {
	if !o.Group.IsEmpty() {
		return o.Group
	}
	return o.Call.Peer()
}

// incoming is a call meowcaller surfaced (OnIncomingCall), bridged or not: acceptedElsewhere
// ends it when another device of our account answers it.
type incoming struct {
	call *meowcaller.Call
	leg  *Leg // nil: not bridged (no leg wired by NewLeg)
}

// Attach attaches the call layer to cli, which must not be connected yet: meowcaller
// hooks whatsmeow's node handlers, which races the receive loop once it runs (and
// meowcaller only logs that). Attach registers its own event handler and then
// meowcaller's, so attach before registering handlers that may return false: whatsmeow
// stops dispatching an event at the first one that does. It does not touch
// store.DeviceProps; whoever pairs the device owns those globals. meowcaller names every
// JID in its log lines and errors by LogJID (m8-plan D56).
func Attach(cli *whatsmeow.Client, log zerolog.Logger) (*Session, error) {
	if cli.IsConnected() {
		return nil, errors.New("attach the call layer before connecting to WhatsApp")
	}
	// preHandle is registered before meowcaller's handler, so it runs first (whatsmeow
	// dispatches in registration order) and the timestamp is known when OnIncomingCall fires.
	s := newSession(cli, log, zerolog.DebugLevel)
	// zerolog evaluates a field whatever the level: LogJID returns at once for a LID and
	// reads the store only for a phone number.
	logJID := func(j types.JID) string { return s.LogJID(cli.BackgroundEventCtx, j) }
	s.Calls = meowcaller.NewClient(cli, meowcaller.WithLogger(log.With().Str("mod", "meowcaller").Logger()),
		meowcaller.WithJIDFormatter(logJID))
	s.dial = s.Calls
	return s, nil
}

// Observe is a Session that only watches (wa-test -watch, m8-plan S0c): preHandle logs
// every call stanza at Info, and no meowcaller client is attached, so the device sends
// nothing of its own for a call; whatsmeow still acks each stanza. Calls is nil, so
// OnIncomingCall and Dial are not for it. As with Attach, register it before handlers
// that may return false.
func Observe(cli *whatsmeow.Client, log zerolog.Logger) *Session {
	return newSession(cli, log, zerolog.InfoLevel)
}

// newSession is Attach's and Observe's Session, without meowcaller, its preHandle
// registered on cli; signalling is the level of the signalling lines.
func newSession(cli *whatsmeow.Client, log zerolog.Logger, signalling zerolog.Level) *Session {
	s := &Session{WA: cli, log: log, signalling: signalling, offers: make(map[string]offered),
		calls: make(map[string]*incoming), running: make(map[types.JID]runningCall),
		over: make(map[types.JID]chan struct{})}
	cli.AddEventHandler(s.preHandle)
	return s
}

// SetSignallingLevel sets the level of the lines for every offer and accept stanza, from
// any device, and for the stanzas meowcaller handles silently (Debug after Attach;
// wa-test shows them). Call it before connecting.
func (s *Session) SetSignallingLevel(level zerolog.Level) { s.signalling = level }

// preHandle runs before meowcaller for every event. It records each offer's offered and the
// caller's LID↔PN mapping, ends an incoming call that another device of our account
// answered (acceptedElsewhere), and logs the call stanzas meowcaller does not explain:
// which device accepted, rejected or ended a call, an offer's ended-shaped attributes and
// its group roster's counts, a group call's notice and its reminder, and the rest by kind. Devices and
// creators are named by LogJID, groups masked (m8-plan D56); never a roster's numbers.
func (s *Session) preHandle(evt any) {
	ctx := s.WA.BackgroundEventCtx
	switch e := evt.(type) {
	case *events.CallOffer:
		s.mu.Lock()
		for id, o := range s.offers { // offers meowcaller never surfaces (ended, repeated)
			if time.Since(o.at) > MaxOfferAge {
				delete(s.offers, id)
			}
		}
		own, _ := s.ownDevice(e.CallCreator)
		s.offers[e.CallID] = offered{at: e.Timestamp, group: groupOf(e.BasicCallMeta, e.Data),
			lightweight: nodeAttr(e.Data, "lightweight") == "1", own: own}
		s.mu.Unlock()
		if _, ok := groupInfo(e.Data); ok { // a plain 1:1 offer may name a group too
			s.noteOffered(e.BasicCallMeta, e.Data)
		}
		// whatsmeow does not persist the offer's caller_pn/caller_lid; without this a
		// stranger's number is usually unknown to Describe.
		s.WA.StoreLIDPNMapping(s.WA.BackgroundEventCtx, e.CallCreator, e.CallCreatorAlt)
		// An ended-shaped offer (another device answered or declined) carries these;
		// meowcaller logs it with its call ID only.
		ended, reason := nodeAttr(e.Data, "is_call_ended"), nodeAttr(e.Data, "terminate_reason")
		ev := s.callLine(ctx, s.log.WithLevel(s.signalling), e.BasicCallMeta, e.Data, true).
			Str("is_call_ended", ended).Str("terminate_reason", reason).
			Str("lightweight", nodeAttr(e.Data, "lightweight")) // offered.lightweight
		stanzaDetails(ev, e.Data).Msg("whatsapp call offer")
	case *events.CallOfferNotice:
		// A group call started (m8-plan D54, D56); mautrix-whatsapp posts its notice. The
		// reason is why this device got no offer: 427 is probably the account's gate.
		s.noteOffered(e.BasicCallMeta, e.Data)
		s.callLine(ctx, s.log.Info(), e.BasicCallMeta, e.Data, true).Str("media", e.Media).Str("type", e.Type).
			Str("reason", nodeAttr(e.Data, "reason")).Msg("whatsapp call notice")
	case *events.CallAccept:
		s.callLine(ctx, s.log.WithLevel(s.signalling), e.BasicCallMeta, e.Data, false).
			Msg("whatsapp call accepted by a device")
		s.acceptedElsewhere(e.CallID, e.From)
	// Diagnostics only: also for a call that meowcaller does not know, or no longer.
	case *events.CallReject:
		s.callLine(ctx, s.log.Info(), e.BasicCallMeta, e.Data, false).Str("reason", nodeAttr(e.Data, "reason")).
			Msg("whatsapp call rejected by a peer device")
	case *events.CallTerminate:
		if e.Reason == groupCallEnded {
			s.forgetRunning(e.CallID)
		}
		s.callLine(ctx, s.log.Info(), e.BasicCallMeta, e.Data, false).Str("reason", e.Reason).
			Msg("whatsapp call terminated by a peer device")
	// meowcaller handles these silently; with it attached, the group control stanzas
	// (group_update, enc_rekey, …) never reach whatsmeow's events.
	case *events.CallPreAccept:
		s.stanzaLine(ctx, "preaccept", e.BasicCallMeta, e.Data)
	case *events.CallTransport:
		s.stanzaLine(ctx, "transport", e.BasicCallMeta, e.Data)
	case *events.CallRelayLatency:
		s.stanzaLine(ctx, "relaylatency", e.BasicCallMeta, e.Data)
	case *events.UnknownCallEvent:
		kids := e.Node.GetChildren()
		if len(kids) != 1 {
			s.log.WithLevel(s.signalling).Str("from", s.LogJID(ctx, e.Node.AttrGetter().OptionalJIDOrEmpty("from"))).
				Int("children", len(kids)).Msg("whatsapp call stanza")
			return
		}
		child := &kids[0]
		ag, cag := e.Node.AttrGetter(), child.AttrGetter()
		meta := types.BasicCallMeta{From: ag.OptionalJIDOrEmpty("from"), Timestamp: ag.OptionalUnixTime("t"),
			CallCreator: cag.OptionalJIDOrEmpty("call-creator"), CallID: cag.OptionalString("call-id"),
			GroupJID: cag.OptionalJIDOrEmpty("group-jid")}
		if child.Tag == "reminder" {
			s.reminder(ctx, meta, e.Node, child)
			return
		}
		s.stanzaLine(ctx, child.Tag, meta, child)
	}
}

// OnReminder registers fn for a <reminder> about a running group call that our account is
// not in (D79), on whatsmeow's event goroutine: it must not block. joinable: DialGroup would
// go into that call (D90). Call it before connecting.
func (s *Session) OnReminder(fn func(callID string, group types.JID, joinable bool)) { s.reminded = fn }

// reminder handles the call stanza node's <reminder> child, probably a member's wave (D79).
// What it means and who sent it is not proven, so its line shows the shape of the whole stanza.
// A stanza without a group is matched with the call's last offer. One that names the call's
// creator is also a hint of the running call (noteOffered), but for a voice chat; the sender
// need not be the creator, so without one it is none.
func (s *Session) reminder(ctx context.Context, m types.BasicCallMeta, node, child *waBinary.Node) {
	s.mu.Lock()
	of := s.offers[m.CallID]
	s.mu.Unlock()
	if groupOf(m, child).IsEmpty() {
		m.GroupJID = of.group
	}
	self := ""
	if info, ok := groupInfo(child); ok {
		for _, u := range info.GetChildrenByTag("user") {
			if own, _ := s.ownDevice(u.AttrGetter().OptionalJIDOrEmpty("jid")); own {
				self = u.AttrGetter().OptionalString("state")
			}
		}
	}
	var age time.Duration
	if !m.Timestamp.IsZero() {
		age = time.Since(m.Timestamp)
	}
	ignored, group := "", groupOf(m, child)
	switch {
	case m.CallID == "" || group.IsEmpty():
		ignored = "it names no call of a group"
	case self == "connected":
		ignored = "our account is in the call"
	case age > MaxOfferAge:
		ignored = "stale (replayed after being offline)"
	}
	ev := s.callLine(ctx, s.log.Info(), m, child, true).Float64("age_s", age.Seconds()).Str("self", self).
		Str("ignored", ignored).Str("stanza", s.shape(ctx, node))
	stanzaDetails(ev, child).Msg("whatsapp call reminder")
	if ignored != "" {
		return
	}
	if !m.CallCreator.IsEmpty() && !of.lightweight {
		s.noteOffered(m, child)
	}
	if s.reminded != nil {
		s.reminded(m.CallID, group, s.runningIn(group).callID == m.CallID)
	}
}

// plainAttrs are the attributes whose value shape shows: a word or number of the protocol.
var plainAttrs = []string{"action", "connected-limit", "count", "joinable", "kind", "media", "reason", "state",
	"transaction-id", "type"}

// shape is n's tags and attributes, without a roster's users or any content: a JID by LogJID, one
// of plainAttrs through MaskText, of any other value (it may be a name) only that it is there.
func (s *Session) shape(ctx context.Context, n *waBinary.Node) string {
	parts := make([]string, 0, len(n.Attrs))
	for name, v := range n.Attrs {
		switch v := v.(type) {
		case types.JID:
			name += "=" + s.LogJID(ctx, v)
		case string:
			if slices.Contains(plainAttrs, name) {
				name += "=" + MaskText(v)
			}
		}
		parts = append(parts, name)
	}
	slices.Sort(parts)
	kids := n.GetChildren()
	for i := range kids {
		if kids[i].Tag != "user" {
			parts = append(parts, s.shape(ctx, &kids[i]))
		}
	}
	return "<" + strings.Join(append([]string{n.Tag}, parts...), " ") + ">"
}

// callLine adds what every call stanza line names: the call ID, the sending device and,
// if creator, the call's creator by LogJID, and the group masked, when it names one.
func (s *Session) callLine(ctx context.Context, ev *zerolog.Event, m types.BasicCallMeta, data *waBinary.Node, creator bool) *zerolog.Event {
	ev = ev.Str("call_id", m.CallID).Str("from", s.LogJID(ctx, m.From))
	if creator {
		ev = ev.Str("creator", s.LogJID(ctx, m.CallCreator))
	}
	if group := groupOf(m, data); !group.IsEmpty() {
		ev = ev.Str("group", s.LogJID(ctx, group))
	}
	return ev
}

// stanzaLine logs a call stanza of kind (its tag) that preHandle has no own line for.
func (s *Session) stanzaLine(ctx context.Context, kind string, m types.BasicCallMeta, data *waBinary.Node) {
	ev := s.callLine(ctx, s.log.WithLevel(s.signalling), m, data, true).Str("kind", kind)
	stanzaDetails(ev, data).Msg("whatsapp call stanza")
}

// stanzaDetails adds what a group call's stanza carries, as counts and flags only:
// whether it has a call key (<enc>), a <relay> and a <video> (a video call, as
// meowcaller reads an offer), and its <group_info> roster: media, users, devices, users
// by state, joinable. Never the roster's JIDs or user_pn (m8-plan D56).
func stanzaDetails(ev *zerolog.Event, data *waBinary.Node) *zerolog.Event {
	if data == nil {
		return ev
	}
	_, enc := data.GetOptionalChildByTag("enc")
	_, relay := data.GetOptionalChildByTag("relay")
	ev = ev.Bool("enc", enc).Bool("relay", relay).Bool("video", signaling.OfferHasVideo(data))
	info, ok := groupInfo(data)
	ev = ev.Bool("group_info", ok)
	if !ok {
		return ev
	}
	users, devices, states := 0, 0, map[string]int{}
	for _, u := range info.GetChildrenByTag("user") {
		users++
		devices += len(u.GetChildrenByTag("device"))
		states[u.AttrGetter().OptionalString("state")]++
	}
	joinable := nodeAttr(data, "joinable") == "1" || info.AttrGetter().OptionalString("joinable") == "1"
	return ev.Str("media", info.AttrGetter().OptionalString("media")).Int("users", users).Int("devices", devices).
		Str("states", countsText(states)).Bool("joinable", joinable)
}

// countsText is a roster's members by state as the lines write them, sorted by state:
// "connected:1,invited:2"; a member without one counts as "none".
func countsText(states map[string]int) string {
	byName := map[string]int{}
	for k, n := range states {
		byName[cmp.Or(k, "none")] += n
	}
	keys := make([]string, 0, len(byName))
	for k := range byName {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s:%d", k, byName[k])
	}
	return strings.Join(parts, ",")
}

// groupInfo is data's <group_info> child, the roster of a group call's offer or update.
func groupInfo(data *waBinary.Node) (waBinary.Node, bool) {
	if data == nil {
		return waBinary.Node{}, false
	}
	return data.GetOptionalChildByTag("group_info")
}

// groupOf is the group a call stanza names, itself or in its <group_info>; empty if none.
func groupOf(m types.BasicCallMeta, data *waBinary.Node) types.JID {
	if info, ok := groupInfo(data); ok && m.GroupJID.IsEmpty() {
		return info.AttrGetter().OptionalJIDOrEmpty("group-jid")
	}
	return m.GroupJID
}

// acceptedElsewhere ends the incoming call callID locally when from, an accept's sender,
// is another device of our own account (m5-plan R1). Seen on the test server (2026-11-04): your
// phone's answer of a call ringing here reaches this companion as that accept only, from
// <your LID>@lid (device 0); no terminate and no ended-shaped offer follow, and meowcaller
// ignores accepts of incoming calls, so the call would ring on in
// Matrix, a later join would answer a call long over, and meowcaller's state for it (a
// media session it may have started while ringing, its relaylatency answers) would stay.
//
// A bridged call ends as bridge.AnsweredElsewhere (Leg.EndLocally); a call nobody
// bridged (no portal, calls off, busy, stale, ...) only has its meowcaller state dropped.
// Nothing is sent to WhatsApp (meowcaller's Call.EndLocally): a terminate or reject from this
// device could end the call on the phone. Once Answer sent our own <accept> the call is
// answered here and kept (an Info line says so). An accept from the caller, or from this
// device, changes nothing.
//
// An own device's reject is left to meowcaller: a group call that rings here ends, a 1:1
// call at the terminate that its caller then sends, as a companion's automatic reject
// (meowcaller #25) looks like your decline.
func (s *Session) acceptedElsewhere(callID string, from types.JID) {
	if !s.ownOtherDevice(from) {
		return
	}
	s.mu.Lock()
	in := s.calls[callID]
	s.mu.Unlock()
	if in == nil {
		return
	}
	var ended, over bool
	if in.leg != nil {
		ended = in.leg.EndLocally(bridge.AnsweredElsewhere)
		over = closed(in.leg.Done())
	} else {
		ended = in.call.EndLocally(bridge.AnsweredElsewhere)
		over = in.call.State() == meowcaller.CallPhaseEnded
	}
	log := s.log.Info().Str("call_id", callID).Str("from", s.LogJID(s.WA.BackgroundEventCtx, from)).
		Bool("bridged", in.leg != nil)
	switch {
	case ended:
		log.Msg("whatsapp call answered on another device of this account: ended here, nothing sent")
	case !over:
		log.Msg("whatsapp call accepted on another device of this account after our accept: kept")
	}
}

// ownOtherDevice reports whether jid is a device of our own account, by its LID or its
// phone-number JID, other than this one.
func (s *Session) ownOtherDevice(jid types.JID) bool {
	own, this := s.ownDevice(jid)
	return own && !this
}

// ownDevice reports whether jid is our own account, by its LID or its phone-number JID, and
// whether it is this device of it.
func (s *Session) ownDevice(jid types.JID) (own, this bool) {
	for _, us := range []types.JID{s.WA.Store.GetLID(), s.WA.Store.GetJID()} {
		if !us.IsEmpty() && jid.User == us.User && jid.Server == us.Server {
			return true, jid.Device == us.Device
		}
	}
	return false, false
}

// NewLeg wires an incoming call (from OnIncomingCall's fn, before anything answers it)
// as a Leg, which the session ends if another device of our account answers the call
// before we do (acceptedElsewhere, or a group call's roster). A call with a roster is a
// group call's Leg (setGroup).
func (s *Session) NewLeg(call *meowcaller.Call, rx RingConfig, log zerolog.Logger) *Leg {
	_, group := call.GroupState()
	// The setup comes before the callbacks: the roster's replay can end the leg already.
	return wireLeg(call, rx, log, func(l *Leg) {
		l.incoming, l.ownOther = true, s.ownOtherDevice
		if group {
			l.setGroup(func(j types.JID) types.JID { return s.LID(s.WA.BackgroundEventCtx, j) })
		}
		in := &incoming{call: call, leg: l}
		l.onDone = func() { s.forget(call.ID(), in) } // wireLeg replaces track's OnEnd
		s.mu.Lock()
		s.calls[call.ID()] = in
		s.mu.Unlock()
	})
}

// OnIncomingCall registers the handler for the calls admit lets through. Every offer
// meowcaller surfaced is tracked until it ends (acceptedElsewhere). fn runs on whatsmeow's
// event goroutine (under its handler lock), after meowcaller's preaccept: it must not
// block or call AddEventHandler (design §5). whatsmeow handles one stanza at a time, so a
// NewLeg in fn runs before an accept of the call is handled.
//
// A group call that fn did not wire (NewLeg) is dropped from meowcaller, without a word to
// WhatsApp: WhatsApp may offer it again, and that offer is to come here again. A 1:1 call
// stays known there until it ends (D7).
func (s *Session) OnIncomingCall(fn func(Offer)) {
	s.Calls.OnIncomingCall(func(call *meowcaller.Call) {
		in := s.track(call)
		_, group := call.GroupState()
		if o, ok := s.admit(call.ID(), s.LogJID(s.WA.BackgroundEventCtx, call.Peer().ToNonAD()), group); ok {
			o.Call = call
			fn(o)
		}
		s.mu.Lock()
		unwired := s.calls[call.ID()] == in
		s.mu.Unlock()
		if group && unwired {
			call.EndLocally("not bridged")
		}
	})
}

// track records a call meowcaller surfaced until meowcaller ends it (or, once NewLeg wired
// it, until its leg is done).
func (s *Session) track(call *meowcaller.Call) *incoming {
	in := &incoming{call: call}
	s.mu.Lock()
	s.calls[call.ID()] = in
	s.mu.Unlock()
	call.OnEnd(func(string) { s.forget(call.ID(), in) })
	return in
}

// forget drops in, the record of callID, unless a newer one replaced it.
func (s *Session) forget(callID string, in *incoming) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls[callID] == in {
		delete(s.calls, callID)
	}
}

// admit is OnIncomingCall's filter for an offer meowcaller surfaced: it consumes what
// preHandle kept of it. A stale offer, replayed after we were offline, is refused; so is a
// group call (group: it has a roster) that cannot ring in a group's room: a voice chat, a
// call without a group ID, one our own account started. peer is the caller by LogJID, for
// the log. The Offer lacks its Call.
func (s *Session) admit(callID, peer string, group bool) (o Offer, ok bool) {
	s.mu.Lock()
	of, known := s.offers[callID]
	delete(s.offers, callID)
	s.mu.Unlock()
	log := s.log.With().Str("call_id", callID).Str("peer", peer).Logger()
	if !known {
		log.Warn().Msg("offer timestamp unknown; treating call as fresh")
		of.at = time.Now()
	}
	if age := time.Since(of.at); age > MaxOfferAge {
		log.Info().Float64("age_s", age.Seconds()).Msg("ignoring stale call offer (replayed after being offline)")
		return o, false
	}
	o.At = of.at
	if !group {
		return o, true
	}
	why := ""
	switch {
	case of.own:
		why = "your own account started it on another device"
	case of.lightweight:
		why = "a voice chat (lightweight), which rings nobody"
	case of.group.IsEmpty():
		why = "it names no group"
	default:
		o.Group = of.group
		return o, true
	}
	log.Info().Str("why", why).Msg("ignoring group call offer")
	return o, false
}

// ErrNotOnWhatsApp is Resolve's error for a number without a WhatsApp account.
var ErrNotOnWhatsApp = errors.New("not on WhatsApp")

// Resolve looks up the WhatsApp account of number ("+<digits>", E.164) with a usync
// query. The JID is a LID or a phone-number JID; whatsmeow stores the mapping between
// the two, so Dial and Describe need no further query. A number without an account
// gives an error wrapping ErrNotOnWhatsApp that reads "+49… is not on WhatsApp".
func (s *Session) Resolve(ctx context.Context, number string) (types.JID, error) {
	resp, err := s.WA.IsOnWhatsApp(ctx, []string{number}) // with the "+", as its doc wants
	if err != nil {
		return types.EmptyJID, fmt.Errorf("look up %s: %w", number, err)
	}
	return resolved(number, resp)
}

// resolved picks the account from IsOnWhatsApp's answer for a single number (as
// mautrix-whatsapp does).
func resolved(number string, resp []types.IsOnWhatsAppResponse) (types.JID, error) {
	switch {
	case len(resp) == 0:
		return types.EmptyJID, fmt.Errorf("look up %s: empty response", number)
	case !resp[0].IsIn:
		return types.EmptyJID, fmt.Errorf("%s is %w", number, ErrNotOnWhatsApp)
	}
	return resp[0].JID, nil
}

// Dial places a 1:1 call to jid (a LID or a phone-number JID, as from Resolve), a video
// call if video, and wires it as a Leg; it returns once the offer is sent. Leg.Accepted
// is closed when the callee accepts, Done when the call ends unanswered (rejected, the
// callee's terminate, refused by the server). meowcaller starts media at the offer ack,
// while it still rings: the leg's source is pulled (silence until Play) from then on.
// Dial fails if any one of the callee's devices cannot be keyed. meowcaller's error is
// wrapped in the masking error (m8-plan D56): its text names no number or group.
func (s *Session) Dial(ctx context.Context, jid types.JID, video bool, log zerolog.Logger) (*Leg, error) {
	return s.place(ctx, jid, video, nil, log)
}

// place is Dial, and DialGroup's 1:1 call, whose Leg setup makes a group's (wireLeg).
func (s *Session) place(ctx context.Context, jid types.JID, video bool, setup func(*Leg), log zerolog.Logger) (*Leg, error) {
	call, err := s.dial.CallWithOptions(ctx, jid.String(), meowcaller.CallOptions{Video: video})
	if err != nil {
		return nil, MaskError(fmt.Errorf("place call: %w", err))
	}
	leg, err := wired(call, setup, log)
	if err != nil {
		return nil, fmt.Errorf("place call: %w", err)
	}
	return leg, nil
}

// wired is the Leg of a call we placed (setup as in wireLeg), or an error if WhatsApp
// ended it already.
func wired(call *meowcaller.Call, setup func(*Leg), log zerolog.Logger) (*Leg, error) {
	// meowcaller cannot take callbacks before the call starts, and OnEnd does not replay:
	// an error ack between Call returning and the wiring ends the call unseen.
	leg := wireLeg(call, DefaultRing, log.With().Str("call_id", call.ID()).Logger(), setup)
	if call.State() == meowcaller.CallPhaseEnded {
		return nil, errors.New("WhatsApp ended the call at once (probably refused the offer; reason lost)")
	}
	return leg, nil
}

// nodeAttr is an optional attribute of a call stanza's child, which whatsmeow does not
// parse (a reject's reason, an offer's is_call_ended); "" if absent.
func nodeAttr(data *waBinary.Node, name string) string {
	if data == nil {
		return ""
	}
	return data.AttrGetter().OptionalString(name)
}

// LID is the account jid names, by its LID and without its device (m5-plan §10): jid
// itself unless it is a phone-number JID (also a hosted device's, @hosted), whose LID is
// looked up in the store; the empty JID if none is known. Any other JID, a group's too,
// is kept as it is: LID is for comparing accounts (wa-test's -from); a line names a JID
// by LogJID.
func (s *Session) LID(ctx context.Context, jid types.JID) types.JID {
	jid = jid.ToNonAD()
	if !phoneNumberJID(jid) {
		return jid
	}
	// The store maps the account's phone-number JID, also for a hosted device.
	jid.Server = types.DefaultUserServer
	lid, err := s.WA.Store.LIDs.GetLIDForPN(ctx, jid) // empty + nil error = unknown
	if err != nil {
		s.log.Debug().Err(err).Msg("LID lookup for a phone-number JID failed")
		return types.EmptyJID
	}
	return lid
}

// callServer is the server of a call's own JID, <call ID>@call (the from of meowcaller's
// group stanzas).
const callServer = "call"

// LogJID is jid (a device, a user, a group) as the logs name it, never by a number
// (m5-plan §10, m8-plan D56): MaskJID with the LID the store maps a phone-number JID to
// (the one store read; none for any other JID). It is the one rule for every line that
// names a JID.
func (s *Session) LogJID(ctx context.Context, jid types.JID) string {
	var lid types.JID
	if phoneNumberJID(jid) {
		lid = s.LID(ctx, jid)
	}
	return MaskJID(jid, lid)
}

// MaskJID is LogJID's rule without the store: lid is the LID jid's number maps to, empty
// when none is known (read only for a phone-number JID). A LID (@lid, @hosted.lid) and a
// call's own JID are kept. A phone-number JID (phoneNumberJID) becomes lid, with jid's
// device, or, with lid empty, the number's logid.Hash ("pn-<hash>@s.whatsapp.net"). Any
// other JID, a group's (an old-style group ID starts with its creator's number) or one
// of a server not named here (c.us, …), is logid.Mask of its text, as in an error that
// names it: "pn-<hash>@g.us", an old-style ID "pn-<hash>-pn-<hash>@g.us" (its creation
// time is a digit run too). Exported for the fakes of the packages that log through
// LogJID, so their tests check this rule, not a copy.
func MaskJID(jid, lid types.JID) string {
	switch {
	case jid.Server == types.HiddenUserServer, jid.Server == types.HostedLIDServer, jid.Server == callServer:
		return jid.String()
	case !phoneNumberJID(jid):
		return logid.Mask(jid.String())
	case !lid.IsEmpty():
		lid.Device = jid.Device
		return lid.String()
	}
	jid.User = "pn-" + logid.Hash(jid.User)
	return jid.String()
}

// phoneNumberJID reports whether jid's user is a phone number: a phone-number JID, or a
// hosted (Cloud API) device's, which whatsmeow names <number>:99@hosted.
func phoneNumberJID(jid types.JID) bool {
	return jid.Server == types.DefaultUserServer || jid.Server == types.HostedServer
}

// Describe returns what the store knows about a peer, best effort: its name (from the
// contact list or push name) and its number as "+<digits>"; either may be "". jid may
// be a LID or a phone-number JID (call.Peer()); the other one is looked up.
func (s *Session) Describe(ctx context.Context, jid types.JID) (name, number string) {
	jid = jid.ToNonAD()
	debug := func(err error) *zerolog.Event { // named by LogJID, only when it fails
		return s.log.Debug().Err(err).Str("jid", s.LogJID(ctx, jid))
	}
	alt, err := s.WA.Store.GetAltJID(ctx, jid) // empty + nil error = unknown
	if err != nil {
		debug(err).Msg("describe: alternate JID lookup failed")
	}
	for _, j := range []types.JID{jid, alt.ToNonAD()} {
		if j.IsEmpty() {
			continue
		}
		if number == "" && j.Server == types.DefaultUserServer {
			number = "+" + j.User
		}
		if name != "" {
			continue
		}
		c, err := s.WA.Store.Contacts.GetContact(ctx, j)
		if err != nil {
			debug(err).Str("contact", s.LogJID(ctx, j)).Msg("describe: contact lookup failed")
			continue
		}
		if c.Found {
			name = cmp.Or(c.FullName, c.FirstName, c.PushName, c.BusinessName)
		}
	}
	return name, number
}

// Label names the WhatsApp side in notices: "Name (+number)", either alone, or "an
// unknown caller". The name and number come from Describe (bounded to 5 s); dialled,
// the number as dialled ("" for an incoming call), stands in for an unknown number.
func (s *Session) Label(ctx context.Context, jid types.JID, dialled string) string {
	dctx, cancel := context.WithTimeout(ctx, labelTimeout)
	defer cancel()
	name, number := s.Describe(dctx, jid)
	return label(name, cmp.Or(number, dialled))
}

// label is Label's text for what is known.
func label(name, number string) string {
	switch {
	case name != "" && number != "":
		return name + " (" + number + ")"
	case name != "":
		return name
	case number != "":
		return number
	}
	return "an unknown caller"
}
