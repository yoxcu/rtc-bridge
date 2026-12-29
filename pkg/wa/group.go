package wa

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// WhatsApp group calls (m8-plan D51, D56, D59): the roster a call to a group rings, the
// dial by its size, the masking of meowcaller's errors, and what a Leg reads from a
// call's group roster; the people of such a call are people.go's.

// dialer is what Dial, DialGroup, GroupCallOver and GroupCallTargets use of meowcaller's client (an
// interface so the dispatch is testable without a live session).
type dialer interface {
	CallWithOptions(ctx context.Context, target string, opts meowcaller.CallOptions) (*meowcaller.Call, error)
	GroupCallWithOptions(ctx context.Context, targets []string, opts meowcaller.GroupCallOptions) (*meowcaller.Call, error)
	JoinGroupCall(ctx context.Context, callID string, creator types.JID) (*meowcaller.Call, error)
	CheckGroupCall(ctx context.Context, callID string, creator types.JID) error
	GroupCallTargets(ctx context.Context, groupID string) ([]types.JID, error)
}

// GroupSilenceWarn and GroupNoMediaTimeout are a group call's SilenceLimits, instead of
// bridge.CallOptions' SilenceWarn and NoMediaTimeout (m8-plan D58):
// no member sends anything while everyone is muted, and meowcaller's relay has gaps of
// 12-53 s; 120 s still ends a dead relay.
const (
	GroupSilenceWarn    = 60 * time.Second
	GroupNoMediaTimeout = 120 * time.Second
)

// GroupCallTargets is the members a call to group (a @g.us JID) rings, by meowcaller's
// rule (m8-plan D51): every member but our account, each by its LID when the roster has
// one; no size bound. One roster query. Its error is masked as Dial's.
func (s *Session) GroupCallTargets(ctx context.Context, group types.JID) ([]types.JID, error) {
	targets, err := s.dial.GroupCallTargets(ctx, group.String())
	if err != nil {
		return nil, MaskError(fmt.Errorf("read the group's members: %w", err))
	}
	return targets, nil
}

// IsGroupCall reports whether DialGroup places a WhatsApp group call to targets, not
// Dial's 1:1 call to a single target (m8-plan D51): the one rule for that split, which
// the bridge's `!wa call` stage check (D65's multi) and wa-test's -dial-group read
// too. It is defined for a group's roster as GroupCallTargets
// reads it: an empty one counts as a group call, which meowcaller refuses and the bridge
// refuses before it (D51). A DM portal's call has no roster and is no group call by its
// room, not by this rule.
func IsGroupCall(targets []types.JID) bool { return len(targets) != 1 }

// DialGroup gets us into group's call: into the one that runs there, if we know of one
// (rejoin, D90), else it places a new one, which rings everybody: it calls targets, the
// members GroupCallTargets read for group, as one video call if video, else a voice call
// (m8-plan D51, m8b-plan 4.1): a single target gets Dial's 1:1 call; any other count one
// group call bound to group, which meowcaller places for 2 to MaxGroupCallTargets
// targets and refuses otherwise, with its own errors through the masking error (the
// bridge checks the roster against MaxGroupCallTargets before it rings). Without targets
// it only goes into a running call: errNoRunningCall if there is none. A group call's
// Leg closes Accepted at the first sign of a member's join (D59: an <accept>, a
// connected member in the roster, or media). Either call's Leg has People (people.go).
// Errors are masked as Dial's.
func (s *Session) DialGroup(ctx context.Context, group types.JID, targets []types.JID, video bool,
	log zerolog.Logger) (*Leg, error) {
	lid := func(j types.JID) types.JID { return s.LID(s.WA.BackgroundEventCtx, j) }
	if !IsGroupCall(targets) {
		return s.place(ctx, targets[0], video, func(l *Leg) { l.setMember(targets[0], lid) }, log)
	}
	if known := s.runningIn(group); known.callID != "" {
		leg, err := s.rejoin(ctx, group, known, log)
		if !errors.Is(err, meowcaller.ErrGroupCallOver) {
			return leg, err
		}
		log.Info().Str("call_id", known.callID).Msg("the group's last call is over")
	}
	if len(targets) == 0 {
		return nil, errNoRunningCall
	}
	ids := make([]string, len(targets))
	for i, t := range targets {
		ids[i] = t.String()
	}
	call, err := s.dial.GroupCallWithOptions(ctx, ids, meowcaller.GroupCallOptions{GroupJID: group.String(), Video: video})
	if err != nil {
		return nil, MaskError(fmt.Errorf("place group call: %w", err))
	}
	s.notePlaced(group, runningCall{call.ID(), s.WA.Store.GetLID()})
	leg, err := wired(call, func(l *Leg) {
		l.setGroup(lid)
		l.onDone = func() {
			if l.Refused() { // it never came about
				s.forgetRunning(call.ID())
			}
		}
	}, log)
	if err != nil {
		s.forgetRunning(call.ID())
		return nil, fmt.Errorf("place group call: %w", err)
	}
	return leg, nil
}

// errNoRunningCall is DialGroup's without targets.
var errNoRunningCall = errors.New("the group's call is over. Nobody was called")

// groupCallCheck is how often GroupCallOver asks WhatsApp whether the call still runs.
const groupCallCheck = 5 * time.Minute

// GroupCallOver is closed once no call runs in group any more; nil if we know of none now.
// WhatsApp tells us of the end also after we left the call. In case we miss that, it is asked
// now and then, until ctx ends.
func (s *Session) GroupCallOver(ctx context.Context, group types.JID) <-chan struct{} {
	return s.groupCallOver(ctx, group, groupCallCheck)
}

func (s *Session) groupCallOver(ctx context.Context, group types.JID, every time.Duration) <-chan struct{} {
	group = group.ToNonAD()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.running[group]; !ok {
		return nil
	}
	over := s.over[group]
	if over == nil {
		over = make(chan struct{})
		s.over[group] = over
	}
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-over:
				return
			case <-tick.C:
			}
			known := s.runningIn(group)
			if known.callID == "" {
				continue // it ends right now
			}
			if err := s.dial.CheckGroupCall(ctx, known.callID, known.creator); errors.Is(err, meowcaller.ErrGroupCallOver) {
				s.log.Info().Str("call_id", known.callID).Msg("the group call is over, WhatsApp says")
				s.forgetRunning(known.callID)
			}
		}
	}()
	return over
}

// runningCall is what it takes to go into a group call.
type runningCall struct {
	callID  string
	creator types.JID
}

// noteRunning keeps c as the call that may run in group: a hint only, as its end can reach
// us while we are offline or not at all. What WhatsApp says when we go back in decides
// (rejoin), so nothing of it is kept in a database: a device that connects during a call is
// offered it (D76).
func (s *Session) noteRunning(group types.JID, c runningCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running[group.ToNonAD()] = c
}

// notePlaced is noteRunning for a call that we just placed, unless another one was named
// meanwhile: that one runs, and the server probably refuses ours for it.
func (s *Session) notePlaced(group types.JID, c runningCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.running[group.ToNonAD()]; !ok {
		s.running[group.ToNonAD()] = c
	}
}

// noteOffered is noteRunning for the group call that an offer, a notice or a reminder names,
// whether it rings here, only says that the call runs, or is from another device of ours.
// Not for a voice chat, nor for an offer that tells of an end.
func (s *Session) noteOffered(m types.BasicCallMeta, data *waBinary.Node) {
	group, creator := groupOf(m, data), m.CallCreator
	if creator.IsEmpty() {
		creator = m.From
	}
	if group.IsEmpty() || m.CallID == "" || nodeAttr(data, "lightweight") == "1" ||
		nodeAttr(data, "is_call_ended") == "1" || nodeAttr(data, "terminate_reason") != "" {
		return
	}
	s.noteRunning(group, runningCall{m.CallID, creator})
}

// forgetRunning drops the hint for callID.
func (s *Session) forgetRunning(callID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for group, c := range s.running {
		if c.callID == callID {
			delete(s.running, group)
			if over := s.over[group]; over != nil {
				close(over)
				delete(s.over, group)
			}
		}
	}
}

// runningIn is noteRunning's call of group, zero if there is none.
func (s *Session) runningIn(group types.JID) runningCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running[group.ToNonAD()]
}

// rejoin goes into group's running call c, which rings nobody. WhatsApp says whether it is a
// video call, not the caller. If WhatsApp says that the call is over the error is
// meowcaller's ErrGroupCallOver. After any other error nobody is called, as a new call would
// ring everybody; if WhatsApp did not answer, the hint goes, so that the next try can place a
// new call.
func (s *Session) rejoin(ctx context.Context, group types.JID, c runningCall, log zerolog.Logger) (*Leg, error) {
	log.Info().Str("call_id", c.callID).Str("group", s.LogJID(ctx, group)).Msg("going back into the running group call")
	call, err := s.dial.JoinGroupCall(ctx, c.callID, c.creator)
	switch {
	case errors.Is(err, meowcaller.ErrGroupCallUnknown):
		s.forgetRunning(c.callID)
		return nil, MaskError(fmt.Errorf("go back into the group's running call: %w. Nobody was called; the next try places a new call", err))
	case errors.Is(err, meowcaller.ErrGroupCallOver):
		s.forgetRunning(c.callID)
		return nil, err
	case err != nil:
		return nil, MaskError(fmt.Errorf("go back into the group's running call: %w", err))
	}
	leg, err := wired(call, func(l *Leg) {
		l.setGroup(func(j types.JID) types.JID { return s.LID(s.WA.BackgroundEventCtx, j) })
		l.rejoins = true
	}, log)
	if err != nil {
		return nil, fmt.Errorf("go back into the group's running call: %w", err)
	}
	return leg, nil
}

// MaskError is err as the bridge passes an error of meowcaller's or whatsmeow's on to a
// log line or a notice (m8-plan D56): logid.MaskError, but by MaskText.
func MaskError(err error) error { return logid.MaskErrorBy(err, MaskText) }

// keptNames are the names in a text that LogJID writes and MaskText keeps: a pseudonym
// (pn-<logid.Hash>, also a masked group's parts), a LID with its device, a call's own
// JID. logid.Mask alone would take a LID's digits for a number, and a pseudonym's hex
// digits for one in about one hash of 16.
var keptNames = regexp.MustCompile(`pn-[0-9a-f]{8}\b|\b[0-9]+(?::[0-9]+)?@(?:hosted\.)?lid\b|\b[0-9A-F]+@call\b`)

// MaskText is logid.Mask of s outside keptNames: a text with meowcaller's JIDs named by
// LogJID (WithJIDFormatter) reads as LogJID's lines do, and a JID or number it did not
// format, raw in the text (whatsmeow's own errors), is masked as LogJID would name it
// (a group as "pn-<hash>@g.us", a number by its pseudonym). The one rule for a text of
// WhatsApp's or its libraries' (an error, a stanza's reason) in a log line or notice.
func MaskText(s string) string {
	var b strings.Builder
	last := 0
	for _, m := range keptNames.FindAllStringIndex(s, -1) {
		b.WriteString(logid.Mask(s[last:m[0]]))
		b.WriteString(s[m[0]:m[1]])
		last = m[1]
	}
	b.WriteString(logid.Mask(s[last:]))
	return b.String()
}

// How a Leg's Accepted closed (Leg.AcceptedBy).
const (
	AcceptedByAccept = "accept" // meowcaller's OnPeerAccept: an <accept> from the callee or a member
	AcceptedByRoster = "roster" // a group call: a member connected with a PID-bearing device (D59)
	AcceptedByMedia  = "media"  // a group call: the first inbound packet decoded (OnReady, D59)
)

// Roster is what a Leg read from its call's group roster (m8-plan D59), counts only.
type Roster struct {
	Snapshots   int    // roster transactions seen, meowcaller's seed of an outgoing group call included
	Transaction uint32 // the latest one's
	// States are the latest's members by state ("connected:1,invited:2"), without our
	// own entry (meowcaller's GroupCallParticipant.Self, its rule for GroupCallTargets).
	States string
	// Self is our own entry's state, of the account: "connected" also when only another
	// device of ours is in the call; "" without an entry.
	Self string
	// Connected and MaxConnected (of every snapshot) count a group call's members'
	// devices that are connected with a PID, the ones meowcaller receives; 0
	// for a 1:1 call.
	Connected, MaxConnected int
}

// Roster returns what the Leg read from the group roster so far; zero for a call that
// never had one.
func (l *Leg) Roster() Roster {
	l.gmu.Lock()
	defer l.gmu.Unlock()
	return l.roster
}

// SilenceLimits are the group values for a group call and for a 1:1 call the
// contact turned into one (from that roster on, whoever's voice Stats then counts); zero
// for a 1:1 call, also D51's to a group's one other member, which keeps the caller's own
// values that catch meowcaller's silence bug (m8-plan D58).
func (l *Leg) SilenceLimits() (warn, noMedia time.Duration) {
	if l.inGroupCall() {
		return GroupSilenceWarn, GroupNoMediaTimeout
	}
	return 0, 0
}

// inGroupCall reports whether the call has more members than the peer and us: a group call
// from its start, or a 1:1 call from the roster on that named a second member.
func (l *Leg) inGroupCall() bool {
	l.gmu.Lock()
	defer l.gmu.Unlock()
	return l.group || l.turned
}

// AcceptedBy is what closed Accepted (AcceptedByAccept, …), "" while it is open.
func (l *Leg) AcceptedBy() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.acceptedBy
}

// groupState is meowcaller's OnGroupState, for each new roster transaction, for a repeat
// that completed one (a PID, a relay) and for the replay at the registration, on the
// goroutine that delivered it. It logs the counts; in a group call a connected member
// closes Accepted; in a 1:1 call the first snapshot with a second member besides us
// means the contact added someone (D59). A roster of the contact alone escalates
// nothing: whether WhatsApp ever sends a 1:1 call one is [I], and meowcaller takes any
// group_update for a known call. A group call that still rings here ends once another
// device of our account is in it: whether its answer reaches us in any other way is [U].
func (l *Leg) groupState(st meowcaller.GroupCallState) {
	states, members, connected := l.rosterCounts(st)
	self := ownEntry(st)
	l.gmu.Lock()
	l.roster.Snapshots++
	l.roster.Transaction, l.roster.States, l.roster.Connected = st.TransactionID, states, connected
	l.roster.Self = self.State
	l.roster.MaxConnected = max(l.roster.MaxConnected, connected)
	escalate := !l.group && !l.turned && members >= 2
	l.turned = l.turned || escalate
	l.gmu.Unlock()
	if escalate {
		l.log.Info().Msg("the contact added someone: the WhatsApp call is now a group call")
		l.escalated()
	}
	ev := l.log.Info().Uint32("transaction", st.TransactionID).Str("states", states).Str("self", self.State)
	if l.group {
		ev = ev.Int("connected_devices", connected)
	}
	ev.Msg("whatsapp group roster")
	if l.group {
		l.people.update(st)
		if connected > 0 && (!l.rejoins || self.State == "connected") { // its members were in it before us
			l.acceptBy(AcceptedByRoster)
		}
		if l.incoming && connectedDevices(self, l.ownOther) > 0 && l.EndLocally(bridge.AnsweredElsewhere) {
			l.log.Info().Msg("another device of this account is in the whatsapp group call: ended here, nothing sent")
		}
	}
}

// ownEntry is our own account's entry in st, zero if it has none.
func ownEntry(st meowcaller.GroupCallState) meowcaller.GroupCallParticipant {
	for _, p := range st.Participants {
		if p.Self {
			return p
		}
	}
	return meowcaller.GroupCallParticipant{}
}

// rosterCounts is st's members by state, how many there are (our own entry, meowcaller's
// Self, not counted) and, for a group call, the members' connectedDevices: meowcaller's
// proof of a join (its CHANGELOG, api/group_call_state).
func (l *Leg) rosterCounts(st meowcaller.GroupCallState) (states string, members, connected int) {
	byState := map[string]int{}
	for _, p := range st.Participants {
		if p.Self {
			continue
		}
		members++
		byState[p.State]++
		if l.group {
			connected += connectedDevices(p, nil)
		}
	}
	return countsText(byState), members, connected
}

// connectedDevices is how many of p's devices that count (nil: every one) are in the call:
// connected with a PID.
func connectedDevices(p meowcaller.GroupCallParticipant, counts func(types.JID) bool) int {
	n := 0
	for _, d := range p.Devices {
		if p.State == "connected" && d.HasPID && (counts == nil || counts(d.JID)) {
			n++
		}
	}
	return n
}

// setGroup makes l a group call (DialGroup, or NewLeg for one that others started), before
// meowcaller's callbacks are registered. Its audio is its people's (people.go; lid is
// Session.LID), and no one member's video states reach our camera (videoState). A voice call
// takes no video of ours (the sender's grouped, as after escalated; D48, R78's fallback: no
// camera stanza); a video call sends our camera as a 1:1 video call does (m8b-plan 4.1).
func (l *Leg) setGroup(lid func(types.JID) types.JID) {
	l.group = true
	l.setPeople(lid)
	l.smu.Lock()
	l.snd.grouped = !l.snd.video
	l.smu.Unlock()
}

// escalated turns video off both ways once a 1:1 call became a group call (D59, D48's
// reason): the peer's frames, now any member's interleaved, are dropped and the sink is
// told the camera is off, as if the call were VideoNone from here on (the switch's
// Seal), and get no more picture lines; our camera stops and no switch to video is
// accepted (the sender's escalated, whose grouped is the one record of it).
func (l *Leg) escalated() {
	l.cam.out.Seal()
	l.cam.mu.Lock()
	l.cam.report = nil
	l.cam.mu.Unlock()
	l.sendEvent(func(s *sender) step { return s.escalated() })
}
