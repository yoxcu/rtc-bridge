package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// wa-test -dial-group (m8-plan S2): a voice call from this session to one of its
// WhatsApp groups, found by its subject, through wa.Session.DialGroup as the bridge
// places it; the M4a verdict plus the group lines. Nothing it prints names a number, a
// group's ID or the subject (D56).

// dialGroupTitle heads wa-test -dial-group's verdict block.
const dialGroupTitle = "M8 wa-test -dial-group result"

// groupBySubject is the one group among groups (the account's) whose subject is
// subject, exactly. Its errors name neither the subject nor a group.
func groupBySubject(groups []*types.GroupInfo, subject string) (types.JID, error) {
	var found []types.JID
	for _, g := range groups {
		if g != nil && g.Name == subject {
			found = append(found, g.JID)
		}
	}
	switch len(found) {
	case 0:
		return types.EmptyJID, fmt.Errorf("none of the %d groups this account is in has that subject", len(groups))
	case 1:
		return found[0], nil
	}
	return types.EmptyJID, fmt.Errorf("%d groups this account is in have that subject; rename all but one", len(found))
}

// ownGroup is the account's group with subject, its name in the logs and log with it; the
// reason for !ok is logged.
func ownGroup(ctx context.Context, sess *wa.Session, subject string, log zerolog.Logger) (group types.JID, masked string, _ zerolog.Logger, ok bool) {
	groups, err := sess.WA.GetJoinedGroups(ctx)
	if err != nil {
		log.Error().Str("error", wa.MaskText(err.Error())).Msg("cannot list this account's groups")
		return group, "", log, false
	}
	if group, err = groupBySubject(groups, subject); err != nil {
		log.Error().Err(err).Msg("cannot find the group")
		return group, "", log, false
	}
	masked = sess.LogJID(ctx, group)
	return group, masked, log.With().Str("group", masked).Logger(), true
}

// dialGroupCall calls the account's group with subject (one roster read, then
// DialGroup: a 1:1 call for one other member) and waits until a member answers, as
// dialCall does, but at most the bridge's DialTimeout: meowcaller keeps a group call up
// when every member declines (m8-plan D53). A nil leg means the run is over, with exit
// code code. record is the call's WAV, beside which each person's is written (voices.go).
func dialGroupCall(ctx context.Context, sess *wa.Session, subject, record string, log zerolog.Logger) (c testedCall, code int) {
	group, masked, log, ok := ownGroup(ctx, sess, subject, log)
	if !ok {
		return c, 1
	}
	targets, err := sess.GroupCallTargets(ctx, group)
	if err != nil {
		log.Error().Err(err).Msg("cannot call the group")
		return c, 1
	}
	if len(targets) == 0 {
		log.Error().Msg("the group has no other members to call")
		return c, 1
	}
	kind := "one group call"
	if !wa.IsGroupCall(targets) {
		kind = "a 1:1 call to the one other member (m8-plan D51)"
	}
	w := watchGroupCall(sess, wa.IsGroupCall(targets))
	leg, err := sess.DialGroup(ctx, group, targets, false, log)
	if err != nil {
		w.close()
		log.Error().Err(err).Msg("dial failed")
		return c, 1
	}
	w.ours(leg.CallID())
	dialed := time.Now()
	log.Info().Int("members", len(targets)).Str("call", kind).
		Msg("calling the group: answer on a member's phone (or decline, or Ctrl+C to cancel)")
	info := probe.Verdict{{Info: true, Name: "group", What: fmt.Sprintf("%s: %d other members, %s", masked, len(targets), kind)}}
	now, code, accepted := awaitAccept(ctx, leg, dialed, bridge.DefaultDialTimeout, info, dialGroupTitle,
		"Still note what each phone showed (docs/m8.md).", w.signalling)
	if !accepted {
		w.close()
		return c, code
	}
	info = append(info, probe.Check{Info: true, Name: "member answered", What: fmt.Sprintf("after %.1f s of ringing; %s",
		now.Sub(dialed).Seconds(), acceptedText[leg.AcceptedBy()])})
	return testedCall{leg: leg, answered: now, title: dialGroupTitle, info: info, group: w,
		voices: listen(sess, leg, record, now, log)}, 0
}

// acceptedText says what closed a Leg's Accepted (wa.Leg.AcceptedBy, m8-plan D59, R100).
var acceptedText = map[string]string{
	wa.AcceptedByAccept: "Accepted closed by an <accept> (meowcaller: participant accepted group call, or peer accepted)",
	wa.AcceptedByRoster: "Accepted closed by the roster: a member connected with a PID",
	wa.AcceptedByMedia:  "Accepted closed by media: the first inbound packet decoded",
}

// groupWatch is what -dial-group and -answer-group report beyond the M1 checks: the roster as the Leg
// read it, for a group call the inbound gaps with the members' devices connected when
// each began, and the rejects and terminates of our call, their senders by LogJID.
type groupWatch struct {
	sess    *wa.Session
	handler uint32
	group   bool // a group call, not D51's 1:1 call to the one other member

	mu      sync.Mutex
	call    string         // our call's ID, once known (ours): the stanzas reported are its own
	stanzas []callStanza   // every reject and terminate, in order
	samples []rosterSample // the Leg's Connected, at each change
}

// callStanza is one reject or terminate of call: "reject from <LogJID> (reason …)".
type callStanza struct {
	call, line string
	at         time.Time
	end        bool   // a terminate
	reason     string // raw
}

// rosterSample is the members' connected devices from at on.
type rosterSample struct {
	at        time.Time
	connected int
}

// watchGroupCall starts recording the rejects and terminates this session receives,
// from now until close; ours names the call they are reported for.
func watchGroupCall(sess *wa.Session, group bool) *groupWatch {
	w := &groupWatch{sess: sess, group: group}
	w.handler = sess.WA.AddEventHandler(w.handle)
	return w
}

func (w *groupWatch) close() { w.sess.WA.RemoveEventHandler(w.handler) }

// ours is our call's ID: the one whose stanzas signalling reports. A stanza may come
// before it is known (the dial returns after the offer's ack), so every one is kept.
func (w *groupWatch) ours(call string) {
	w.mu.Lock()
	w.call = call
	w.mu.Unlock()
}

// handle is whatsmeow's event handler: a reject or terminate.
func (w *groupWatch) handle(evt any) {
	var kind, reason string
	var m types.BasicCallMeta
	switch e := evt.(type) {
	case *events.CallReject:
		kind, m = "reject", e.BasicCallMeta
		if e.Data != nil {
			reason = e.Data.AttrGetter().OptionalString("reason")
		}
	case *events.CallTerminate:
		kind, m, reason = "terminate", e.BasicCallMeta, e.Reason
	default:
		return
	}
	line := kind + " from " + w.sess.LogJID(w.sess.WA.BackgroundEventCtx, m.From)
	if reason != "" {
		line += " (" + wa.MaskText(reason) + ")"
	}
	w.mu.Lock()
	w.stanzas = append(w.stanzas, callStanza{m.CallID, line, time.Now(), kind == "terminate", reason})
	w.mu.Unlock()
}

// tick records the Leg's roster at now.
func (w *groupWatch) tick(now time.Time, r wa.Roster) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n := len(w.samples); n == 0 || w.samples[n-1].connected != r.Connected {
		w.samples = append(w.samples, rosterSample{now, r.Connected})
	}
}

// connectedAt is the members' connected devices at t, as the last tick before it saw.
func (w *groupWatch) connectedAt(t time.Time) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, s := range w.samples {
		if s.at.After(t) {
			break
		}
		n = s.connected
	}
	return n
}

// end is our call's first terminate so far.
func (w *groupWatch) end() (s callStanza, ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range w.stanzas {
		if s.call == w.call && s.end {
			return s, true
		}
	}
	return s, false
}

// signalling is our call's rejects and terminates so far, one line.
func (w *groupWatch) signalling() probe.Verdict {
	w.mu.Lock()
	defer w.mu.Unlock()
	var lines []string
	for _, s := range w.stanzas {
		if s.call == w.call {
			lines = append(lines, s.line)
		}
	}
	return probe.Verdict{{Info: true, Name: "rejects and terminates", What: orDefault(strings.Join(lines, "; "), "none")}}
}

// verdict is the group lines of a call answered at answered and ended at end, with
// the Leg's last roster r and st's inbound gaps. They never fail: the M1 checks judge
// the audio. The RTP clock of the paused-camera check (docs/m7.md block 1b) is not in
// the call's mixed audio: a group call's gap is told apart by the devices connected
// when it began (the relay's stop at two PIDs, R72, starts at 2), and each person's stall
// in the table (voices.go) has that clock; a 1:1 call's gaps are the M1 checks' only.
func (w *groupWatch) verdict(st *probe.CallStats, r wa.Roster, end time.Time) probe.Verdict {
	roster := "none: the call stayed a 1:1 call"
	if r.Snapshots > 0 {
		roster = fmt.Sprintf("%d snapshots, the last (transaction %d) %s; members' devices connected %d, at most %d",
			r.Snapshots, r.Transaction, orDefault(r.States, "empty"), r.Connected, r.MaxConnected)
	}
	v := probe.Verdict{{Info: true, Name: "group roster", What: roster}}
	if !w.group {
		return append(v, w.signalling()...)
	}
	var gaps []string
	for _, g := range st.RxGaps(end) {
		if d := g.To.Sub(g.From); d > probe.MaxRxGap {
			gaps = append(gaps, fmt.Sprintf("%.0f s at +%.0f s (%d devices connected)", d.Seconds(),
				g.From.Sub(st.Answered).Seconds(), w.connectedAt(g.From)))
		}
	}
	v = append(v, probe.Check{Info: true, Name: "inbound gaps over 2 s", What: orDefault(strings.Join(gaps, "; "), "none")})
	return append(v, w.signalling()...)
}
