package rtc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// abortTimeout bounds taking back a join whose ctx ended while it was sent.
const abortTimeout = 5 * time.Second

// keepAliveTimeout bounds one keep-alive round. A restart that has not answered after
// two periods leaves too little of DelayedLeave to be worth waiting for; the next tick
// tries again.
const keepAliveTimeout = 2 * RestartEvery

// Membership is our call identity's call.member event with its dead-man switch: a
// delayed leave the homeserver sends by itself unless restarted in time, so a crashed
// or cut-off call identity drops out of the call as fast as a crashed Element Call
// client.
type Membership struct {
	cli      *mautrix.Client
	room     id.RoomID
	stateKey string
	content  map[string]any
	log      zerolog.Logger

	// Owned by the keep-alive goroutine until done is closed, then by Leave or Abandon.
	delayID id.DelayID // "" = the delayed leave must be scheduled again
	lost    bool       // the join content must be sent again (the membership is gone)

	cancel context.CancelFunc
	done   chan struct{}

	endOnce sync.Once
	endErr  error

	mu      sync.Mutex // guards acc and eventID
	acc     MembershipStats
	eventID id.EventID // of the latest join content sent
}

// MembershipStats are a Membership's counters since the previous Take.
type MembershipStats struct {
	Restarts      int    // successful restarts of the delayed leave
	RestartErrors int    // failed keep-alive requests (restart, read-back, reschedule, rejoin)
	Rejoins       int    // join content re-sent after the membership was found gone
	LastError     string // of the most recent failure in the interval, masked (logid.MaskError)
}

// Add sums o, the later interval, into s.
func (s *MembershipStats) Add(o MembershipStats) {
	s.Restarts += o.Restarts
	s.RestartErrors += o.RestartErrors
	s.Rejoins += o.Rejoins
	if o.LastError != "" {
		s.LastError = o.LastError
	}
}

// Join cancels delayed leaves an earlier run left on the same state key, schedules the
// delayed leave, sends the join content and restarts the leave right away (proving it
// survived) and then every RestartEvery until Leave, in the order js-sdk uses. ctx
// bounds only these first requests: the membership lives until Leave or Abandon. intent is
// the call's for every send of the content, re-sends included. since is when the call began,
// for a membership that joins it later but is to count from then (Element Web's call timer
// shows the oldest membership's age); zero: it counts from now.
func Join(ctx context.Context, cli *mautrix.Client, room id.RoomID, info *RoomInfo, serviceURL string, intent Intent,
	since time.Time, log zerolog.Logger) (*Membership, error) {
	return join(ctx, cli, room, info, serviceURL, intent, since, log, func() (<-chan time.Time, func()) {
		t := time.NewTicker(RestartEvery)
		return t.C, t.Stop
	})
}

// join is Join with the ticker injected, so tests drive the keep-alive by hand.
func join(ctx context.Context, cli *mautrix.Client, room id.RoomID, info *RoomInfo, serviceURL string, intent Intent,
	since time.Time, log zerolog.Logger, newTicker func() (<-chan time.Time, func())) (*Membership, error) {
	if cli.DeviceID == "" { // the state key and membershipID would silently lack it
		return nil, errors.New("client has no device ID")
	}
	m := &Membership{
		cli:      cli,
		room:     room,
		stateKey: StateKey(cli.UserID, cli.DeviceID, info.Version),
		content:  MemberContent(cli.UserID, cli.DeviceID, serviceURL, room, intent),
		log:      log,
		done:     make(chan struct{}),
	}
	m.cancelStale(ctx)
	var err error
	if m.delayID, err = m.schedule(ctx); err != nil {
		return nil, err
	}
	// A membership that is still there, another call's of ours (Abandon) or a crashed run's: an
	// identical join would be deduplicated into that event and expire with it. As a renewal,
	// which js-sdk marks with created_ts too, it is a new event, and nobody sees us leave.
	now := time.Now()
	if there, err := m.present(ctx); err == nil && there && since.IsZero() {
		since = now
	}
	if !since.IsZero() {
		// The expiry counts from created_ts, and is to be memberExpires from now all the same.
		m.content["created_ts"] = since.UnixMilli()
		m.content["expires"] = (memberExpires + max(now.Sub(since), 0)).Milliseconds()
	}
	// If this fails, the leave just scheduled clears whatever stale membership is left.
	if err := m.sendJoin(ctx); err != nil {
		if ctx.Err() != nil {
			m.takeBack(ctx)
		}
		return nil, err
	}
	// Detached from ctx (keeping its values): a join timeout must not end the call.
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	m.cancel = cancel
	m.keepAlive(life)
	tick, stop := newTicker()
	go func() {
		defer close(m.done)
		defer stop()
		for {
			select {
			case <-life.Done():
				return
			case <-tick:
				m.keepAlive(life)
			}
		}
	}()
	return m, nil
}

// takeBack empties the membership after a join given up while its content was sent: the
// homeserver may have taken it, and the room would see us until the delayed leave fires.
// That stays pending, for a join that lands even later. Best effort.
func (m *Membership) takeBack(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
	defer cancel()
	if err := m.sendLeave(ctx); err != nil {
		m.log.Warn().Err(logid.MaskError(err)).
			Msg("taking back a join that was given up failed; the delayed leave clears it")
	}
}

// keepAlive restarts the delayed leave. When the homeserver no longer knows it (404
// M_NOT_FOUND: it fired, so the room sees us gone) it schedules a new one and re-sends
// the join, like js-sdk. It also reads the membership back and re-sends the join when
// it is gone: js-sdk notices that through sync, which we do not have. Any failure waits
// for the next tick: the management rate limit is a burst of 5 at 1/s and counts failed
// calls too.
func (m *Membership) keepAlive(life context.Context) {
	defer guard.Recover(m.log, nil)
	ctx, cancel := context.WithTimeout(life, keepAliveTimeout)
	defer cancel()
	var round MembershipStats // counted once the round is over
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.acc.Add(round)
	}()
	fail := func(err error) {
		if life.Err() != nil { // just Leave cutting a request short
			return
		}
		round.RestartErrors++
		err = logid.MaskError(err)
		round.LastError = err.Error()
		m.log.Warn().Err(err).Msg("membership keep-alive failed; retrying next tick")
	}
	if m.delayID != "" {
		err := m.delayed(ctx, m.delayID, "restart")
		switch {
		case err == nil:
			round.Restarts++
			// That proves only that our delayed leave is pending. One we lost track of
			// (a reschedule whose answer timed out, or an earlier run's that cancelStale
			// missed) may still have fired into the membership.
			present, err := m.present(ctx)
			if err != nil {
				fail(err)
				return
			}
			if !present {
				m.log.Warn().Msg("our call membership was cleared; rejoining the call")
				m.lost = true
			}
		case errors.Is(err, mautrix.MNotFound):
			m.log.Warn().Msg("delayed leave already fired; rejoining the call")
			m.delayID, m.lost = "", true
		default:
			fail(err)
			return
		}
	}
	if m.delayID == "" {
		delayID, err := m.schedule(ctx)
		if err != nil {
			fail(err)
			return
		}
		m.delayID = delayID
	}
	if m.lost {
		if err := m.sendJoin(ctx); err != nil {
			fail(err)
			return
		}
		m.lost = false
		round.Rejoins++
	}
}

// cancelStale cancels our pending delayed events on this state key, left by an earlier
// run that crashed, was killed or whose Leave fell back to {}. The device and so the
// state key are the same on every run, and a state write never cancels the writer's own
// delayed events (m2-verify matrix §1): the old leave would fire into this membership,
// whose join has the same content as the old one and so is deduplicated into it. Best effort:
// the keep-alive's read-back repairs what slips through.
func (m *Membership) cancelStale(ctx context.Context) {
	var resp struct {
		DelayedEvents []struct {
			DelayID  id.DelayID `json:"delay_id"`
			RoomID   id.RoomID  `json:"room_id"`
			Type     string     `json:"type"`
			StateKey *string    `json:"state_key"`
		} `json:"delayed_events"`
	}
	url := m.cli.BuildClientURL("unstable", "org.matrix.msc4140", "delayed_events")
	if _, err := m.cli.MakeRequest(ctx, http.MethodGet, url, nil, &resp); err != nil {
		m.log.Warn().Err(logid.MaskError(err)).Msg("listing our pending delayed events failed; a stale delayed leave may clear the membership once")
		return
	}
	for _, d := range resp.DelayedEvents {
		if d.RoomID != m.room || d.Type != CallMemberType || d.StateKey == nil || *d.StateKey != m.stateKey {
			continue
		}
		if err := m.delayed(ctx, d.DelayID, "cancel"); err != nil && !errors.Is(err, mautrix.MNotFound) {
			m.log.Warn().Err(logid.MaskError(err)).Msg("cancelling a stale delayed leave failed")
		} else {
			m.log.Info().Str("delay_id", string(d.DelayID)).Msg("cancelled a stale delayed leave from an earlier run")
		}
	}
}

// present reads the membership back: false when it is gone (no event or empty content).
func (m *Membership) present(ctx context.Context) (bool, error) {
	var content map[string]any
	err := m.cli.StateEvent(ctx, m.room, CallMemberEventType, m.stateKey, &content)
	switch {
	case errors.Is(err, mautrix.MNotFound):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("read back %s: %w", CallMemberType, err)
	}
	return len(content) > 0, nil
}

// schedule schedules the delayed leave on the MSC4140 delayed_event endpoint; the
// server answers with a delay_id. It is a transaction servlet, so every call needs a
// fresh txn ID: a reused one returns the old delay_id, which may already have fired.
// A server without that endpoint (Synapse < 1.164) gets the query-parameter form,
// which Synapse removes after 2026-12-31. Nothing is cached: an old server costs one
// extra request per schedule.
func (m *Membership) schedule(ctx context.Context) (id.DelayID, error) {
	url := m.cli.BuildClientURL("unstable", "org.matrix.msc4140", "rooms", m.room, "delayed_event",
		CallMemberType, m.cli.TxnID())
	body := map[string]any{"delay_ms": DelayedLeave.Milliseconds(), "content": map[string]any{}, "state_key": m.stateKey}
	var resp struct {
		DelayID id.DelayID `json:"delay_id"`
	}
	_, err := m.cli.MakeRequest(ctx, http.MethodPut, url, body, &resp)
	if err != nil && legacyOnly(err) {
		m.log.Info().Err(logid.MaskError(err)).Msg("homeserver lacks the MSC4140 delayed_event endpoint; scheduling with the query form")
		return m.scheduleQuery(ctx)
	}
	if err != nil {
		return "", fmt.Errorf("schedule delayed leave: %w", err)
	}
	if resp.DelayID == "" {
		return "", errors.New("schedule delayed leave: homeserver answered without a delay_id")
	}
	return resp.DelayID, nil
}

// legacyOnly reports whether a delayed_event error means the endpoint is missing:
// 404 or 405, or M_UNRECOGNIZED, but never a refusal (403), a rate limit (429) or
// M_NOT_FOUND (1.164's endpoint for an unknown room), which the query form would get
// as well. Synapse answers a missing route with M_UNRECOGNIZED; a proxy may send a
// bare 404.
func legacyOnly(err error) bool {
	if isStatus(err, http.StatusForbidden) || isStatus(err, http.StatusTooManyRequests) ||
		errors.Is(err, mautrix.MNotFound) {
		return false
	}
	return isStatus(err, http.StatusNotFound) || isStatus(err, http.StatusMethodNotAllowed) ||
		errors.Is(err, mautrix.MUnrecognized)
}

// scheduleQuery is schedule in the query-parameter form, the only one Synapse 1.157
// has (m2-verify matrix §1).
func (m *Membership) scheduleQuery(ctx context.Context) (id.DelayID, error) {
	resp, err := m.cli.SendStateEvent(ctx, m.room, CallMemberEventType, m.stateKey, map[string]any{},
		mautrix.ReqSendEvent{UnstableDelay: DelayedLeave})
	if err != nil {
		return "", fmt.Errorf("schedule delayed leave: %w", err)
	}
	if resp.UnstableDelayID == "" {
		return "", errors.New("schedule delayed leave: homeserver ignored the delay and sent the leave at once")
	}
	return resp.UnstableDelayID, nil
}

// sendJoin sends the join content and keeps its event ID. A join identical to the
// current state is deduplicated by Synapse into the existing event, whose ID it returns:
// that event is still the live membership.
func (m *Membership) sendJoin(ctx context.Context) error {
	resp, err := m.cli.SendStateEvent(ctx, m.room, CallMemberEventType, m.stateKey, m.content)
	if err != nil {
		return fmt.Errorf("send %s: %w", CallMemberType, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eventID = resp.EventID
	return nil
}

// delayed runs a management action on a delayed event in the path form (no body form,
// which needs a fallback dance on 1.157).
func (m *Membership) delayed(ctx context.Context, delayID id.DelayID, action string) error {
	url := m.cli.BuildClientURL("unstable", "org.matrix.msc4140", "delayed_events", string(delayID), action)
	if _, err := m.cli.MakeRequest(ctx, http.MethodPost, url, struct{}{}, nil); err != nil {
		return fmt.Errorf("%s delayed leave: %w", action, err)
	}
	return nil
}

// Leave stops the keep-alive and fires the delayed leave now, which removes it from
// the server as well. If that fails it overwrites the membership with {} (an
// overwrite does not cancel the delayed leave, which then fires harmlessly later).
// Only the first call of Leave and Abandon does anything; later ones return its result.
func (m *Membership) Leave(ctx context.Context) error {
	return m.end(ctx, func() error {
		if m.delayID != "" {
			err := m.delayed(ctx, m.delayID, "send")
			if err == nil {
				return nil
			}
			m.log.Warn().Err(logid.MaskError(err)).Msg("sending the delayed leave failed; overwriting the membership")
		}
		return m.sendLeave(ctx)
	})
}

// sendLeave overwrites the membership with {}.
func (m *Membership) sendLeave(ctx context.Context) error {
	if _, err := m.cli.SendStateEvent(ctx, m.room, CallMemberEventType, m.stateKey, map[string]any{}); err != nil {
		return fmt.Errorf("leave: send empty %s: %w", CallMemberType, err)
	}
	return nil
}

// Abandon stops the keep-alive and cancels the delayed leave, leaving the membership
// as it is, for another holder of the same device, and so the same state key: an instance that
// has taken over the call (lk.Room.Superseded), whose membership a Leave would clear, or our
// next call in the room, whose Join then takes its place.
func (m *Membership) Abandon(ctx context.Context) error {
	return m.end(ctx, func() error {
		if m.delayID == "" {
			return nil
		}
		if err := m.delayed(ctx, m.delayID, "cancel"); err != nil && !errors.Is(err, mautrix.MNotFound) {
			return fmt.Errorf("abandon: %w", err)
		}
		return nil
	})
}

// end stops the keep-alive once and then runs f, for the first of Leave and Abandon.
func (m *Membership) end(ctx context.Context, f func() error) error {
	m.endOnce.Do(func() {
		m.cancel()
		<-m.done
		m.endErr = f()
	})
	return m.endErr
}

// StateKey is the call.member state key the membership uses.
func (m *Membership) StateKey() string { return m.stateKey }

// EventID is the event ID of the latest join content sent (the initial join or a
// rejoin): what a ring relates to. Safe from any goroutine.
func (m *Membership) EventID() id.EventID {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.eventID
}

// Take returns the counters since the previous Take and resets them.
func (m *Membership) Take() MembershipStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.acc
	m.acc = MembershipStats{}
	return s
}
