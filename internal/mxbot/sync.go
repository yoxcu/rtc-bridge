package mxbot

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	// EventBuffer holds the call room's events while the call is busy, e.g. joining the
	// call or dialling; /sync never waits for it (m3-plan §2.6).
	EventBuffer = 64
	// MatrixTimeout bounds each notice the router or the main loop posts.
	MatrixTimeout = 10 * time.Second
)

// StartSync syncs cli in the background until ctx ends, handing the room's events to
// rt (m3-plan §2.6). Only failed /sync requests are retried (every 10 s); any other
// end of the sync loop is passed to fatal. It skips the initial sync: only what
// happens from now on matters.
func StartSync(ctx context.Context, cli *mautrix.Client, rt *Router, fatal func(error)) error {
	syncer, ok := cli.Syncer.(*mautrix.DefaultSyncer)
	if !ok {
		return fmt.Errorf("unexpected syncer %T", cli.Syncer)
	}
	syncer.FilterJSON = SyncFilter(rt.Room, time.Now())
	syncer.OnSync(cli.DontProcessOldEvents)
	syncer.OnEvent(rt.Handle)
	go func() {
		err := cli.SyncWithContext(ctx)
		if ctx.Err() != nil {
			return // shutdown
		}
		if err == nil {
			err = errors.New("sync loop ended")
		}
		fatal(err)
	}()
	return nil
}

// SyncFilter asks only for the room's timeline and state. An empty types list would
// be dropped from the JSON (omitempty), so everything else is blocked with "*". The
// type named after start makes the filter this process's own: Synapse reuses the ID
// of an identical filter and serves an identical initial /sync from a 2 min cache,
// whose old next_batch would replay every room event since the previous start, a
// !call too (m4-verify §local-e2e).
func SyncFilter(room id.RoomID, start time.Time) *mautrix.Filter {
	own := event.Type{Type: fmt.Sprintf("rtc-bridge.start.%d", start.UnixNano())}
	none := &mautrix.FilterPart{NotTypes: []event.Type{{Type: "*"}, own}}
	return &mautrix.Filter{AccountData: none, Presence: none, Room: &mautrix.RoomFilter{
		Rooms: []id.RoomID{room}, Timeline: &mautrix.FilterPart{Limit: 50}, Ephemeral: none, AccountData: none}}
}

// LogSyncFatal logs the error StartSync passed to fatal. A revoked token names the
// session file, which the user has to delete.
func LogSyncFatal(log zerolog.Logger, err error, session string) {
	if errors.Is(err, mautrix.MUnknownToken) {
		log.Error().Err(err).Msgf("the homeserver no longer accepts the token in %s (logged out?): delete "+
			"the file and run again to log in", session)
	} else {
		log.Error().Err(err).Msg("matrix sync stopped")
	}
}

// Notifier returns a function that posts text in room as a notice, best effort: it
// waits at most MatrixTimeout and only logs a failure.
func Notifier(room interface {
	Notice(ctx context.Context, text string) error
}, log zerolog.Logger) func(text string) {
	return func(text string) {
		nctx, cancel := context.WithTimeout(context.Background(), MatrixTimeout)
		defer cancel()
		if err := room.Notice(nctx, text); err != nil {
			log.Warn().Err(err).Str("text", text).Msg("posting the notice failed")
		}
	}
}
