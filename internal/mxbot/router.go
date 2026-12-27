package mxbot

import (
	"context"
	"sync"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// Router hands the call room's events from /sync to the active call. It runs on the
// sync goroutine, so it never blocks and never panics (mautrix would end sync).
type Router struct {
	Room   id.RoomID
	Reject func(evt *event.Event) // answers a legacy m.call.invite; runs on its own goroutine
	// OnMessage, if set, gets the room's other messages, e.g. rtc-bridge's !call. It
	// runs on the sync goroutine, so it must not block.
	OnMessage func(evt *event.Event)
	Log       zerolog.Logger

	mu     sync.Mutex
	active chan<- *event.Event // nil while no call is active
}

// LegacyRejecter is a Router's Reject for cli: it answers the invite with
// m.call.reject and logs what the user should do instead.
func LegacyRejecter(cli *mautrix.Client, log zerolog.Logger) func(evt *event.Event) {
	return func(evt *event.Event) {
		rctx, cancel := context.WithTimeout(context.Background(), MatrixTimeout)
		defer cancel()
		if err := rtc.RejectLegacyInvite(rctx, cli, evt); err != nil {
			log.Warn().Err(err).Stringer("from", evt.Sender).Msg("rejecting a legacy call invite failed")
			return
		}
		log.Info().Stringer("from", evt.Sender).Msg("legacy call invite (m.call.invite) in the room: answered " +
			"with m.call.reject; join the room's call instead (Element Web: the Element Call option)")
	}
}

// SetActive makes ch the channel the call room's events go to; nil drops them.
func (r *Router) SetActive(ch chan<- *event.Event) {
	r.mu.Lock()
	r.active = ch
	r.mu.Unlock()
}

// Handle is the syncer's OnEvent. It gets the room's state section before its
// timeline (a gappy sync puts call.member changes in state) and forwards what the call
// acts on (bridge.Routed). Other messages go to OnMessage. The syncer has set each
// event's class and parsed the content, so the types compare with ==. To-device events
// (no room ID) and other rooms are ignored.
func (r *Router) Handle(_ context.Context, evt *event.Event) {
	if evt.RoomID != r.Room {
		return
	}
	switch {
	case evt.Type == event.CallInvite:
		go r.Reject(evt)
	case bridge.Routed(evt):
		r.forward(evt)
	case evt.Type == event.EventMessage:
		if r.OnMessage != nil {
			r.OnMessage(evt)
		}
	}
}

func (r *Router) forward(evt *event.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil {
		r.Log.Debug().Str("type", evt.Type.Type).Stringer("sender", evt.Sender).Msg("no active call; room event dropped")
		return
	}
	select {
	case r.active <- evt:
	default:
		r.Log.Warn().Str("type", evt.Type.Type).Stringer("sender", evt.Sender).Stringer("event_id", evt.ID).
			Msg("the call is not taking room events; one was dropped")
	}
}
