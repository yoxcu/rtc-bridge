package portal

import (
	"context"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// keptCall is the bot's membership in a group portal whose call runs on without you (D91).
type keptCall struct {
	stop context.CancelFunc
	done chan struct{} // closed once the bot has left
}

// keepCall shows the group call that you hung up as running for as long as the others are in
// it, so that the room offers to join it: the bot joins the room's call again, with a
// membership alone. Not after a lost connection: your client may rejoin by itself, without a
// ring, which nothing would tell from your join then (awaitPress). It runs before callOver
// frees the room, as the next call's membership has the same state key.
func (h *Hub) keepCall(l *login, room Room, video bridge.VideoMode, out bridge.Outcome, log zerolog.Logger) {
	defer guard.Recover(log, nil)
	sess, ok := l.sess.(GroupSession)
	if !ok || !room.Group || !out.HungUp || l.ctx.Err() != nil {
		return
	}
	ctx, stop := context.WithTimeout(l.ctx, bridge.MaxCallDuration)
	over := sess.GroupCallOver(ctx, room.Peer)
	if over == nil {
		stop()
		return
	}
	user, device := h.identity(room)
	nobody := func(id.UserID) bool { return false }
	jctx, cancel := context.WithTimeout(ctx, requestTimeout)
	call, unmark, err := h.joinCall(jctx, l, room.ID, user, device, joinOptions{mode: video, callers: nobody},
		log.With().Str("leg", "kept").Logger())
	cancel()
	if err != nil {
		stop()
		log.Warn().Err(logid.MaskError(err)).Msg("showing the group call that goes on failed: the room shows it as ended")
		return
	}
	log.Info().Msg("the group call goes on without you: the room keeps showing it")
	k := &keptCall{stop: stop, done: make(chan struct{})}
	h.mu.Lock()
	h.kept[room.ID] = k
	h.mu.Unlock()
	l.wg.Add(1) // the caller still holds one
	go func() {
		defer l.wg.Done()
		defer close(k.done)
		defer guard.Recover(log, nil)
		defer stop()
		why := "the group call is over"
		select {
		case <-over:
		case <-ctx.Done():
			why = "the group call is not shown any more"
		}
		h.mu.Lock()
		if h.kept[room.ID] == k {
			delete(h.kept, room.ID)
		}
		h.mu.Unlock()
		call.Hangup(why)
		unmark()
		log.Info().Str("why", why).Msg("the bot left the room's call")
	}()
}

// dropKept makes the bot leave room's kept call, if there is one, and waits for it: a call of
// ours joins there now.
func (h *Hub) dropKept(room id.RoomID) {
	h.mu.Lock()
	k := h.kept[room]
	h.mu.Unlock()
	if k != nil {
		k.stop()
		<-k.done
	}
}
