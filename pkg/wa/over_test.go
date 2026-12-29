package wa

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// GroupCallOver: nil without a running call; closed by WhatsApp's end of the call, or by its
// answer to our question if we missed that, but not by another call that takes its place.
func TestGroupCallOver(t *testing.T) {
	var ended atomic.Bool
	f, j, _ := rejoinFixture(t, func(callID string) waBinary.Node {
		if ended.Load() {
			n := inviteRoster("5", "invited")
			n.Attrs["call-id"], n.Attrs["call-creator"] = callID, peerLID
			for i := range n.GetChildren() {
				n.GetChildren()[i].Attrs["state"] = "invited"
			}
			return n
		}
		return running(callID)
	})
	offer := func(id string) { f.receive(f.offer(t, id, time.Now(), nil, inviteRoster("3", "invited"))) }
	closed := func(over <-chan struct{}, wait time.Duration) bool {
		select {
		case <-over:
			return true
		case <-time.After(wait):
			return false
		}
	}
	if f.sess.GroupCallOver(t.Context(), newGroup) != nil {
		t.Fatal("a channel without a running call")
	}
	offer("C1")
	over := f.sess.GroupCallOver(t.Context(), newGroup)
	offer("C2")
	f.receive(stanza("terminate", "C1", peerDev, waBinary.Attrs{"reason": groupCallEnded}))
	if over == nil || closed(over, 50*time.Millisecond) {
		t.Fatal("over while C2 runs")
	}
	f.receive(stanza("terminate", "C2", peerDev, waBinary.Attrs{"reason": groupCallEnded}))
	if !closed(over, 5*time.Second) {
		t.Fatal("WhatsApp's end is not seen")
	}
	offer("C3")
	over = f.sess.groupCallOver(t.Context(), newGroup, 10*time.Millisecond)
	for j.checks.Load() < 2 {
		time.Sleep(time.Millisecond)
	}
	if closed(over, 0) {
		t.Fatal("over while the server says that it runs")
	}
	ended.Store(true)
	if !closed(over, 5*time.Second) {
		t.Fatal("the server's answer is not seen")
	}
	if got := f.sess.runningIn(newGroup); got.callID != "" {
		t.Errorf("still running: %v", got)
	}
}

// Without targets DialGroup goes into the running call, and places none if it is over.
func TestDialGroupOnlyRunning(t *testing.T) {
	f, j, _ := rejoinFixture(t, running)
	dial := func() (*Leg, error) {
		return f.sess.DialGroup(context.Background(), newGroup, []types.JID{}, true, f.sess.log)
	}
	if l, err := dial(); l != nil || !errors.Is(err, errNoRunningCall) || len(j.take()) != 0 {
		t.Fatalf("no call: %v, %v", l, err)
	}
	f.receive(f.offer(t, "C1", time.Now(), nil, inviteRoster("3", "invited")))
	l, err := dial()
	if got := j.take(); err != nil || len(got) != 1 {
		t.Fatalf("running: %v, calls %q", err, got)
	}
	l.finish("test over")
}
