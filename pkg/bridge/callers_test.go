package bridge

import (
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// The callers of m8-plan D46 (MatrixCall.For with Matrix.WithCallers): in a call for
// bob only, alice is a member who does not count. Her membership at our join does not
// stop the ring, her join does not dial, her decline does not end the ring, and once bob
// answered her leave ends nothing; bob's does. (Whom the ring mentions is
// TestMatrixForCallers'.)
func TestCallersOutbound(t *testing.T) {
	const bob = id.UserID("@bob:hs")
	r := newRun()
	r.call.callers = func(u id.UserID) bool { return u == bob }
	r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1, Active: true}}
	r.dialOut(options(), nil, nil)
	r.rang(t)
	r.events <- joined(alice, "_@alice:hs_DEV2_m.call")
	r.events <- decline(alice, notif)
	time.Sleep(20 * time.Millisecond)
	if r.dialled() != 0 || len(r.out) != 0 {
		t.Fatalf("alice dialled (%d) or ended the ring", r.dialled())
	}
	r.events <- joined(bob, "_@bob:hs_DEV_m.call")
	waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	r.accept(t)
	r.events <- left(alice, key1)
	time.Sleep(20 * time.Millisecond)
	if len(r.out) != 0 {
		t.Fatal("alice's leave ended the call")
	}
	r.events <- left(bob, "_@bob:hs_DEV_m.call")
	o := r.wait(t)

	check(t, o, Answered, "everyone left the Matrix call")
	checkCalls(t, "wa", r.wa.calls(), "play", "hangup everyone left the Matrix call")
}

// Inbound: alice's join does not answer WhatsApp and her decline does not reject it;
// bob's join answers.
func TestCallersInbound(t *testing.T) {
	const bob = id.UserID("@bob:hs")
	r := newRun()
	r.call.callers = func(u id.UserID) bool { return u == bob }
	r.start(options())
	r.rang(t)
	r.events <- joined(alice, key1)
	r.events <- decline(alice, notif)
	time.Sleep(20 * time.Millisecond)
	if calls := r.wa.calls(); slices.Contains(calls, "answer") || slices.Contains(calls, "reject") {
		t.Fatalf("alice acted for the call: wa calls %q", calls)
	}
	r.events <- joined(bob, "_@bob:hs_DEV_m.call")
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	r.wa.end("hung up by the peer")
	check(t, r.wait(t), Answered, "whatsapp: hung up by the peer")
}
