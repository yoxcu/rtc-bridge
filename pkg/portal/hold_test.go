package portal

import (
	"slices"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// A call that is held for the owner is still the room's call (D75): what they do meanwhile
// starts nothing, and their membership resumes it.
func TestHoldRejoin(t *testing.T) {
	for _, pause := range []bool{true, false} {
		e := newEnv(t, Config{HoldPauseMedia: pause})
		e.attach()
		leg := e.incoming(e.l, "CALL1", peerA, false)
		e.ghostJoined(t)
		waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
		e.ownerJoins(roomA)
		waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
		e.lost.Store(true)
		e.ownerLeaves(roomA)
		waitFor(t, "the hold", func() bool {
			return e.logs.line("nobody is left in the Matrix call and nobody hung up (yet): holding the WhatsApp call") != nil
		})

		if reply := e.call(roomA, owner); reply != replyInCall.text {
			t.Errorf("a command during the hold: %q", reply)
		}
		second := e.incoming(e.l, "CALL2", peerA, false)
		time.Sleep(20 * time.Millisecond)
		if got := second.calls(); len(got) != 0 { // it rings on the phones only
			t.Errorf("a second offer during the hold: %q", got)
		}
		e.ownerJoins(roomA)
		waitFor(t, "the resume", func() bool { return e.logs.line("back in the Matrix call: resuming the WhatsApp call") != nil })
		e.noDial(t)
		if got := slices.Contains(leg.calls(), "pause") && slices.Contains(leg.calls(), "resume"); got != pause {
			t.Errorf("hold_pause_media %v: the leg got %q", pause, leg.calls())
		}
		e.lost.Store(false)
		e.ownerLeaves(roomA)
		e.waitCallOver(roomA)
	}
}

// Back after the hold ended: that membership is no new call, and a later one is.
func TestHoldRejoinTooLate(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(leg *fakeLeg)
	}{
		{"the hold ended", func(*fakeLeg) {}},
		{"the contact hung up during it", func(leg *fakeLeg) { leg.end("hangup by peer") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{})
			e.h.t.hold, e.h.t.lateRejoin = 200*time.Millisecond, 400*time.Millisecond
			e.attach()
			leg := e.incoming(e.l, "CALL1", peerA, false)
			e.ghostJoined(t)
			waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
			e.ownerJoins(roomA)
			waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
			e.lost.Store(true)
			e.ownerLeaves(roomA)
			waitFor(t, "the hold", func() bool {
				return e.logs.line("nobody is left in the Matrix call and nobody hung up (yet): holding the WhatsApp call") != nil
			})
			tc.end(leg)
			e.waitCallOver(roomA)
			over := time.Now()
			e.ownerJoins(roomA)
			waitFor(t, "the notice", func() bool { return len(e.hs.notices(roomA, bot)) == 1 })
			if got := e.hs.notices(roomA, bot)[0]; got != noticeCallEnded.text {
				t.Errorf("notice %q", got)
			}
			if reply := e.call(roomA, owner); reply != noticeCallEnded.text {
				t.Errorf("a command in the window: %q", reply)
			}
			e.noDial(t)

			e.lost.Store(false)
			e.ownerLeaves(roomA)
			time.Sleep(time.Until(over.Add(450 * time.Millisecond)))
			e.ownerJoins(roomA)
			e.ghostJoined(t)
			e.dialled(t)
			e.ownerLeaves(roomA)
			e.waitCallOver(roomA)
		})
	}
}

// The contact hangs up while your media is lost, before your membership ended. Whatever comes
// of your client later, the leave or a rejoin, does not call them.
func TestLostMediaFarEnds(t *testing.T) {
	e := newEnv(t, Config{HoldPauseMedia: true})
	e.h.t.lateRejoin = 400 * time.Millisecond
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	e.ghostJoined(t)
	waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
	e.ownerJoins(roomA)
	waitFor(t, "the answer", func() bool { return slices.Contains(leg.calls(), "answer") })
	e.silent.Store(true)
	e.changed <- struct{}{}
	waitFor(t, "the pause", func() bool { return slices.Contains(leg.calls(), "pause") })
	leg.end("hangup by peer")
	e.waitCallOver(roomA)
	over := time.Now()
	e.silent.Store(false)

	e.ownerJoins(roomA) // back before the leave: the same membership
	e.noDial(t)
	if got := e.hs.notices(roomA, bot); len(got) != 0 {
		t.Errorf("notices for a membership that went on: %q", got)
	}
	e.ownerLeaves(roomA) // the leave, after the end
	e.ownerJoins(roomA)
	waitFor(t, "the notice", func() bool { return len(e.hs.notices(roomA, bot)) == 1 })
	if got := e.hs.notices(roomA, bot)[0]; got != noticeCallEnded.text {
		t.Errorf("notice %q", got)
	}
	e.noDial(t)

	e.ownerLeaves(roomA)
	time.Sleep(time.Until(over.Add(450 * time.Millisecond)))
	e.ownerJoins(roomA) // a new call
	e.ghostJoined(t)
	e.dialled(t)
	e.ownerLeaves(roomA)
	e.waitCallOver(roomA)
}
