package wa

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const aliceKey = "_@alice:hs_DEV_m.call"

// filmedRoom is a tiledRoom whose human has a camera and never hangs up in LiveKit.
type filmedRoom struct {
	tiledRoom
	cam testCamera
}

func (r *filmedRoom) JoinCall(context.Context, bridge.VideoMode) (bridge.MatrixCall, error) {
	return r, nil
}
func (r *filmedRoom) HungUp(string) bool { return false }
func (r *filmedRoom) Present(context.Context) (map[string]rtc.CallMember, error) {
	return map[string]rtc.CallMember{aliceKey: {Sender: "@alice:hs", Active: true}}, nil
}
func (r *filmedRoom) SendVideoTo(sink media.VideoSink) { r.cam.sink = sink }
func (r *filmedRoom) RequestKeyframe()                 { r.cam.request() }

// Your camera across a hold (D75) of a group video call (D74): the core, a real Leg and
// meowcaller's sender (fakeCall) in virtual time. No frame leaves during the hold, whatever the
// camera does meanwhile; after it the members get your picture from a key frame on, at once
// or as soon as your camera is back; and they are told that it is off and on only if it was.
func TestGroupVideoHold(t *testing.T) {
	for _, tc := range []struct {
		name string
		hold func(h *heldCall)
		back time.Duration // from the camera's return, or the hold's end if later, to the key frame
		want []string      // our camera's stanzas
	}{
		{"the camera sends on", func(h *heldCall) {
			h.film(10 * time.Second)
			h.member(true)
		}, 50 * time.Millisecond, nil},
		{"its frames stop, and are back before you", func(h *heldCall) {
			time.Sleep(8 * time.Second)
			h.film(2 * time.Second)
			h.member(true)
		}, 50 * time.Millisecond, []string{"stop video", "video enabled true"}},
		{"it ends, and is back before you", func(h *heldCall) {
			h.film(2 * time.Second)
			h.room.cam.sink.SetVideoActive(false)
			time.Sleep(6 * time.Second)
			h.room.cam.sink.SetVideoActive(true)
			h.film(2 * time.Second)
			h.member(true)
		}, 50 * time.Millisecond, []string{"stop video", "video enabled true"}},
		{"it ends, and is back after you", func(h *heldCall) {
			h.film(2 * time.Second)
			h.room.cam.sink.SetVideoActive(false)
			time.Sleep(8 * time.Second)
			h.member(true)
			time.Sleep(time.Second)
			h.room.cam.sink.SetVideoActive(true)
		}, 100 * time.Millisecond, []string{"stop video", "video enabled true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l, f := newFakeCallLeg(&fakeCall{video: true, group: true}, zerolog.Nop())
				l.setGroup(testLID)
				l.receive()
				h := &heldCall{f: f, events: make(chan *event.Event), room: &filmedRoom{
					tiledRoom: tiledRoom{done: make(chan struct{}), bound: make(chan struct{})},
					cam:       testCamera{aus: mainClip(t), want: true}}}
				out := make(chan bridge.Outcome, 1)
				dial := func(context.Context, bool) (bridge.OutboundLeg, error) { return l, nil }
				go func() {
					out <- bridge.RunOutbound(t.Context(), dial, h.room, h.events, bridge.CallOptions{Video: bridge.VideoCall, Log: zerolog.Nop()})
				}()
				synctest.Wait()
				l.groupState(meowcaller.GroupCallState{Participants: []meowcaller.GroupCallParticipant{
					participant(memberLID, memberPN, "connected", 1), participant(peerLID, peerPN, "connected", 2)}})
				l.mediaReady(time.Now())
				synctest.Wait()
				h.film(time.Second)
				if n := len(f.sent()); n != 20 {
					t.Fatalf("%d of 20 frames left before the hold", n)
				}

				h.member(false)
				before := len(f.sent())
				tc.hold(h)
				if n := len(f.sent()) - before; n != 0 {
					t.Errorf("%d frames left during the hold", n)
				}
				h.film(time.Second)
				keys := ""
				for _, p := range f.sent()[before:] {
					keys += map[bool]string{true: "I", false: "P"}[p.key]
				}
				if missing := time.Duration(20-len(keys)) * 50 * time.Millisecond; keys == "" || keys[0] != 'I' || missing > tc.back {
					t.Errorf("in the second after it left %s, want an IDR within %v and all after it", keys, tc.back)
				}
				got := slices.DeleteFunc(f.got(), func(c string) bool { return c != "stop video" && c != "video enabled true" })
				if !slices.Equal(got, tc.want) {
					t.Errorf("stanzas %q, want %q", got, tc.want)
				}
				if len(out) != 0 {
					t.Fatalf("the call ended: %s", (<-out).Reason)
				}
				_ = f.finish("their hangup", "hangup by peer")
				if o := <-out; o.Result != bridge.Answered || !o.Lost.IsZero() {
					t.Errorf("ended %s, lost %v", o.Result, o.Lost)
				}
			})
		})
	}
}

// heldCall is an answered call of filmedRoom's.
type heldCall struct {
	f      *fakeCall
	room   *filmedRoom
	events chan *event.Event
	rtp    uint32
}

// film sends the camera's frames, 20 a second, for d.
func (h *heldCall) film(d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); h.rtp += 4500 {
		h.room.cam.frame(h.rtp)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
	}
}

// member sends the human's membership, or its end.
func (h *heldCall) member(in bool) {
	key, content := aliceKey, map[string]any{}
	if in {
		content = map[string]any{"application": "m.call", "call_id": "", "scope": "m.room", "device_id": "DEV", "expires": 14400000}
	}
	h.events <- &event.Event{Type: rtc.CallMemberEventType, StateKey: &key, Sender: id.UserID("@alice:hs"),
		Timestamp: time.Now().UnixMilli(), Content: event.Content{Raw: content}}
	synctest.Wait()
}
