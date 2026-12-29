package wa

import (
	"context"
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

// tiledRoom is a bridge.MatrixRoom and its call: one human is in it from the start, and
// it takes the voice of everyone connected when a person is shown, as their tiles do.
type tiledRoom struct {
	done  chan struct{}
	bound chan struct{}
	taken int
}

func (r *tiledRoom) Notice(context.Context, string) error { return nil }
func (r *tiledRoom) JoinCall(context.Context, bridge.VideoMode) (bridge.MatrixCall, error) {
	return r, nil
}
func (r *tiledRoom) Play(media.Source)                                    {}
func (r *tiledRoom) AudioOut() media.Source                               { return media.NewMixer() }
func (r *tiledRoom) Hangup(string)                                        { close(r.done) }
func (r *tiledRoom) HandOver()                                            {}
func (r *tiledRoom) Done() <-chan struct{}                                { return r.done }
func (r *tiledRoom) EndReason() string                                    { return "" }
func (r *tiledRoom) Self() id.UserID                                      { return "@bot:hs" }
func (r *tiledRoom) For(user id.UserID) bool                              { return user == "@alice:hs" }
func (r *tiledRoom) ConnectMedia(context.Context, media.VideoCodec) error { return nil }
func (r *tiledRoom) Ring(context.Context, time.Duration) (id.EventID, error) {
	return "", nil
}
func (r *tiledRoom) Present(context.Context) (map[string]rtc.CallMember, error) {
	return map[string]rtc.CallMember{"alice": {Sender: "@alice:hs", Active: true}}, nil
}
func (r *tiledRoom) Bound() <-chan struct{}    { return r.bound }
func (r *tiledRoom) Heard() <-chan struct{}    { return nil }
func (r *tiledRoom) HungUp(string) bool        { return true }
func (r *tiledRoom) Lost(string) bool          { return false }
func (r *tiledRoom) Changes() <-chan struct{}  { return nil }
func (r *tiledRoom) Stats() bridge.MatrixStats { return bridge.MatrixStats{} }

func (r *tiledRoom) ShowPeople(p bridge.People) {
	for _, who := range p.Connected() {
		who.Take()
		r.taken++
	}
}

func (r *tiledRoom) RoomMember(id.UserID, bool) {}

var _ bridge.PeopleTarget = (*tiledRoom)(nil)

// The core's watchdog on a real Leg whose people all have tiles, in virtual time. The
// limits follow the call's kind (m8-plan D58): a group call's, and those of a 1:1 call to
// a group's one member (D51) from the roster on that adds someone. And a voice on a tile,
// also of a person who left right after it, is audio to it as one on the bot's track is
// (m8b-plan section 3).
func TestWatchdogWithTiles(t *testing.T) {
	member := deviceOf(memberLID, 1)
	both := []meowcaller.GroupCallParticipant{participant(memberLID, memberPN, "connected", 1),
		participant(peerLID, peerPN, "connected", 2)}
	for _, tc := range []struct {
		name    string
		group   bool
		becomes bool // a group call, 25 s after the answer
		tiles   int  // at the answer
		noMedia time.Duration
	}{
		{"1:1 call to the one member", false, false, 1, 30 * time.Second},
		{"1:1 call that becomes a group call", false, true, 1, GroupNoMediaTimeout},
		{"group call", true, false, 2, GroupNoMediaTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l, f := newFakeCallLeg(&fakeCall{}, zerolog.Nop())
				if tc.group {
					l.setGroup(testLID)
				} else {
					l.setMember(memberLID, testLID)
				}
				l.receive()
				roster := func(p ...meowcaller.GroupCallParticipant) {
					l.groupState(meowcaller.GroupCallState{Participants: p})
				}
				seq := uint16(0)
				say := func() {
					seq++
					f.onVoice(meowcaller.ParticipantAudioFrame{Sender: member.ToNonAD(), Device: member,
						SequenceNumber: seq, PCM: level60(0.1)})
				}

				room := &tiledRoom{done: make(chan struct{}), bound: make(chan struct{})}
				out := make(chan bridge.Outcome, 1)
				dial := func(context.Context, bool) (bridge.OutboundLeg, error) { return l, nil }
				go func() {
					out <- bridge.RunOutbound(t.Context(), dial, room, make(chan *event.Event),
						bridge.CallOptions{Video: bridge.VideoNone, Log: zerolog.Nop()})
				}()
				synctest.Wait()
				if tc.group {
					roster(both...) // which accepts
				} else {
					l.markAccepted()
				}
				synctest.Wait()
				if room.taken != tc.tiles {
					t.Fatalf("%d tiles, want %d", room.taken, tc.tiles)
				}
				runsFor := func(what string, d time.Duration) {
					t.Helper()
					time.Sleep(d)
					synctest.Wait()
					if len(out) != 0 {
						t.Fatalf("%s: ended: %s", what, (<-out).Reason)
					}
				}
				runsFor("silent since the answer", 25*time.Second)
				if tc.becomes {
					roster(both...)
				}
				runsFor("still silent", tc.noMedia-27*time.Second)
				say()
				if tc.group {
					roster(both[1]) // the speaker leaves
				}
				spoke := time.Now()
				runsFor("silent since the voice", tc.noMedia-2*time.Second)
				o := <-out
				if want := "watchdog: no WhatsApp audio for " + tc.noMedia.String(); o.Result != bridge.Answered || o.Reason != want {
					t.Errorf("ended %s: %s, want %s", o.Result, o.Reason, want)
				}
				if d := o.Ended.Sub(spoke); d < tc.noMedia || d > tc.noMedia+2*time.Second {
					t.Errorf("ended %s after the voice", d)
				}
			})
		})
	}
}
