package portal

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// groupCall starts `!wa call` in roomG, where two of the group's three members have a ghost,
// and returns the bot's call.
func groupCall(t *testing.T) (*env, *fakeCall) {
	t.Helper()
	e := newGroupEnv(t, groupCalls(true), false)
	e.res.members = map[string]id.UserID{membersG[0]: ghostA, membersG[1]: ghostB}
	if reply := e.call(roomG, owner); reply != replyGroupRing {
		t.Fatalf("reply %q", reply)
	}
	c := e.ghostJoined(t)
	if c.cli.UserID != bot || c.people == nil {
		t.Fatalf("%s joined, with a way to join its people: %v; want the bot with one", c.cli.UserID, c.people != nil)
	}
	return e, c
}

// A group call's person joins as their ghost in the room (m8b-plan D66): its call device,
// with the mode the bridge asks for, for nobody, without people of its own, marked for the
// sweep until unmark. A DM portal's call has no people.
func TestGroupPersonJoins(t *testing.T) {
	e, bots := groupCall(t)
	call, unmark, err := bots.people(t.Context(), membersG[0], bridge.VideoBridged)
	if err != nil {
		t.Fatal(err)
	}
	c := e.ghostJoined(t)
	if call != bridge.MatrixCall(c) || c.cli.UserID != ghostA || c.cli.DeviceID != GhostDevice ||
		c.mode != bridge.VideoBridged || c.people != nil {
		t.Errorf("joined as %s %s with %v, people %v", c.cli.UserID, c.cli.DeviceID, c.mode, c.people != nil)
	}
	for _, u := range []id.UserID{owner, carol, bot, ghostB} {
		if c.For(u) {
			t.Errorf("a person's tile is for %s", u)
		}
	}
	if len(e.ghostState(roomG, ghostA)) == 0 {
		t.Error("the ghost has no membership")
	}
	marked := func() (users []id.UserID) {
		for _, m := range e.kv.markers(t) {
			if m.Room != roomG {
				t.Errorf("marker %+v", m)
			}
			users = append(users, m.User)
		}
		return users
	}
	if got := marked(); len(got) != 2 || got[1] != ghostA {
		t.Errorf("markers of %v, want the bot's and the ghost's", got)
	}
	call.Hangup("left the call")
	unmark()
	if got := marked(); len(got) != 1 || got[0] != bot {
		t.Errorf("markers of %v after the tile, want the bot's", got)
	}

	e.h.Detach(e.l.key)
	e.waitCallOver(roomG)
	e.attach()
	leg := e.incoming(e.l, "CALL1", peerA, false)
	if c := e.ghostJoined(t); c.people != nil {
		t.Error("a DM portal's call has people")
	}
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
	e.groupLogClean(t)
}

// Who has no ghost has no tile, and that is no failure (bridge.ErrNoGhost): the Resolver
// knows none, a voice without a name, and the second of two people with one ghost, until
// the first one's tile is gone. A failed lookup is another error, tried again.
func TestGroupPersonNoGhost(t *testing.T) {
	e, bots := groupCall(t)
	ctx := t.Context()
	for _, person := range []string{membersG[2], "", "@lid", "not.a.valid.jid@lid"} {
		if _, _, err := bots.people(ctx, person, bridge.VideoNone); !errors.Is(err, bridge.ErrNoGhost) {
			t.Errorf("person %q: %v, want ErrNoGhost", person, err)
		}
	}
	number := "4917300000001@s.whatsapp.net" // the same ghost as membersG[0]
	e.res.mu.Lock()
	e.res.members[number] = ghostA
	e.res.mu.Unlock()
	call, unmark, err := bots.people(ctx, membersG[0], bridge.VideoNone)
	if err != nil {
		t.Fatal(err)
	}
	e.ghostJoined(t)
	if _, _, err := bots.people(ctx, number, bridge.VideoNone); !errors.Is(err, bridge.ErrNoGhost) {
		t.Errorf("a second person with the ghost: %v, want ErrNoGhost", err)
	}
	if line := e.logs.line("two people of the call have the same ghost: the second one gets no tile"); line["level"] != "warn" {
		t.Errorf("the second person's line %v", line)
	}
	if n := len(e.hs.stateSent(roomG, rtc.CallMemberType)); n != 2 {
		t.Errorf("%d memberships sent, want the bot's and one ghost's", n)
	}
	call.Hangup("left the call")
	unmark()
	if _, unmark, err := bots.people(ctx, number, bridge.VideoNone); err != nil {
		t.Errorf("the second person once the ghost is free: %v", err)
	} else {
		e.ghostJoined(t).Hangup("left the call")
		unmark()
	}

	e.res.mu.Lock()
	e.res.err = errors.New("database is locked")
	e.res.mu.Unlock()
	if _, _, err := bots.people(ctx, membersG[1], bridge.VideoNone); err == nil || errors.Is(err, bridge.ErrNoGhost) {
		t.Errorf("a failed lookup: %v", err)
	}
	e.res.mu.Lock()
	e.res.err = nil
	e.res.mu.Unlock()
	e.h.Detach(e.l.key)
	e.waitCallOver(roomG)
	e.groupLogClean(t)
}

// A person's join that fails or is given up leaves nothing behind: no marker, and the ghost
// free for the retry.
func TestGroupPersonJoinFails(t *testing.T) {
	e, bots := groupCall(t)
	person := membersG[0]
	fail := errors.New("no")
	join := e.h.join
	e.h.join = func(context.Context, *mautrix.Client, id.RoomID, joinOptions, zerolog.Logger) (bridge.MatrixCall, error) {
		return nil, fail
	}
	if _, _, err := bots.people(t.Context(), person, bridge.VideoNone); !errors.Is(err, fail) {
		t.Fatalf("error %v", err)
	}
	e.h.join = join

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	e.hs.setHold(func(r hsReq) {
		if r.Method == http.MethodPut && r.User == ghostA && strings.Contains(r.Path, "/state/"+rtc.CallMemberType+"/") {
			cancel()
			<-release
		}
	})
	start := time.Now()
	if _, _, err := bots.people(ctx, person, bridge.VideoNone); !errors.Is(err, context.Canceled) {
		t.Errorf("a join given up: %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("giving the join up took %v", d)
	}
	close(release)
	e.hs.setHold(nil)
	if ms := e.kv.markers(t); len(ms) != 1 || ms[0].User != bot {
		t.Errorf("markers %+v, want the bot's alone", ms)
	}
	_, unmark, err := bots.people(t.Context(), person, bridge.VideoNone)
	if err != nil {
		t.Fatalf("the retry: %v", err)
	}
	e.ghostJoined(t).Hangup("left the call")
	unmark()
	e.h.Detach(e.l.key)
	e.waitCallOver(roomG)
}

// onePerson is a call's People with one person, who is always there.
type onePerson struct{ id string }

func (p onePerson) SendVideoTo(media.VideoSink) {}
func (p onePerson) RequestKeyframe()            {}

func (p onePerson) People() bridge.People      { return p }
func (p onePerson) Connected() []bridge.Person { return []bridge.Person{p} }
func (p onePerson) Changed() <-chan struct{}   { return nil }
func (p onePerson) ID() string                 { return p.id }
func (p onePerson) Number() int                { return 1 }
func (p onePerson) Take() media.Source         { return media.NewMixer() }
func (p onePerson) Return()                    {}

// Hub.join, New's own, hands the options' people and their mode to the call: showing one
// asks for their join with it.
func TestGroupJoinPeople(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	e.realGroup = make(chan bridge.MatrixCall, 1)
	cli, err := e.h.callClient(t.Context(), bot, BotDevice)
	if err != nil {
		t.Fatal(err)
	}
	asked := make(chan string, 1)
	call, err := e.h.join(t.Context(), cli, roomG, joinOptions{mode: bridge.VideoNone, peopleVideo: bridge.VideoCall,
		people: func(_ context.Context, person string, video bridge.VideoMode) (bridge.MatrixCall, func(), error) {
			asked <- person + " " + video.String()
			return nil, nil, bridge.ErrNoGhost
		}}, e.h.log)
	if err != nil {
		t.Fatal(err)
	}
	defer call.Hangup("test over")
	call.(bridge.PeopleTarget).ShowPeople(onePerson{"P1"})
	select {
	case p := <-asked:
		if want := "P1 " + bridge.VideoCall.String(); p != want {
			t.Errorf("asked for %q, want %q", p, want)
		}
	case <-time.After(5 * time.Second):
		t.Error("nobody was asked for")
	}
}

// The sweep of a killed group call: every membership is tried, and a failure costs one
// notice in the room, not one per person, which names nobody's number.
func TestSweepNoticePerRoom(t *testing.T) {
	e := newEnv(t, groupCalls(true))
	e.res.rooms[roomG] = Room{ID: roomG, Owner: owner, Peer: groupG, Group: true, Name: groupName}
	e.hs.groupPortal(roomG, false)
	users := []id.UserID{bot, ghostA, ghostB}
	e.h.d.NewClient = func(u id.UserID) *mautrix.Client {
		cli := e.client(u)
		if u != bot {
			// The request gets no answer: its error holds the URL, and that the ghost's number.
			cli.HomeserverURL.Host = "127.0.0.1:1"
		}
		return cli
	}
	var ms []marker
	for i, u := range users {
		device := GhostDevice
		if u == bot {
			device = BotDevice
		}
		key := rtc.StateKey(u, device, "10")
		e.hs.mu.Lock()
		e.hs.setState(roomG, rtc.CallMemberType, key, u, rtc.MemberContent(u, device, "https://lk.hs", roomG, rtc.IntentAudio))
		e.hs.mu.Unlock()
		ms = append(ms, marker{Room: roomG, User: u, Device: device, ID: string(rune('1' + i))})
	}
	ms = append(ms, marker{Room: roomA, User: ghostA, Device: GhostDevice, ID: "9"})
	e.kv.setMarkers(t, ms...)
	e.attach()
	if c := e.hs.content(roomG, rtc.CallMemberType, rtc.StateKey(bot, BotDevice, "10")); len(c) != 0 {
		t.Errorf("the bot's membership %v after the sweep", c)
	}
	if got := e.logs.lines("clearing a call membership left over from the last run failed"); len(got) != 3 {
		t.Errorf("%d failures logged, want the ghosts' three", len(got))
	}
	for _, room := range []id.RoomID{roomG, roomA} {
		got := e.hs.notices(room, bot)
		if len(got) != 1 || !strings.HasPrefix(got[0], "Ending a WhatsApp call left over from a restart failed: ") {
			t.Fatalf("%s: notices %q, want one", room, got)
		}
		if strings.Contains(got[0], "49173") || !strings.Contains(got[0], "pn-"+logid.Hash("4917300000001")) {
			t.Errorf("%s: the notice %q, want the ghost's number masked", room, got[0])
		}
	}
	if left := e.kv.markers(t); len(left) != 0 {
		t.Errorf("markers left %+v", left)
	}
	e.groupLogClean(t)
}
