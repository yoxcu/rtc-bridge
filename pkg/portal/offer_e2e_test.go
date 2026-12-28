//go:build e2e

package portal

// The local e2e of a group call that someone else starts (D76, tests/m8i/e2e.sh), in
// TestE2ETiles' room G with its people and its ears: the hub, Synapse, lk-jwt and LiveKit are
// real, the WhatsApp leg is fake. What our answer and our leaving do on WhatsApp is not tested
// here: only the test device can show it (docs/m8.md block 2i).

import (
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

func TestE2EOffer(t *testing.T) {
	e := newTilesEnv(t)
	e.setupRooms(t, "A")
	x := e.newHub(t, e.as.NewMautrixClient, nil, nil)
	start := time.Now()
	t.Run("ring, alice is no answer, yours is; three tiles, a late joiner, the caller leaves, you leave",
		func(t *testing.T) { e.testOfferAnswered(t, x) })
	t.Run("31 people are in the call when you answer", func(t *testing.T) {
		r := e.offerCall(t, x, "E2E-O-31", tilesMost, tilesMost)
		r.answer(t)
		for i := range tilesMost {
			r.onTile(t, i, 60*time.Second)
		}
		t.Logf("MEASURED the last tile is heard %v after the answer", time.Since(r.accepted).Round(10*time.Millisecond))
		r.clean(t, 5*time.Second, upTo(tilesMost), nil)
		r.end(t, tilesMost, 0, 1)
	})
	t.Run("declined", func(t *testing.T) {
		e.testOfferUnanswered(t, x, "E2E-O-DECLINE", "Declined WhatsApp call from ", []string{"reject"},
			func(_ *tilesRun, ring e2eRing) { e.decline(t, e.rooms["G"].ID, ring.ID) })
	})
	t.Run("the caller hangs up", func(t *testing.T) {
		e.testOfferUnanswered(t, x, "E2E-O-GONE", "Missed WhatsApp call from ", nil,
			func(r *tilesRun, _ e2eRing) { r.leg.end("group_call_ended") })
	})
	t.Run("answered on the phone", func(t *testing.T) {
		e.testOfferUnanswered(t, x, "E2E-O-PHONE", "WhatsApp call from "+e2eGroupName+" answered on another device", nil,
			func(r *tilesRun, _ e2eRing) { r.leg.end(bridge.AnsweredElsewhere) })
	})
	t.Run("rung out, a late answer, !wa call after it", func(t *testing.T) { e.testOfferRungOut(t, x) })
	t.Run("offered again: answered; the call ends; another one while you are still in Element's",
		func(t *testing.T) { e.testOfferAgain(t, x) })
	t.Run("a video call of others rings as one", func(t *testing.T) { e.testOfferVideo(t, x) })
	t.Run("not bridged: calls off, a shared portal", func(t *testing.T) { e.testOfferRefused(t, x) })
	t.Run("your connection lost: back in the hold; then for good, and the next call does not ring", func(t *testing.T) {
		e.testOfferLost(t, x)
	})
	x.h.Detach(x.l.key)
	e.cur.Store(nil)
	t.Run("killed in the call: the sweep, and the next call rings", func(t *testing.T) { e.testOfferKilled(t) })
	t.Run("not listed", func(t *testing.T) {
		e.groupCalls = GroupCalls{}
		x := e.newHub(t, e.as.NewMautrixClient, nil, nil)
		e.offerRefused(t, x, "E2E-O-UNLISTED", "group calls are not switched on for this account")
		x.h.Detach(x.l.key)
	})
	t.Run("the log rule", func(t *testing.T) { e.testGroupLogRule(t, x, start) })
}

// offerLeg is the leg of a call in G that people of members' first in are in already.
func (e *e2eEnv) offerLeg(members, in int) *e2eLeg {
	var who []string
	for i := range members {
		who = append(who, tilesPerson(i))
	}
	leg := newE2EGroupLeg(e.clip, who, tilesVoice, nil)
	leg.people.enter(leg.people.all[:in]...)
	return leg
}

// offerCall has someone else's group call ring in G: members people, the first in of them in
// the call.
func (e *e2eEnv) offerCall(t *testing.T, x *e2eHub, callID string, members, in int) *tilesRun {
	t.Helper()
	r, _ := e.offerRing(t, x, callID, false, members, in)
	return r
}

func (e *e2eEnv) offerRing(t *testing.T, x *e2eHub, callID string, video bool, members, in int) (*tilesRun, e2eRing) {
	t.Helper()
	leg := e.offerLeg(members, in)
	r := &tilesRun{e: e, x: x, start: time.Now(), leg: leg, people: leg.people.all}
	x.offerLeg(t, callID, e2eGroupJID, video, leg)
	if !x.h.Bridged(loginA, callID) {
		t.Fatal("not recorded as bridged")
	}
	ring := e.waitRing(t, r.start)
	t.Logf("MEASURED bob is rung %v after the offer", time.Since(r.start).Round(10*time.Millisecond))
	intent := rtc.IntentAudio
	if video { // as group video is on here (newTilesEnv)
		intent = rtc.IntentVideo
	}
	e.checkGroupRing(t, ring, intent)
	r.onlyTheBot(t)
	return r, ring
}

// onlyTheBot checks that no person has been shown in this call, and that WhatsApp was told
// nothing.
func (r *tilesRun) onlyTheBot(t *testing.T) {
	t.Helper()
	for i := range r.people {
		times := r.e.shown(r.e.rooms["G"].ID, r.e.ghostID(i))
		if n := len(times); n > 0 && (n%2 == 1 || times[n-1].After(r.start)) {
			t.Errorf("person %d was shown", i)
		}
	}
	if got := r.told(); len(got) != 0 {
		t.Errorf("WhatsApp was told %q", got)
	}
}

// told are the leg's calls that reach WhatsApp or drop the call.
func (r *tilesRun) told() []string {
	return slices.DeleteFunc(r.leg.calls(), func(s string) bool { return s == "play nil" })
}

// answer is bob's join, with media; it returns once he hears someone.
func (r *tilesRun) answer(t *testing.T) {
	t.Helper()
	joined := time.Now()
	r.bob = r.e.attend(t, r.e.human, r.e.rooms["G"].ID, "E2ERAW", e2eHumanHz)
	r.answered(t, joined)
}

// answered waits for the answer to a join at joined, and until r.bob hears the first person.
func (r *tilesRun) answered(t *testing.T, joined time.Time) {
	t.Helper()
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(r.leg.calls(), "answer") })
	e2eWaitFor(t, "the first person's voice", 20*time.Second, func() bool {
		return r.bob.hears(r.e.botIdentity(), 0) || r.bob.hears(r.e.ghostID(0), 0)
	})
	r.accepted = time.Now()
	t.Logf("MEASURED the first person is heard %v after the join began", r.accepted.Sub(joined).Round(10*time.Millisecond))
}

// ended checks the bot's one notice of the call.
func (r *tilesRun) ended(t *testing.T, want string) {
	t.Helper()
	r.e.checkLeft(t, r.e.rooms["G"].ID, r.e.botID, BotDevice)
	r.e.checkGroupEnd(t, r.e.rooms["G"].ID, r.start, want)
}

const offerEnded = "WhatsApp call from " + e2eGroupName + " ended after "

func (e *e2eEnv) testOfferAnswered(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	r := e.offerCall(t, x, "E2E-O-1", 4, 2)
	e.checkGroupLevels(t, g.ID)

	alice := e.attend(t, e.second, g.ID, "E2ESECOND", e2eSecondHz)
	other := x.offer(t, "E2E-O-1TO1", e.rooms["A"].Peer, false)
	if line := e.lastLine(t, notBridged); x.h.Bridged(loginA, "E2E-O-1TO1") || line["why"] != "another call is active" {
		t.Errorf("a contact's call while the group's rings: %v", line)
	}
	r.leg.people.enter(r.people[2]) // answers before us
	time.Sleep(4 * time.Second)
	r.onlyTheBot(t)

	r.answer(t)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	t.Logf("MEASURED the last of three tiles is heard %v after that", time.Since(r.accepted).Round(10*time.Millisecond))
	r.clean(t, 5*time.Second, upTo(3), nil)
	r.lost(t, upTo(3), r.accepted, 600*time.Millisecond)
	for i := range 3 {
		if !alice.hears(e.ghostID(i), i) {
			t.Errorf("alice does not hear person %d", i)
		}
	}

	late := time.Now()
	r.leg.people.enter(r.people[3])
	r.onTile(t, 3, 10*time.Second)
	t.Logf("MEASURED a late joiner is heard after %v", time.Since(late).Round(10*time.Millisecond))
	r.clean(t, 4*time.Second, upTo(4), nil)

	r.leg.people.exit(r.people[0]) // the caller; the call goes on
	e2eWaitFor(t, "the caller's tile to go", 15*time.Second, func() bool { _, in := r.memberEvent(t, 0); return !in })
	r.clean(t, 4*time.Second, []int{1, 2, 3}, nil)
	r.lost(t, []int{1, 2}, late, 300*time.Millisecond)

	alice.leave()
	time.Sleep(2 * time.Second)
	if got := r.told(); !slices.Equal(got, []string{"answer"}) {
		t.Errorf("before you left WhatsApp was told %q", got)
	}
	r.end(t, 4, 0, 1)
	r.ended(t, offerEnded)
	if got := r.told(); !slices.Equal(got, []string{"answer", "hangup everyone left the Matrix call"}) {
		t.Errorf("WhatsApp was told %q", got)
	}
	if n := len(r.leg.people.Connected()); n != 3 {
		t.Errorf("%d people are left in the WhatsApp call, want 3", n)
	}
	if x.sess.dials.Load() != 0 || x.sess.rosterReads.Load() != 0 || len(other.calls()) != 0 {
		t.Error("something was dialled or read, or the contact's call was touched")
	}
}

// testOfferUnanswered: end ends the ring; the notice begins with want, and WhatsApp was told
// told.
func (e *e2eEnv) testOfferUnanswered(t *testing.T, x *e2eHub, callID, want string, told []string, end func(*tilesRun, e2eRing)) {
	r, ring := e.offerRing(t, x, callID, false, 3, 1)
	time.Sleep(time.Second)
	end(r, ring)
	x.idle(t, e.rooms["G"].ID, 15*time.Second)
	if got := r.told(); !slices.Equal(got, told) {
		t.Errorf("WhatsApp was told %q, want %q", got, told)
	}
	r.leg.mu.Lock()
	r.leg.log = nil
	r.leg.mu.Unlock()
	r.onlyTheBot(t)
	if !strings.Contains(want, e2eGroupName) {
		want += e2eGroupName
	}
	r.ended(t, want)
	e.checkTiles(t, r.start, 0, 0)
	time.Sleep(e2ePause)
}

// testOfferRungOut: our ring ends by itself, which drops the call. A late answer gets the
// bot's notice, which does not say that the call is over, and nothing is answered or dialled;
// `!wa call` right after it is refused as well.
func (e *e2eEnv) testOfferRungOut(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	x.h.t.ring, x.h.t.lateAnswer = 5*time.Second, LateAnswerWindow // read by the call's goroutine, started after this
	defer func() { x.h.t.ring, x.h.t.lateAnswer = bridge.MaxRingTimeout, e2eLateAnswer }()
	e.testOfferUnanswered(t, x, "E2E-O-OUT", "Missed WhatsApp call from ", []string{"drop"},
		func(*tilesRun, e2eRing) {}) // waits for the end
	late := time.Now()
	key, _ := e.rawJoin(t, g.ID)
	e2eWaitFor(t, "the late notice", 10*time.Second, func() bool { return len(e.notices(t, g.ID, e.botID, late)) > 0 })
	if got, want := e.notices(t, g.ID, e.botID, late), noticeGroupCallEnded("!wa", false).text; !slices.Equal(got, []string{want}) {
		t.Errorf("bot notices %q, want %q", got, want)
	}
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != noticeGroupCallEnded("!wa", false).text {
		t.Errorf("!wa call right after: %q", got)
	}
	e.rawLeave(t, g.ID, key)
	if j := e.memberJoins(t, g.ID, e.botID, late); len(j) != 0 || x.sess.dials.Load() != 0 {
		t.Error("the late answer started something")
	}
	x.aMinuteOn(t, e, g.ID)
	time.Sleep(e2ePause)
}

// testOfferAgain: a call that rang out is offered again: a new ring, which bob answers. Then
// the WhatsApp call ends: bot and tiles leave, bob stays in Element's call, so the next call
// does not ring. Nor does the one after bob leaves: his client may be back by itself.
func (e *e2eEnv) testOfferAgain(t *testing.T, x *e2eHub) {
	g := e.rooms["G"]
	x.h.t.ring = 3 * time.Second
	first := e.offerCall(t, x, "E2E-O-AGAIN", 3, 1)
	x.idle(t, g.ID, 15*time.Second)
	x.h.t.ring = bridge.MaxRingTimeout
	if got := first.told(); !slices.Equal(got, []string{"drop"}) {
		t.Errorf("rung out: WhatsApp was told %q", got)
	}
	time.Sleep(e2ePause)

	r := e.offerCall(t, x, "E2E-O-AGAIN", 3, 2)
	r.answer(t)
	r.onTile(t, 0, 20*time.Second)
	r.onTile(t, 1, 20*time.Second)
	r.leg.end("group_call_ended")
	x.idle(t, g.ID, 15*time.Second)
	r.ended(t, offerEnded)
	e2eWaitFor(t, "the tiles to go", 10*time.Second, func() bool { return slices.Equal(e.active(t), []id.UserID{e.human.UserID}) })
	if got := r.told(); !slices.Equal(got, []string{"answer"}) {
		t.Errorf("the call ended by itself: WhatsApp was told %q", got)
	}

	next := e.offerLeg(3, 1)
	start := time.Now()
	x.offerLeg(t, "E2E-O-INCALL", e2eGroupJID, false, next)
	e.notRung(t, x, start, next, bridge.AlreadyInCall)

	r.bob.leave()
	x.noneIn(t, e, g.ID)
	time.Sleep(e2ePause)
	next, start = e.offerLeg(3, 1), time.Now()
	x.offerLeg(t, "E2E-O-LEFT", e2eGroupJID, false, next)
	e.notRung(t, x, start, next, notRungRejoin)
	x.aMinuteOn(t, e, g.ID)
	time.Sleep(e2ePause)
}

// noneIn waits until the hub knows that bob is out of room's Element call.
func (x *e2eHub) noneIn(t *testing.T, e *e2eEnv, room id.RoomID) {
	t.Helper()
	e2eWaitFor(t, "bob's leave", 20*time.Second, func() bool {
		x.h.mu.Lock()
		defer x.h.mu.Unlock()
		for _, m := range x.h.members[room] {
			if m.active && m.sender == e.human.UserID {
				return false
			}
		}
		return true
	})
}

// aMinuteOn has the hub forget what keeps it from ringing room for a while after bob left it.
func (x *e2eHub) aMinuteOn(t *testing.T, e *e2eEnv, room id.RoomID) {
	t.Helper()
	x.noneIn(t, e, room)
	x.h.mu.Lock()
	defer x.h.mu.Unlock()
	delete(x.h.late, room)
	for key, m := range x.h.members[room] {
		m.left = time.Time{}
		x.h.members[room][key] = m
	}
}

// notRung checks that the call offered at start on leg does not ring: the bot says why without
// joining, and the call is dropped.
func (e *e2eEnv) notRung(t *testing.T, x *e2eHub, start time.Time, leg *e2eLeg, why bridge.NotRung) {
	t.Helper()
	g := e.rooms["G"]
	x.idle(t, g.ID, 15*time.Second)
	want := "Incoming WhatsApp call from " + e2eGroupName + ". Use the WhatsApp app to answer: " + string(why)
	e2eWaitFor(t, "the bot's notice", 10*time.Second, func() bool { return len(e.notices(t, g.ID, e.botID, start)) > 0 })
	if got := e.notices(t, g.ID, e.botID, start); !slices.Equal(got, []string{want}) {
		t.Errorf("bot notices %q, want %q", got, want)
	}
	if r, j := e.ringsIn(t, g.ID, start), e.memberJoins(t, g.ID, e.botID, start); len(r) != 0 || len(j) != 0 {
		t.Errorf("%d rings, %d joins of the bot's; want none", len(r), len(j))
	}
	if got := (&tilesRun{leg: leg}).told(); !slices.Equal(got, []string{"drop"}) {
		t.Errorf("WhatsApp was told %q", got)
	}
}

// testOfferVideo (D84): a video call that others start is bridged, with a video ring.
func (e *e2eEnv) testOfferVideo(t *testing.T, x *e2eHub) {
	r, ring := e.offerRing(t, x, "E2E-O-VIDEO", true, 3, 1)
	if line := e.lastLine(t, "incoming call: bridging it into the portal"); line["video"] != true || line["people_video_mode"] != "call" {
		t.Errorf("offer line %v", line)
	}
	e.decline(t, e.rooms["G"].ID, ring.ID)
	x.idle(t, e.rooms["G"].ID, 15*time.Second)
	if got := r.told(); !slices.Equal(got, []string{"reject"}) {
		t.Errorf("WhatsApp was told %q", got)
	}
	r.ended(t, "Declined WhatsApp call from "+e2eGroupName)
	time.Sleep(e2ePause)
}

func (e *e2eEnv) testOfferRefused(t *testing.T, x *e2eHub) {
	e.res.mu.Lock()
	e.res.inboundErr = ErrSharedPortal
	e.res.mu.Unlock()
	e.offerRefused(t, x, "E2E-O-SHARED", ErrSharedPortal.Error())
	e.res.mu.Lock()
	e.res.inboundErr = nil
	e.res.mu.Unlock()
	e.setting(t, x, "off")
	e.offerRefused(t, x, "E2E-O-OFF", "calls are off for this account")
}

// offerRefused: a call that is not bridged leaves G and WhatsApp alone, and one line.
func (e *e2eEnv) offerRefused(t *testing.T, x *e2eHub, callID, why string) {
	t.Helper()
	leg, start := e.offerLeg(3, 1), time.Now()
	x.offerLeg(t, callID, e2eGroupJID, false, leg)
	if x.h.Bridged(loginA, callID) {
		t.Errorf("%s: bridged", callID)
	}
	if line := e.lastLine(t, notBridged); line["call_id"] != callID || line["why"] != why {
		t.Errorf("%s: line %v, want why=%q", callID, line, why)
	}
	time.Sleep(2 * time.Second)
	if tl := e.timeline(t, e.rooms["G"].ID, start); len(tl) != 0 {
		t.Errorf("%s: %d events in G, the first a %s", callID, len(tl), tl[0].Type.Type)
	}
	if got := leg.calls(); len(got) != 0 {
		t.Errorf("%s: the leg got %q", callID, got)
	}
}

// testOfferLost: bob (lk-test) is cut off in the answered call until after his membership
// ended. The call is held with everyone's tile and voice, which alice hears; he comes back by
// himself and WhatsApp hears him again. Cut off for good, the call ends after the hold; the
// next one within LateRejoinWindow does not ring, since his client may still come back.
func (e *e2eEnv) testOfferLost(t *testing.T, x *e2eHub) {
	const holding, resumed = "nobody is left in the Matrix call and nobody hung up (yet): holding the WhatsApp call",
		"back in the Matrix call: resuming the WhatsApp call"
	g := e.rooms["G"]
	r := e.offerCall(t, x, "E2E-O-LOST", 3, 3)
	alice := e.attend(t, e.second, g.ID, "E2ESECOND", e2eSecondHz)
	r.bob = alice // who hears
	joined := time.Now()
	l := e.lkTestIn(t, g.ID, e.password, e2eHumanHz, e.dir(t, "offer-lost"), 5*time.Minute, "-session",
		filepath.Join(e.workdir, "human-session.json"), "-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	r.answered(t, joined)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	heard := func() bool {
		rec := r.leg.recorded()
		return len(rec) >= 16000 && e2eGoertzel(rec[len(rec)-16000:], e2eHumanHz) >= 0.1
	}
	e2eWaitFor(t, "bob's voice at WhatsApp", 20*time.Second, heard)

	held, back := len(e.logs.lines(holding)), len(e.logs.lines(resumed))
	lost := time.Now()
	if err := l.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	defer l.cmd.Process.Signal(syscall.SIGCONT)
	e2eWaitFor(t, "the hold", 40*time.Second, func() bool { return len(e.logs.lines(holding)) > held })
	t.Logf("MEASURED held %.1f s after the loss", time.Since(lost).Seconds())
	if heard() {
		t.Error("WhatsApp still hears bob")
	}
	r.clean(t, 5*time.Second, upTo(3), nil)
	if err := l.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	network := time.Now()
	e2eWaitFor(t, "the resume", 25*time.Second, func() bool { return len(e.logs.lines(resumed)) > back })
	e2eWaitFor(t, "bob's voice again", 25*time.Second, heard)
	t.Logf("MEASURED WhatsApp hears bob %.1f s after his network is back", time.Since(network).Seconds())
	r.lost(t, upTo(3), lost.Add(-time.Second), 500*time.Millisecond)
	if got := r.told(); !slices.Equal(got, []string{"answer"}) {
		t.Errorf("WhatsApp was told %q", got)
	}

	lost = time.Now()
	l.cmd.Process.Kill()
	x.idle(t, g.ID, 75*time.Second)
	t.Logf("MEASURED over %.1f s after the loss for good", time.Since(lost).Seconds())
	const reason = "connection lost: nobody came back to the Matrix call within 30s"
	if got := r.told(); !slices.Equal(got, []string{"answer", "hangup " + reason}) {
		t.Errorf("WhatsApp was told %q", got)
	}
	r.ended(t, offerEnded)
	e2eWaitFor(t, "the tiles to go", 10*time.Second, func() bool { return slices.Equal(e.active(t), []id.UserID{e.second.UserID}) })
	alice.leave()

	next := e.offerLeg(3, 1)
	start := time.Now()
	x.offerLeg(t, "E2E-O-AFTERLOSS", e2eGroupJID, false, next)
	e.notRung(t, x, start, next, notRungRejoin)
	x.aMinuteOn(t, e, g.ID)
	time.Sleep(e2ePause)
}

// testOfferKilled: a hub dies in an answered call (as testKillRestart); the next one's sweep
// clears the tiles and the bot long before the delayed leaves would. Bob has left meanwhile,
// and WhatsApp's next offer rings.
func (e *e2eEnv) testOfferKilled(t *testing.T) {
	var killed atomic.Bool
	dead := &http.Client{Transport: deadTransport{killed: &killed, rt: http.DefaultTransport}}
	x := e.newHub(t, func(user id.UserID) *mautrix.Client {
		cli := e.as.NewMautrixClient(user)
		cli.Client, cli.DefaultHTTPRetries = dead, 0
		return cli
	}, dead, deadKV{killed: &killed, kv: e.kv})
	r := e.offerCall(t, x, "E2E-O-KILL", 3, 3)
	r.answer(t)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.hides(t, 4*time.Second)
	if n := len(e.active(t)); n != 4 {
		t.Fatalf("%d in the call, want three ghosts and bob", n)
	}
	killed.Store(true)
	e.cur.Store(nil)
	at := time.Now()
	x2 := e.newHub(t, e.as.NewMautrixClient, nil, nil) // the restart; attach waits for the sweep
	if left := e.active(t); !slices.Equal(left, []id.UserID{e.human.UserID}) {
		t.Errorf("in the call after the sweep: %v, want bob alone", left)
	}
	if d := time.Since(at); d > rtc.DelayedLeave-2*rtc.RestartEvery {
		t.Errorf("%v after the kill the delayed leaves may have done the sweep's work", d)
	} else {
		t.Logf("MEASURED swept %v after the kill", d.Round(10*time.Millisecond))
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers after the sweep %+v", ms)
	}
	r.leg.end("test over")
	x.h.Detach(x.l.key)
	r.bob.leave()
	time.Sleep(time.Second) // the hub that has just started knows bob only by this leave
	x2.aMinuteOn(t, e, e.rooms["G"].ID)
	time.Sleep(e2ePause)

	r = e.offerCall(t, x2, "E2E-O-KILL", 3, 3)
	r.answer(t)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.clean(t, 5*time.Second, upTo(3), nil)
	r.end(t, 3, 0, 1)
	r.ended(t, offerEnded)
	x2.h.Detach(x2.l.key)
}
