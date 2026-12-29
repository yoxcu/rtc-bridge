//go:build e2e

package portal

// The appservice end-to-end of m5-plan §7 "Local e2e": the Hub as a real appservice of
// the harness Synapse (events pushed by Synapse into mautrix's appservice EventProcessor,
// in transaction order as bridgev2 runs it), in portal-shaped rooms the bot creates
// (v10, bot at 9001 and the only functional member, bob = you and the contact's ghost at
// 0). The WhatsApp side is fake (fake legs, a fake Dialer; the legs say 440 Hz and record
// what they get, and have a camera, e2evideo.Source); bob is lk-test (real LiveKit media,
// 660 Hz), raw client-API requests, or an in-process LiveKit viewer (e2evideo.Subscriber,
// m6-plan §8.2). tests/m5/e2e.sh and tests/m6/e2e.sh set the
// environment:
//
//	WA_RTC_E2E_HS               homeserver base URL
//	WA_RTC_E2E_AS_REGISTRATION  the appservice registration Synapse loads (its url is
//	                            the listener this test starts)
//	WA_RTC_E2E_HUMAN_TOKEN      bob's access token
//	WA_RTC_E2E_HUMAN_PASSWORD, WA_RTC_E2E_LKTEST, WA_RTC_E2E_WORKDIR
//	                            bob's password for lk-test's first login, the
//	                            rtc-bridge binary and a directory for its sessions,
//	                            logs and recordings
//
// TestE2EGroup (group_e2e_test.go, tests/m8/e2e.sh) also needs the second Matrix user,
// alice: WA_RTC_E2E_SECOND_TOKEN and WA_RTC_E2E_SECOND_PASSWORD. TestE2ETiles
// (tiles_e2e_test.go, tests/m8b/e2e.sh) needs her and the SFU's key, and so does TestE2EOffer
// (offer_e2e_test.go, tests/m8i/e2e.sh).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	e2eContact = "E2E contact (+10000000002)"
	e2eWAHz    = 440 // what the fake WhatsApp side says
	e2eHumanHz = 660 // what lk-test publishes as bob
	// e2ePause spaces the scenarios: bob sends a few events in each, and rc_message
	// (0.5/s, burst 30, as on the test server) applies to him; the appservice users are not
	// rate-limited.
	e2ePause = 3 * time.Second
)

// e2eEnv is one run against the harness.
type e2eEnv struct {
	hs, workdir, lktest, password string
	reg                           *appservice.Registration
	as                            *appservice.AppService
	human                         *mautrix.Client
	botID                         id.UserID
	log                           zerolog.Logger
	logs                          *syncBuffer // the hubs' logs, for the sweep's lines
	res                           *fakeResolver
	kv                            *fakeKV
	cur                           atomic.Pointer[Hub]                // the hub Synapse's events go to
	forward                       atomic.Pointer[func(*event.Event)] // gets them too, if set (a hub in another process)
	rooms                         map[string]Room                    // "A", "B" (migrated), "C" (not migrated)
	rings                         map[id.EventID]bool                // rings already seen
	clip                          [][]byte                           // the fake legs' camera: pkg/media's Main clip
	groupCalls                    GroupCalls                         // the hubs' group_calls (TestE2EGroup: bob, multi)
	// second is alice, the second Matrix user (TestE2EGroup only), and her password for
	// lk-test's first login.
	second         *mautrix.Client
	secondPassword string
	groupGhosts    []id.UserID // setupGroup's, in its order

	mu     sync.Mutex
	tapped []tappedMember // the call.member events as the appservice got them
}

// tappedMember is a call.member event and when it came.
type tappedMember struct {
	*event.Event
	at time.Time
}

// e2eHub is a hub with loginA attached on a fake session.
type e2eHub struct {
	h    *Hub
	l    *login
	sess *e2eSession
}

func TestE2E(t *testing.T) {
	e := newE2EEnv(t, e2eGetenv(t, "tests/m5/e2e.sh"))
	e.setupRooms(t, "A", "B", "C")

	hub := e.newHub(t, e.as.NewMautrixClient, nil, nil)
	// M3's nine inbound scenarios as the ghost (pkg/bridge's e2e runs them in the
	// standalone room), plus the portal's own: the power-level fix and the late answer.
	t.Run("inbound: ring to you only, answer, audio both ways, no re-join", func(t *testing.T) { e.testInboundAudio(t, hub) })
	t.Run("inbound: decline", func(t *testing.T) { e.testInboundDecline(t, hub) })
	t.Run("inbound: unmigrated power levels fixed", func(t *testing.T) { e.testUnmigrated(t, hub) })
	t.Run("inbound: ring timeout", func(t *testing.T) { e.testInboundRingTimeout(t, hub) })
	t.Run("inbound: caller gone", func(t *testing.T) { e.testInboundCallerGone(t, hub) })
	t.Run("inbound: answered on another device, a later join refused", func(t *testing.T) {
		e.testInboundAnsweredElsewhere(t, hub)
	})
	t.Run("inbound: everyone left (raw membership)", func(t *testing.T) { e.testInboundEveryoneLeft(t, hub) })
	t.Run("inbound: caller hangs up after the answer", func(t *testing.T) { e.testInboundCallerGoneAfterAnswer(t, hub) })
	t.Run("inbound: late answer refused; you already in the call when the next one comes", func(t *testing.T) {
		e.testLateAnswerThenPresent(t, hub)
	})
	t.Run("inbound: interrupted (Detach while ringing)", func(t *testing.T) { e.testInboundInterrupted(t, hub) })
	t.Run("inbound: matrix leg superseded before the answer", func(t *testing.T) { e.testInboundSuperseded(t, hub) })
	t.Run("video: inbound video call, the ghost's camera", func(t *testing.T) { e.testInboundVideo(t, hub) })
	t.Run("setting voice: a video call rings as a voice call, no camera", func(t *testing.T) { e.testSettingVoice(t, hub) })
	t.Run("setting off: not bridged, a trigger refused", func(t *testing.T) { e.testSettingOff(t, hub) })
	t.Run("outbound: trigger, accept, bot pulse, audio both ways", func(t *testing.T) { e.testOutboundAudio(t, hub) })
	t.Run("outbound: reject, the bot declines before the ghost leaves", func(t *testing.T) { e.testOutboundReject(t, hub) })
	t.Run("outbound: cancel while ringing", func(t *testing.T) { e.testOutboundCancel(t, hub) })
	t.Run("outbound: a 60 s old replay dials nothing", func(t *testing.T) { e.testReplay(t, hub) })
	t.Run("outbound: second room refused with declines", func(t *testing.T) { e.testTwoRooms(t, hub) })
	// m7-plan §6.2 (command_e2e_test.go): E9's D32 half and `!wa call` (D42).
	t.Run("camera: outbound, a video trigger dials a video call (E9)", func(t *testing.T) { e.testVideoTrigger(t, hub) })
	t.Run("command: !wa call, answer (E16)", func(t *testing.T) { e.testCommandAnswer(t, hub) })
	t.Run("command: !wa call, declined, rung out (E17)", func(t *testing.T) { e.testCommandUnanswered(t, hub) })
	t.Run("command: refusals (E18)", func(t *testing.T) { e.testCommandRefused(t, hub) })
	t.Run("kill, restart: sweep, next trigger works", func(t *testing.T) { e.testKillRestart(t, hub) })
}

// e2eGetenv is a getter of the environment that skips t for an unset variable, naming
// the script that sets it.
func e2eGetenv(t *testing.T, script string) func(string) string {
	return func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s not set: run %s", k, script)
		}
		return v
	}
}

// newE2EEnv is a run against the harness with bob's client and the appservice listener
// started, without rooms.
func newE2EEnv(t *testing.T, get func(string) string) *e2eEnv {
	e := newE2EClients(t, get)
	e.startAppservice(t)
	return e
}

// newE2EClients is newE2EEnv without the appservice, which one process has at a time.
func newE2EClients(t *testing.T, get func(string) string) *e2eEnv {
	e := &e2eEnv{hs: get("WA_RTC_E2E_HS"), workdir: get("WA_RTC_E2E_WORKDIR"), lktest: get("WA_RTC_E2E_LKTEST"),
		password: get("WA_RTC_E2E_HUMAN_PASSWORD"), logs: &syncBuffer{}, kv: &fakeKV{m: map[string]string{}},
		res: &fakeResolver{login: loginA, rooms: map[id.RoomID]Room{}}, rooms: map[string]Room{}, rings: map[id.EventID]bool{},
		clip: e2evideo.MainClip(t)}
	console := zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}
	e.log = zerolog.New(zerolog.MultiLevelWriter(console, e.logs)).With().Timestamp().Logger()
	zerolog.DurationFieldUnit = time.Second
	zerolog.TimeFieldFormat = time.RFC3339Nano
	lk.SetSDKLogger(e.log.Level(zerolog.WarnLevel))
	var err error
	if e.reg, err = appservice.LoadRegistration(get("WA_RTC_E2E_AS_REGISTRATION")); err != nil {
		t.Fatal(err)
	}
	e.human = e2eClient(t, e.hs, get("WA_RTC_E2E_HUMAN_TOKEN"))
	return e
}

// newAppservice makes e.as from e.reg, without its listener, and returns the listener's URL.
func (e *e2eEnv) newAppservice(t *testing.T) *url.URL {
	u, err := url.Parse(e.reg.URL)
	if err != nil {
		t.Fatal(err)
	}
	host, port, _ := net.SplitHostPort(u.Host)
	var portN uint16
	fmt.Sscan(port, &portN)
	hsURL, _ := url.Parse(e.hs)
	e.as, err = appservice.CreateFull(appservice.CreateOpts{Registration: e.reg, HomeserverDomain: hsURL.Host,
		HomeserverURL: e.hs, HostConfig: appservice.HostConfig{Hostname: host, Port: portN}})
	if err != nil {
		t.Fatal(err)
	}
	e.as.Log = e.log.With().Str("mod", "appservice").Logger().Level(zerolog.InfoLevel)
	e.botID = e.as.BotMXID()
	return u
}

// startAppservice starts the appservice listener Synapse pushes to, with the event
// processor in Sync mode (bridgev2's with async_transactions off), and pings it so that
// Synapse delivers at once (it backs off while the listener is down).
func (e *e2eEnv) startAppservice(t *testing.T) {
	u := e.newAppservice(t)
	ep := appservice.NewEventProcessor(e.as)
	ep.ExecMode = appservice.Sync
	for _, typ := range eventTypes {
		ep.On(typ, func(ctx context.Context, evt *event.Event) {
			if evt.Type.Type == rtc.CallMemberType {
				e.mu.Lock()
				e.tapped = append(e.tapped, tappedMember{evt, time.Now()})
				e.mu.Unlock()
			}
			if h := e.cur.Load(); h != nil {
				h.OnEvent(ctx, evt)
			}
			if f := e.forward.Load(); f != nil {
				(*f)(evt)
			}
		})
	}
	ep.Start(t.Context())
	go e.as.Start()
	t.Cleanup(func() { ep.Stop(); e.as.Stop() })
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if c, err := net.Dial("tcp", u.Host); err == nil {
			c.Close()
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("appservice listener: %v", err)
		}
	}
	if _, err := e.as.BotClient().AppservicePing(t.Context(), e.reg.ID, ""); err != nil {
		t.Fatalf("appservice ping: %v", err)
	}
}

// setupRooms creates DM portals the way bridgev2 does for mautrix-whatsapp (A and B
// with the call power levels PowerLevels adds, C from before the fork) and joins their
// ghosts and bob; TestE2E has all three.
func (e *e2eEnv) setupRooms(t *testing.T, names ...string) {
	ctx := t.Context()
	run := time.Now().Unix()
	for i, name := range names {
		ghost := id.NewUserID(fmt.Sprintf("whatsapp_e2e%d", i+1), e.botID.Homeserver())
		if err := e.as.Intent(ghost).EnsureRegistered(ctx); err != nil {
			t.Fatalf("register %s: %v", ghost, err)
		}
		levels := map[event.Type]int{event.StateTombstone: 100, event.StateServerACL: 100, event.StateEncryption: 100,
			event.StateRoomName: 0, event.StateRoomAvatar: 0, event.StateTopic: 0, event.StateBeeperDisappearingTimer: 0}
		if name != "C" {
			New(waNet, Config{Enabled: true}, Deps{}, zerolog.Nop()).PowerLevels(levels)
		}
		events := map[string]int{}
		for typ, l := range levels {
			events[typ.Type] = l
		}
		resp, err := e.as.NewMautrixClient(e.botID).CreateRoom(ctx, &mautrix.ReqCreateRoom{
			Preset: "private_chat", RoomVersion: "10", IsDirect: true, Topic: fmt.Sprintf("rtc-bridge M5 e2e %s %d", name, run),
			Invite:             []id.UserID{e.human.UserID, ghost},
			PowerLevelOverride: &event.PowerLevelsEventContent{Users: map[id.UserID]int{e.botID: 9001}, Events: events},
			InitialState: []*event.Event{{Type: event.StateElementFunctionalMembers, StateKey: ptrTo(""),
				Content: event.Content{Raw: map[string]any{"service_members": []id.UserID{e.botID}}}}},
		})
		if err != nil {
			t.Fatalf("create room %s: %v", name, err)
		}
		if _, err := e.as.NewMautrixClient(ghost).JoinRoomByID(ctx, resp.RoomID); err != nil {
			t.Fatalf("ghost join: %v", err)
		}
		if _, err := e.human.JoinRoomByID(ctx, resp.RoomID); err != nil {
			t.Fatalf("bob join: %v", err)
		}
		room := Room{ID: resp.RoomID, Ghost: ghost, Owner: e.human.UserID,
			Peer: fmt.Sprintf("10000000%d@lid", i+1)}
		e.rooms[name] = room
		e.res.mu.Lock()
		e.res.rooms[room.ID] = room
		e.res.mu.Unlock()
		e.log.Info().Str("portal", name).Stringer("room_id", room.ID).Stringer("ghost", ghost).Msg("portal ready")
	}
}

func ptrTo[T any](v T) *T { return &v }

// e2eLateAnswer is the hubs' LateAnswerWindow: short, so that bob's next call after an
// unanswered incoming one (one e2ePause later) is not taken for a late answer.
const e2eLateAnswer = 2 * time.Second

// newHub makes a hub as the fork would (workaround on, 1.5 s pulse), attaches loginA on
// a fake session and makes it the one Synapse's events go to. hc is lk-jwt's client, kv
// the KV store (nil: e.kv).
func (e *e2eEnv) newHub(t *testing.T, newClient func(id.UserID) *mautrix.Client, hc *http.Client, kv KV) *e2eHub {
	if hc == nil {
		hc = &http.Client{}
	}
	if kv == nil {
		kv = e.kv
	}
	h := New(waNet, Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: DefaultRingRecipientPulse, HoldPauseMedia: true,
		GroupCalls: e.groupCalls},
		Deps{NewClient: newClient, Bot: e.botID, Resolver: e.res, KV: kv, HTTP: hc, CommandPrefix: "!wa"},
		e.log.With().Str("component", "calls").Logger())
	h.t.lateAnswer = e2eLateAnswer
	x := &e2eHub{h: h, sess: &e2eSession{legs: make(chan *e2eLeg, 4), clip: e.clip}}
	x.reattach(t)
	e.cur.Store(h)
	return x
}

// reattach attaches a new generation of loginA on x's session (a restart of the WhatsApp
// client) and waits for its sweep.
func (x *e2eHub) reattach(t *testing.T) {
	t.Helper()
	l := x.h.Attach(fmt.Sprintf("gen-%p-%d", x.h, time.Now().UnixNano()), loginA, owner, x.sess)
	waitFor(t, "the sweep", func() bool {
		x.h.mu.Lock()
		defer x.h.mu.Unlock()
		return !l.sweeping
	})
	x.l = l
}

// idle waits until room has no call and no pending decline.
func (x *e2eHub) idle(t *testing.T, room id.RoomID, timeout time.Duration) {
	t.Helper()
	e2eWaitFor(t, "the call to end", timeout, func() bool {
		x.h.mu.Lock()
		defer x.h.mu.Unlock()
		rs := x.h.rooms[room]
		return rs == nil || rs.call == nil
	})
}

// offer offers an incoming call (a video call if video) on x's login and returns its
// leg.
func (x *e2eHub) offer(t *testing.T, callID string, peer string, video bool) *e2eLeg {
	leg := newE2ELeg(x.sess.clip)
	x.offerLeg(t, callID, peer, video, leg)
	return leg
}

// offerLeg is offer with the call's leg; peer is the caller or a group.
func (x *e2eHub) offerLeg(t *testing.T, callID string, peer string, video bool, leg *e2eLeg) {
	t.Cleanup(leg.close)
	x.h.Offer(context.Background(), x.l, Offer{CallID: callID, Peer: peer, Video: video, At: time.Now(),
		NewLeg: func(zerolog.Logger) bridge.InboundLeg { return leg }})
}

func (e *e2eEnv) testInboundAudio(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	memberBefore := e.stateEventID(t, room.ID, event.StateMember.Type, string(room.Ghost))
	start := time.Now()
	leg := x.offer(t, "E2E-IN-1", room.Peer, false)
	if !x.h.Bridged(loginA, "E2E-IN-1") {
		t.Fatal("offer not recorded as bridged")
	}
	ring := e.waitRing(t, start)
	e.checkRing(t, ring)

	dir := e.dir(t, "inbound")
	lkt := e.lkTest(t, dir, 15*time.Second)
	e2eWaitFor(t, "the answer", 20*time.Second, func() bool { return slices.Contains(leg.calls(), "answer") })
	lkt.wait(t)
	x.idle(t, room.ID, 15*time.Second)

	if after := e.stateEventID(t, room.ID, event.StateMember.Type, string(room.Ghost)); after != memberBefore {
		t.Errorf("the ghost's m.room.member changed from %s to %s: it re-joined", memberBefore, after)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call from "+e2eContact+" ended after ")
	e2eTone(t, "fake WhatsApp leg (what the caller hears)", e2eTrim(leg.recorded(), 3*time.Second, time.Second), e2eHumanHz, e2eWAHz)
	rec := e.recording(t, dir)
	e2eTone(t, "lk-test recording (what bob hears)", e2eTrim(rec, 2*time.Second, time.Second), e2eWAHz, e2eHumanHz)
	time.Sleep(e2ePause)
}

func (e *e2eEnv) testInboundDecline(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	leg := x.offer(t, "E2E-IN-2", room.Peer, false)
	ring := e.waitRing(t, start)
	e.decline(t, room.ID, ring.ID)
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"reject", "play nil"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "Declined WhatsApp call from "+e2eContact)
	time.Sleep(e2ePause)
}

func (e *e2eEnv) testUnmigrated(t *testing.T, x *e2eHub) {
	room := e.rooms["C"]
	if l := e.eventLevel(t, room.ID); l != 50 {
		t.Fatalf("portal C's call.member level is %d before the call, want state_default 50", l)
	}
	start := time.Now()
	leg := x.offer(t, "E2E-IN-3", room.Peer, false)
	e.waitRing(t, start)
	leg.end("hung up by the peer")
	x.idle(t, room.ID, 15*time.Second)
	if l := e.eventLevel(t, room.ID); l != 0 {
		t.Errorf("call.member level %d after the call, want 0", l)
	}
	tl := e.timeline(t, room.ID, start)
	pl := slices.IndexFunc(tl, func(evt *event.Event) bool { return evt.Type == event.StatePowerLevels })
	join := slices.IndexFunc(tl, func(evt *event.Event) bool {
		return evt.Type.Type == rtc.CallMemberType && evt.Sender == room.Ghost && len(evt.Content.Raw) > 0
	})
	if pl < 0 || join < 0 || pl > join || tl[pl].Sender != e.botID {
		t.Errorf("power levels at %d (by %s), ghost's join at %d: want the bot's fix first", pl, tl[max(pl, 0)].Sender, join)
	}
	e.checkNotices(t, room.ID, room.Ghost, start, "Missed WhatsApp call from "+e2eContact)
	time.Sleep(e2ePause)
}

// testInboundRingTimeout: nobody joins; the ghost leaves when the ring expires and
// WhatsApp is left ringing.
func (e *e2eEnv) testInboundRingTimeout(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	x.h.t.ring = 5 * time.Second // read by the call's goroutine, started after this
	defer func() { x.h.t.ring = bridge.MaxRingTimeout }()
	start := time.Now()
	leg := x.offer(t, "E2E-IN-TIMEOUT", room.Peer, false)
	ring := e.waitRing(t, start)
	if lt, _ := ring.Content["lifetime"].(float64); lt != 5000 {
		t.Errorf("ring lifetime %v ms, want the 5 s ring timeout", ring.Content["lifetime"])
	}
	seen := time.Now()
	x.idle(t, room.ID, 15*time.Second)
	if d := time.Since(seen); d < 3*time.Second || d > 8*time.Second {
		t.Errorf("ended %v after the ring was seen, want about the 5 s ring timeout", d)
	}
	if got := leg.calls(); !slices.Equal(got, []string{"play nil"}) {
		t.Errorf("WhatsApp leg calls %q, want it left ringing", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "Missed WhatsApp call from "+e2eContact)
	time.Sleep(e2ePause)
}

// testInboundCallerGone: the WhatsApp leg ends while ringing; the ghost leaves.
func (e *e2eEnv) testInboundCallerGone(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	leg := x.offer(t, "E2E-IN-GONE", room.Peer, false)
	e.waitRing(t, start)
	leg.end("terminated by the caller")
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"play nil"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "Missed WhatsApp call from "+e2eContact)
	time.Sleep(e2ePause)
}

// testInboundAnsweredElsewhere (m5-plan R1, the test server 2026-11-04): your phone answers the
// call while it rings in the portal, so the WhatsApp leg ends as answered elsewhere: the
// ghost leaves (the ring stops), its notice says so, nothing reaches WhatsApp, and bob's
// join right after is refused by the bot as a late answer: the ghost does not join and
// nothing is dialled.
func (e *e2eEnv) testInboundAnsweredElsewhere(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	dials := x.sess.dials.Load()
	leg := x.offer(t, "E2E-IN-ELSEWHERE", room.Peer, false)
	e.waitRing(t, start)
	leg.end(bridge.AnsweredElsewhere)
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"play nil"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call from "+e2eContact+" answered on another device")

	key, _ := e.rawJoin(t, room.ID) // within e2eLateAnswer
	e2eWaitFor(t, "the refusal notice", 10*time.Second, func() bool {
		return len(e.notices(t, room.ID, e.botID, start)) > 0
	})
	if got := e.notices(t, room.ID, e.botID, start); !slices.Equal(got, []string{noticeCallEnded.text}) {
		t.Errorf("bot notices %q", got)
	}
	time.Sleep(time.Second)
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10")); len(c) > 0 {
		t.Error("the ghost joined for the late join")
	}
	if n := x.sess.dials.Load() - dials; n != 0 {
		t.Errorf("dialled %d times", n)
	}
	e.rawLeave(t, room.ID, key)
	time.Sleep(e2ePause)
}

// testInboundEveryoneLeft: bob joins and leaves with plain call.member events (no
// LiveKit), as a client whose media never connects would.
func (e *e2eEnv) testInboundEveryoneLeft(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	leg := x.offer(t, "E2E-IN-LEFT", room.Peer, false)
	e.waitRing(t, start)
	key, _ := e.rawJoin(t, room.ID)
	e2eWaitFor(t, "the answer", 10*time.Second, func() bool { return slices.Contains(leg.calls(), "answer") })
	time.Sleep(2 * time.Second)
	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"answer", "hangup everyone left the Matrix call"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call from "+e2eContact+" ended after ")
	time.Sleep(e2ePause)
}

// testInboundCallerGoneAfterAnswer: the WhatsApp leg ends during the call; the ghost
// leaves, bob's membership stays (his client leaves by itself).
func (e *e2eEnv) testInboundCallerGoneAfterAnswer(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	leg := x.offer(t, "E2E-IN-HUNGUP", room.Peer, false)
	e.waitRing(t, start)
	e.rawJoin(t, room.ID)
	e2eWaitFor(t, "the answer", 10*time.Second, func() bool { return slices.Contains(leg.calls(), "answer") })
	leg.end("terminated by the caller")
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"answer"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call from "+e2eContact+" ended after ")
	if n := x.sess.dials.Load(); n != 0 {
		t.Errorf("dialled %d times", n)
	}
	time.Sleep(e2ePause)
}

// testLateAnswerThenPresent: the caller hangs up while bob's client is answering, so his
// call.member arrives after the call ended: the bot refuses it as a call back, and bob
// stays in the call. The next incoming call finds him there (M3's "human already in the
// call"): answered at once, without a ring.
func (e *e2eEnv) testLateAnswerThenPresent(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	dials := x.sess.dials.Load()
	leg := x.offer(t, "E2E-IN-LATE", room.Peer, false)
	e.waitRing(t, start)
	leg.end("terminated by the caller")
	x.idle(t, room.ID, 15*time.Second)
	key, _ := e.rawJoin(t, room.ID) // the late answer, within e2eLateAnswer
	e2eWaitFor(t, "the refusal notice", 10*time.Second, func() bool {
		return len(e.notices(t, room.ID, e.botID, start)) > 0
	})
	if got := e.notices(t, room.ID, e.botID, start); !slices.Equal(got, []string{noticeCallEnded.text}) {
		t.Errorf("bot notices %q", got)
	}
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10")); len(c) > 0 {
		t.Error("the ghost joined for the late answer")
	}

	second := time.Now()
	leg2 := x.offer(t, "E2E-IN-PRESENT", room.Peer, false)
	e2eWaitFor(t, "the answer", 15*time.Second, func() bool { return slices.Contains(leg2.calls(), "answer") })
	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	if got := leg2.calls(); !slices.Equal(got, []string{"answer", "hangup everyone left the Matrix call"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	if slices.ContainsFunc(e.timeline(t, room.ID, second), func(evt *event.Event) bool {
		return evt.Type.Type == rtc.NotificationType
	}) {
		t.Error("the second call rang although bob was in the call")
	}
	if n := x.sess.dials.Load() - dials; n != 0 {
		t.Errorf("dialled %d times", n)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	want := []string{"Missed WhatsApp call from " + e2eContact, "WhatsApp call from " + e2eContact + " ended after "}
	if got := e.notices(t, room.ID, room.Ghost, start); len(got) != 2 || got[0] != want[0] || !strings.HasPrefix(got[1], want[1]) {
		t.Errorf("ghost notices %q, want %q", got, want)
	}
	time.Sleep(e2ePause)
}

// testInboundInterrupted: the login's WhatsApp client goes away (Detach: shutdown,
// re-login) while it rings: WhatsApp is left ringing, the ghost leaves.
func (e *e2eEnv) testInboundInterrupted(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	leg := x.offer(t, "E2E-IN-DETACH", room.Peer, false)
	e.waitRing(t, start)
	detached := strings.Count(e.logs.String(), "calls detached")
	x.h.Detach(x.l.key)
	if d := time.Since(start); d > 20*time.Second {
		t.Errorf("Detach returned %v after the offer", d)
	}
	x.idle(t, room.ID, 5*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"play nil"}) {
		t.Errorf("WhatsApp leg calls %q, want it left ringing", got)
	}
	if strings.Count(e.logs.String(), "calls detached") != detached+1 {
		t.Error("Detach did not wait for the call (no \"calls detached\")")
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "Missed WhatsApp call from "+e2eContact)
	x.reattach(t)
	time.Sleep(e2ePause)
}

// testInboundSuperseded: a second instance joins LiveKit as the ghost's call device
// (lk-test on the appservice token), so LiveKit disconnects ours as a duplicate
// identity. Before the answer that fails the call and leaves WhatsApp ringing; the
// other instance's membership, on the same state key, leaves with it.
func (e *e2eEnv) testInboundSuperseded(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	dir := e.dir(t, "superseded")
	session := filepath.Join(dir, "ghost-session.json")
	raw, _ := json.Marshal(map[string]any{"homeserver": e.hs, "user_id": room.Ghost, "device_id": GhostDevice,
		"access_token": e.reg.AppToken, "appservice": true})
	if err := os.WriteFile(session, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	leg := x.offer(t, "E2E-IN-SUPERSEDED", room.Peer, false)
	e.waitRing(t, start)
	lkt := e.lkTestAs(t, dir, 5*time.Second, "-session", session)
	var notices []string
	e2eWaitFor(t, "the ghost's failed notice", 30*time.Second, func() bool {
		select {
		case err := <-lkt.done: // it never got as far as LiveKit
			t.Fatalf("lk-test as the ghost exited before taking over (%v); see %s", err, lkt.log)
		default:
		}
		notices = e.notices(t, room.ID, room.Ghost, start)
		return len(notices) > 0
	})
	if want := "WhatsApp call from " + e2eContact + " failed: livekit: "; len(notices) != 1 || !strings.HasPrefix(notices[0], want) {
		t.Errorf("ghost notices %q, want one starting %q", notices, want)
	}
	x.idle(t, room.ID, 10*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"play nil"}) {
		t.Errorf("WhatsApp leg calls %q, want it left ringing", got)
	}
	lkt.wait(t)
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	time.Sleep(e2ePause)
}

// testInboundVideo (m6-plan §8.2): an incoming video call in portal A. After the answer
// the fake leg's camera writes the Main clip, and bob's in-process viewer gets the
// ghost's camera track (the token and the membership need nothing new): H.264 42e01f,
// the first unit a key frame with SPS+PPS, every unit one the leg wrote; call over has
// the video fields.
func (e *e2eEnv) testInboundVideo(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	leg := x.offer(t, "E2E-IN-VIDEO", room.Peer, true)
	// The default setting (video): a WhatsApp video call rings and joins as one (m6-plan D12).
	if ring := e.waitRing(t, start); ring.Content["m.call.intent"] != "video" {
		t.Errorf("the ring has m.call.intent %v, want video", ring.Content["m.call.intent"])
	}
	e.checkIntent(t, room, "video")
	key, _ := e.rawJoin(t, room.ID)
	viewer := e.subscribe(t, room.ID, "E2EVIEWER")
	e2eWaitFor(t, "the answer", 10*time.Second, func() bool { return slices.Contains(leg.calls(), "answer") })
	if line := e.lastLine(t, "incoming call: bridging it into the portal"); line["video"] != true {
		t.Errorf("the offer's log line has video %v, want true", line["video"])
	}
	started := time.Now()
	leg.Start(false) // a video call: the picture from the answer on
	e2evideo.Wait(t, "the ghost's camera at the viewer", 3*time.Second, func() bool { return len(viewer.Units()) > 0 })
	tr, identity, subscribed := viewer.Camera()
	if want := string(room.Ghost) + ":" + string(GhostDevice); identity != want {
		t.Errorf("the camera is %s's, want the ghost's (%s)", identity, want)
	}
	if codec := tr.Codec(); !strings.EqualFold(codec.MimeType, "video/H264") ||
		!strings.Contains(codec.SDPFmtpLine, "packetization-mode=1") || !strings.Contains(codec.SDPFmtpLine, "profile-level-id=42e01f") {
		t.Errorf("camera codec %s %q, want H.264 packetization-mode=1 profile-level-id=42e01f", codec.MimeType, codec.SDPFmtpLine)
	}
	u := viewer.Units()[0]
	if !media.KeyFrame(u.Data) || !media.HasParameterSets(u.Data) {
		t.Errorf("the first unit has NAL types %v, want SPS, PPS, IDR", media.NALTypes(u.Data))
	}
	time.Sleep(3 * time.Second)
	units := viewer.Units()
	for i, u := range units {
		if _, ok := leg.WriteOf(u.Data, u.At); !ok {
			t.Fatalf("access unit %d (%d bytes) is none the fake leg wrote", i, len(u.Data))
		}
	}
	t.Logf("ghost's camera: subscribed %v after the first write, first unit %v after that; %d units, all the leg's",
		subscribed.Sub(started).Round(time.Millisecond), u.At.Sub(subscribed).Round(time.Millisecond), len(units))

	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"answer", "hangup everyone left the Matrix call"}) {
		t.Errorf("WhatsApp leg calls %q", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	line := e.lastLine(t, "call over")
	t.Logf("call over: %v", line)
	if n, _ := line["video_frames"].(float64); n == 0 || line["lk_camera_subscribed"] != true || line["lk_video_frames"] == float64(0) {
		t.Errorf("call over: video_frames %v, lk_video_frames %v, lk_camera_subscribed %v",
			line["video_frames"], line["lk_video_frames"], line["lk_camera_subscribed"])
	}
	time.Sleep(e2ePause)
}

// testSettingVoice (m6-plan D21): with bob's setting voice, a WhatsApp video call rings and
// joins as a voice call and the ghost publishes no camera, although the leg sends frames.
func (e *e2eEnv) testSettingVoice(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	e.setting(t, x, "voice")
	start := time.Now()
	leg := x.offer(t, "E2E-IN-VOICE", room.Peer, true)
	if ring := e.waitRing(t, start); ring.Content["m.call.intent"] != "audio" {
		t.Errorf("the ring has m.call.intent %v, want audio", ring.Content["m.call.intent"])
	}
	e.checkIntent(t, room, "audio")
	key, _ := e.rawJoin(t, room.ID)
	viewer := e.subscribe(t, room.ID, "E2EVIEWER")
	e2eWaitFor(t, "the answer", 10*time.Second, func() bool { return slices.Contains(leg.calls(), "answer") })
	if n := leg.VideoRefusals(); n != 1 {
		t.Errorf("the leg's video was refused %d times before the answer, want 1 (m6-plan B7)", n)
	}
	leg.Start(false)
	ghost := string(room.Ghost) + ":" + string(GhostDevice)
	e2evideo.Wait(t, "the ghost's microphone at the viewer", 10*time.Second, func() bool {
		return len(viewer.Tracks(ghost)) > 0
	})
	time.Sleep(2 * time.Second)
	if got := viewer.Tracks(ghost); !slices.Equal(got, []string{"audio/MICROPHONE"}) || len(viewer.Units()) > 0 {
		t.Errorf("the viewer sees the ghost's tracks %q and %d units, want only its microphone", got, len(viewer.Units()))
	}
	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	if line := e.lastLine(t, "incoming call: bridging it into the portal"); line["setting"] != "voice" || line["video"] != true {
		t.Errorf("offer line: setting %v, video %v", line["setting"], line["video"])
	}
	line := e.lastLine(t, "call over")
	if n, _ := line["video_frames"].(float64); n == 0 || line["lk_camera_published"] != false {
		t.Errorf("call over: video_frames %v, lk_camera_published %v; want > 0 and false",
			line["video_frames"], line["lk_camera_published"])
	}
	time.Sleep(e2ePause)
}

// testSettingOff (m6-plan D21): with bob's setting off, an offer is left to the phones
// (Bridged false, so mautrix-whatsapp posts its notice; no ghost membership, no ring) and
// a call bob starts is refused: the bot's notice names the command, both declines, no dial.
func (e *e2eEnv) testSettingOff(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	e.setting(t, x, "off")
	start := time.Now()
	x.offer(t, "E2E-IN-OFF", room.Peer, false)
	if x.h.Bridged(loginA, "E2E-IN-OFF") {
		t.Error("the offer was bridged")
	}
	if line := e.lastLine(t, "not bridged; it keeps ringing on the phones"); line["why"] != "calls are off for this account" {
		t.Errorf("why = %v", line["why"])
	}
	dials := x.sess.dials.Load()
	key, member := e.rawJoin(t, room.ID)
	e2eWaitFor(t, "the refusal notice", 10*time.Second, func() bool {
		return len(e.notices(t, room.ID, e.botID, start)) > 0
	})
	notification := e.notify(t, room.ID, member)
	e2eWaitFor(t, "the declines", 10*time.Second, func() bool {
		return len(e.decliners(t, room.ID, notification, start)) == 2
	})
	if got := e.decliners(t, room.ID, notification, start); !slices.Equal(got, []id.UserID{e.botID, room.Ghost}) {
		t.Errorf("declines from %v, want the bot's and the ghost's", got)
	}
	want := `WhatsApp calls are off for you. To turn them on, send "!wa calls video".`
	if got := e.notices(t, room.ID, e.botID, start); !slices.Equal(got, []string{want}) {
		t.Errorf("bot notices %q, want %q", got, want)
	}
	if line := e.lastLine(t, "outbound trigger refused: declining for the bot and the ghost"); line["why"] != "calls_off" {
		t.Errorf("why = %v", line["why"])
	}
	e.rawLeave(t, room.ID, key)
	time.Sleep(time.Second)
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10")); len(c) > 0 {
		t.Error("the ghost joined a call")
	}
	if n := x.sess.dials.Load() - dials; n != 0 {
		t.Errorf("dialled %d times", n)
	}
	if slices.ContainsFunc(e.timeline(t, room.ID, start), func(evt *event.Event) bool {
		return evt.Type.Type == rtc.NotificationType && evt.Sender != e.human.UserID
	}) {
		t.Error("the ghost rang")
	}
	time.Sleep(e2ePause)
}

// setting sets bob's call setting with the bot command's code for the rest of the
// scenario, and back to the default after it.
func (e *e2eEnv) setting(t *testing.T, x *e2eHub, value string) {
	t.Helper()
	if got := x.h.Command(t.Context(), e.human.UserID, []string{value}); !strings.HasPrefix(got, "Your WhatsApp calls: **"+value+"**") {
		t.Fatalf("calls %s: %q", value, got)
	}
	t.Cleanup(func() { x.h.Command(context.Background(), e.human.UserID, []string{"video"}) })
}

// checkIntent checks the m.call.intent of the ghost's call.member in room.
func (e *e2eEnv) checkIntent(t *testing.T, room Room, want string) {
	t.Helper()
	c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10"))
	if c["m.call.intent"] != want {
		t.Errorf("the ghost's call.member has m.call.intent %v, want %s", c["m.call.intent"], want)
	}
}

func (e *e2eEnv) testOutboundAudio(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	dir := e.dir(t, "outbound")
	lkt := e.lkTest(t, dir, 25*time.Second) // bob presses "call": his call.member is the trigger
	leg := x.sess.dialled(t, 20*time.Second)
	time.Sleep(6 * time.Second) // WhatsApp rings; bob hears the ringback
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(e.botID, BotDevice, "10")); len(c) > 0 {
		t.Fatal("the bot is in the call before the accept")
	}
	accepted := time.Now()
	leg.accept()
	// (b): the bot's membership appears and empties one pulse later.
	botKey := rtc.StateKey(e.botID, BotDevice, "10")
	var joined, left time.Time
	e2eWaitFor(t, "the bot's pulse", 10*time.Second, func() bool {
		if len(e.stateContent(t, room.ID, rtc.CallMemberType, botKey)) > 0 {
			joined = time.Now()
		}
		return !joined.IsZero()
	})
	e2eWaitFor(t, "the end of the bot's pulse", 10*time.Second, func() bool {
		if len(e.stateContent(t, room.ID, rtc.CallMemberType, botKey)) == 0 {
			left = time.Now()
		}
		return !left.IsZero()
	})
	t.Logf("bot pulse: joined %v after the accept, seen in /state for %v", joined.Sub(accepted).Round(time.Millisecond),
		left.Sub(joined).Round(time.Millisecond))
	if d := left.Sub(joined); d < DefaultRingRecipientPulse-500*time.Millisecond || d > DefaultRingRecipientPulse+2*time.Second {
		t.Errorf("the bot's membership lasted %v, want about %v", d, DefaultRingRecipientPulse)
	}
	lkt.wait(t)
	x.idle(t, room.ID, 15*time.Second)
	if n := x.sess.dials.Load(); n != 1 {
		t.Errorf("dialled %d times", n)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "WhatsApp call to "+e2eContact+" ended after ")
	e2eTone(t, "fake WhatsApp leg (what the callee hears)", e2eTrim(leg.recorded(), 2*time.Second, time.Second), e2eHumanHz, e2eWAHz)
	rec := e.recording(t, dir)
	afterAccept := media.Samples(accepted.Sub(start)) // lk-test's recording starts about at start
	if afterAccept < len(rec) {
		e2eTone(t, "lk-test recording after the accept (what bob hears)", e2eTrim(rec[afterAccept:], 3*time.Second, time.Second),
			e2eWAHz, e2eHumanHz)
	} else {
		t.Error("lk-test's recording ends before the accept")
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers left: %+v", ms)
	}
	time.Sleep(e2ePause)
}

func (e *e2eEnv) testOutboundReject(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	key, member := e.rawJoin(t, room.ID)
	notification := e.notify(t, room.ID, member)
	leg := x.sess.dialled(t, 15*time.Second)
	leg.end("rejected")
	x.idle(t, room.ID, 15*time.Second)
	e.rawLeave(t, room.ID, key)
	tl := e.timeline(t, room.ID, start)
	decl := slices.IndexFunc(tl, func(evt *event.Event) bool {
		return evt.Sender == e.botID && rtc.DeclinedNotification(evt) == notification
	})
	leave := slices.IndexFunc(tl, func(evt *event.Event) bool {
		return evt.Type.Type == rtc.CallMemberType && evt.Sender == room.Ghost && len(evt.Content.Raw) == 0
	})
	if decl < 0 || leave < 0 || decl > leave {
		t.Errorf("the bot's decline at %d, the ghost's leave at %d in the timeline: want the decline first", decl, leave)
	}
	if slices.ContainsFunc(tl, func(evt *event.Event) bool {
		return evt.Sender == room.Ghost && rtc.DeclinedNotification(evt) != ""
	}) {
		t.Error("the ghost declined after it had joined")
	}
	e.checkNotices(t, room.ID, room.Ghost, start, e2eContact+" declined the WhatsApp call")
	time.Sleep(e2ePause)
}

func (e *e2eEnv) testOutboundCancel(t *testing.T, x *e2eHub) {
	room := e.rooms["A"]
	start := time.Now()
	key, _ := e.rawJoin(t, room.ID)
	leg := x.sess.dialled(t, 15*time.Second)
	time.Sleep(time.Second)
	e.rawLeave(t, room.ID, key)
	x.idle(t, room.ID, 15*time.Second)
	if got := leg.calls(); !slices.Equal(got, []string{"hangup everyone left the Matrix call"}) {
		t.Errorf("WhatsApp leg calls %q, want the cancel", got)
	}
	e.checkLeft(t, room.ID, room.Ghost, GhostDevice)
	e.checkNotices(t, room.ID, room.Ghost, start, "Call to "+e2eContact+" cancelled")
	time.Sleep(e2ePause)
}

// testReplay redelivers bob's last join, 60 s older, in a transaction of its own, as
// Synapse does with queued transactions after downtime.
func (e *e2eEnv) testReplay(t *testing.T, x *e2eHub) {
	e.mu.Lock()
	var join *event.Event
	for _, evt := range slices.Backward(e.tapped) {
		if evt.Sender == e.human.UserID && len(evt.Content.Raw) > 0 {
			join = evt.Event
			break
		}
	}
	e.mu.Unlock()
	if join == nil {
		t.Fatal("no join of bob's to replay")
	}
	raw, err := json.Marshal(join)
	if err != nil {
		t.Fatal(err)
	}
	var replay map[string]any
	if err := json.Unmarshal(raw, &replay); err != nil {
		t.Fatal(err)
	}
	replay["origin_server_ts"] = time.Now().Add(-60 * time.Second).UnixMilli()
	body, _ := json.Marshal(map[string]any{"events": []any{replay}})
	dials := x.sess.dials.Load()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPut,
		strings.TrimSuffix(e.reg.URL, "/")+"/_matrix/app/v1/transactions/e2e-replay-"+fmt.Sprint(time.Now().UnixNano()),
		bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+e.reg.ServerToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("transaction answered %s", resp.Status)
	}
	e2eWaitFor(t, "the replay to be ignored", 5*time.Second, func() bool {
		return strings.Contains(e.logs.String(), `"event_id":"`+string(join.ID)+`"`) &&
			strings.Contains(e.logs.String(), "ignoring an old call membership")
	})
	time.Sleep(2 * time.Second)
	if n := x.sess.dials.Load(); n != dials {
		t.Errorf("the replay dialled (%d dials, was %d)", n, dials)
	}
}

func (e *e2eEnv) testTwoRooms(t *testing.T, x *e2eHub) {
	a, b := e.rooms["A"], e.rooms["B"]
	start := time.Now()
	dials := x.sess.dials.Load()
	keyA, _ := e.rawJoin(t, a.ID)
	x.sess.dialled(t, 15*time.Second) // room A rings on WhatsApp
	keyB, memberB := e.rawJoin(t, b.ID)
	e2eWaitFor(t, "the refusal notice", 10*time.Second, func() bool {
		return len(e.notices(t, b.ID, e.botID, start)) > 0
	})
	// Element Call's notification comes after the refusal.
	notification := e.notify(t, b.ID, memberB)
	e2eWaitFor(t, "the declines", 10*time.Second, func() bool {
		return len(e.decliners(t, b.ID, notification, start)) == 2
	})
	if got := e.decliners(t, b.ID, notification, start); !slices.Equal(got, []id.UserID{e.botID, b.Ghost}) {
		t.Errorf("declines from %v, want the bot's and the ghost's", got)
	}
	if got := e.notices(t, b.ID, e.botID, start); !slices.Equal(got, []string{noticeBusy.text}) {
		t.Errorf("bot notices %q", got)
	}
	if c := e.stateContent(t, b.ID, rtc.CallMemberType, rtc.StateKey(b.Ghost, GhostDevice, "10")); len(c) > 0 {
		t.Error("the ghost joined the refused call")
	}
	if n := x.sess.dials.Load() - dials; n != 1 {
		t.Errorf("dialled %d times, want only room A's", n)
	}
	e.rawLeave(t, b.ID, keyB)
	e.rawLeave(t, a.ID, keyA)
	x.idle(t, a.ID, 15*time.Second)
	time.Sleep(e2ePause)
}

// testKillRestart: a hub dies mid-call and a new one attaches the same login; its sweep
// clears the ghost's membership long before the delayed leave would, and the next
// trigger calls. The kill is simulated in this process: from then on none of the old
// hub's requests reaches the homeserver and none of its KV writes the store, so nothing
// of its teardown gets out, as after a kill -9 (its goroutines run on, without effect).
func (e *e2eEnv) testKillRestart(t *testing.T, x *e2eHub) {
	e.cur.Store(nil)
	x.h.Detach(x.l.key) // the first hub is done; the "killed" one is new
	room := e.rooms["A"]
	var killed atomic.Bool
	dead := &http.Client{Transport: deadTransport{killed: &killed, rt: http.DefaultTransport}}
	h1 := e.newHub(t, func(user id.UserID) *mautrix.Client {
		cli := e.as.NewMautrixClient(user)
		cli.Client = dead
		cli.DefaultHTTPRetries = 0
		return cli
	}, dead, deadKV{killed: &killed, kv: e.kv})
	start := time.Now()
	leg := h1.offer(t, "E2E-IN-KILL", room.Peer, false)
	e.waitRing(t, start)
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10")); len(c) == 0 {
		t.Fatal("the ghost is not in the call")
	}
	if ms := e.kv.markers(t); len(ms) != 1 || ms[0].User != room.Ghost {
		t.Fatalf("markers mid-call %+v", ms)
	}
	killed.Store(true)
	e.cur.Store(nil)
	killedAt := time.Now()
	t.Cleanup(func() { leg.end("test over"); h1.h.Detach(h1.l.key) })

	x2 := e.newHub(t, e.as.NewMautrixClient, nil, nil) // the restart; attach waits for the sweep
	swept := time.Since(killedAt)
	if c := e.stateContent(t, room.ID, rtc.CallMemberType, rtc.StateKey(room.Ghost, GhostDevice, "10")); len(c) > 0 {
		t.Fatalf("the ghost's membership is still there %v after the kill", swept)
	}
	if swept > 10*time.Second || !strings.Contains(e.logs.String(), "cleared a call membership left over from the last run") {
		t.Errorf("swept %v after the kill (the delayed leave fires after ≥ 14 s), log line present: %v", swept,
			strings.Contains(e.logs.String(), "cleared a call membership"))
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("markers after the sweep %+v", ms)
	}
	time.Sleep(e2ePause)
	start = time.Now()
	key, _ := e.rawJoin(t, room.ID)
	x2.sess.dialled(t, 15*time.Second)
	e.rawLeave(t, room.ID, key)
	x2.idle(t, room.ID, 15*time.Second)
	e.checkNotices(t, room.ID, room.Ghost, start, "Call to "+e2eContact+" cancelled")
	x2.h.Detach(x2.l.key)
}

// deadTransport fails every request once killed.
type deadTransport struct {
	killed *atomic.Bool
	rt     http.RoundTripper
}

func (d deadTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if d.killed.Load() {
		return nil, errKilled
	}
	return d.rt.RoundTrip(r)
}

var errKilled = errors.New("process killed")

// deadKV fails every KV operation once killed: a dead process writes nothing.
type deadKV struct {
	killed *atomic.Bool
	kv     KV
}

func (d deadKV) Get(ctx context.Context, key string) (string, error) {
	if d.killed.Load() {
		return "", errKilled
	}
	return d.kv.Get(ctx, key)
}

func (d deadKV) Set(ctx context.Context, key, value string) error {
	if d.killed.Load() {
		return errKilled
	}
	return d.kv.Set(ctx, key, value)
}

func (d deadKV) Delete(ctx context.Context, key string) error {
	if d.killed.Load() {
		return errKilled
	}
	return d.kv.Delete(ctx, key)
}

// e2eSession is a connected fake WhatsApp session whose Dial and DialGroup hand out
// e2eLegs; a group's has its targets as e2ePeople, who all enter the call at the accept.
type e2eSession struct {
	dials       atomic.Int32 // Dial's and DialGroup's
	rosterReads atomic.Int32 // GroupCallTargets'
	legs        chan *e2eLeg
	clip        [][]byte // the legs' camera

	mu      sync.Mutex
	dialed  []e2eDial             // per dial
	groups  map[string][]string   // the groups' members, as GroupCallTargets reads them
	dialErr error                 // the next DialGroup's error, then nil
	voice   func(i int) []float32 // what the i-th target says; nil: a sine of e2eGroupHz
	film    func(i int) [][]byte  // the i-th target's camera, off until it is started; nil: nobody has one
}

// e2eDial is one dial: Dial's peer, or DialGroup's group and targets.
type e2eDial struct {
	peer    string
	video   bool
	targets []string // nil for Dial
}

func (s *e2eSession) Connected() bool { return true }

func (s *e2eSession) Dial(_ context.Context, peer string, video bool, _ func(string), _ zerolog.Logger) (
	bridge.OutboundLeg, error) {
	return s.dial(e2eDial{peer: peer, video: video}, newE2ELeg(s.clip)), nil
}

func (s *e2eSession) dial(d e2eDial, leg *e2eLeg) *e2eLeg {
	s.mu.Lock()
	s.dialed = append(s.dialed, d)
	s.mu.Unlock()
	s.dials.Add(1)
	s.legs <- leg
	return leg
}

// dialVideos are the dials' video arguments from the n-th dial on.
func (s *e2eSession) dialVideos(n int) []bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []bool
	for _, d := range s.dialed[min(n, len(s.dialed)):] {
		out = append(out, d.video)
	}
	return out
}

// lastDial is the newest dial.
func (s *e2eSession) lastDial() e2eDial {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dialed[len(s.dialed)-1]
}

// GroupCallTargets are group's members as set in s.groups; an unknown group has none.
func (s *e2eSession) GroupCallTargets(_ context.Context, group string) ([]string, error) {
	s.rosterReads.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.groups[group]), nil
}

func (s *e2eSession) GroupCallOver(context.Context, string) <-chan struct{} { return nil }

// DialGroup hands out a leg to targets, or fails once with dialErr.
func (s *e2eSession) DialGroup(_ context.Context, group string, targets []string, video bool,
	_ zerolog.Logger) (bridge.OutboundLeg, error) {
	d := e2eDial{peer: group, video: video, targets: slices.Clone(targets)}
	s.mu.Lock()
	err, voice, film := s.dialErr, s.voice, s.film
	s.dialErr = nil
	if err != nil {
		s.dialed = append(s.dialed, d)
	}
	s.mu.Unlock()
	if err != nil {
		s.dials.Add(1)
		return nil, err
	}
	if voice == nil {
		voice = func(i int) []float32 { return e2eSine(e2eGroupHz[i]) }
	}
	return s.dial(d, newE2EGroupLeg(s.clip, targets, voice, film)), nil
}

// newE2EGroupLeg is the leg of a group call with members, none of them in it yet; the i-th
// says voice(i) and has the camera film(i), off until it is started (film nil: nobody has one).
func newE2EGroupLeg(clip [][]byte, members []string, voice func(i int) []float32, film func(i int) [][]byte) *e2eLeg {
	people := newE2EPeople()
	for i, m := range members {
		people.all = append(people.all, people.person(m, voice(i)))
		if film != nil {
			people.all[i].Source = e2evideo.NewSource(film(i))
		}
	}
	leg := newE2ELegSaying(clip, people.out)
	leg.people = people
	return leg
}

func (s *e2eSession) IsGroupCall(targets []string) bool { return len(targets) != 1 }

func (s *e2eSession) MaxGroupTargets() int { return 31 }

func (s *e2eSession) Label(context.Context, string) string { return e2eContact }

// LogPeer is fakeSession's.
func (s *e2eSession) LogPeer(_ context.Context, peer string) string {
	return logid.Mask(peer)
}

func (s *e2eSession) dialled(t *testing.T, timeout time.Duration) *e2eLeg {
	t.Helper()
	select {
	case leg := <-s.legs:
		t.Cleanup(leg.close)
		return leg
	case <-time.After(timeout):
		t.Fatal("nothing was dialled")
		return nil
	}
}

// e2eLeg is the fake WhatsApp leg of pkg/bridge's e2e: once answered (inbound) or
// accepted (outbound) its far side says 440 Hz, and it pulls what it sends in 60 ms
// frames as meowcaller does, recording it from the answer on. It is a VideoSource, as
// wa.Leg: its camera writes only once the video scenario starts it; and a VideoTarget: shown
// is what the bridge sends it of your camera.
type e2eLeg struct {
	*e2evideo.Source
	shown    e2evideo.Capture
	pause    videoPause
	say      media.Source
	people   *e2ePeople // a group call's; else nil
	tx       media.Switch
	ready    chan struct{}
	accepted chan struct{}
	done     chan struct{}
	stop     chan struct{}

	mu       sync.Mutex
	log      []string // "answer", "reject", "drop", "hangup <reason>", "play nil"
	answered bool
	rec      []float32
	reason   string
	closed   bool
}

func newE2ELeg(clip [][]byte) *e2eLeg {
	return newE2ELegSaying(clip, media.NewClip(e2eSine(e2eWAHz), true))
}

// newE2ELegSaying is an e2eLeg whose far side says say.
func newE2ELegSaying(clip [][]byte, say media.Source) *e2eLeg {
	l := &e2eLeg{Source: e2evideo.NewSource(clip), say: say,
		ready: make(chan struct{}), accepted: make(chan struct{}), done: make(chan struct{}), stop: make(chan struct{})}
	go l.pull()
	return l
}

func (l *e2eLeg) pull() {
	tick := time.NewTicker(60 * time.Millisecond)
	defer tick.Stop()
	buf := make([]float32, media.Samples(60*time.Millisecond))
	for {
		select {
		case <-l.stop:
			return
		case <-l.done:
			return
		case <-tick.C:
		}
		if !l.tx.ReadPCM(buf) {
			clear(buf)
		}
		l.mu.Lock()
		if l.answered {
			l.rec = append(l.rec, buf...)
		}
		l.mu.Unlock()
	}
}

func (l *e2eLeg) record(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log = append(l.log, s)
}

func (l *e2eLeg) calls() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.log)
}

func (l *e2eLeg) recorded() []float32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.rec)
}

func (l *e2eLeg) end(reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.done:
	default:
		l.reason = reason
		close(l.done)
	}
}

func (l *e2eLeg) close() {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.stop)
	}
	l.mu.Unlock()
	l.Source.Close()
	if l.people != nil {
		for _, who := range l.people.all {
			who.Source.Close()
		}
	}
}

func (l *e2eLeg) Play(src media.Source) {
	if src == nil {
		l.record("play nil")
	}
	l.tx.Set(src)
}
func (l *e2eLeg) AudioOut() media.Source { return l }
func (l *e2eLeg) VideoIn(requestKeyframe func()) media.VideoSink {
	l.pause.sink = l.shown.VideoIn(requestKeyframe)
	return &l.pause
}

// PauseMedia is meowcaller's for our video (its SetMediaPaused); the voice we play is
// recorded all the time, as wa.Leg pulls it.
func (l *e2eLeg) PauseMedia(paused bool) {
	if l.pause.set(paused) {
		l.shown.Ask()
	}
}

// videoPause loses the frames of a pause, and those after it up to an IDR.
type videoPause struct {
	sink media.VideoSink

	mu           sync.Mutex
	paused, lost bool // lost: frames were, and no IDR came since
}

// set reports whether an IDR is to be asked for now.
func (p *videoPause) set(paused bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.paused = paused
	return !paused && p.lost
}

func (p *videoPause) is() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.paused
}

func (p *videoPause) WriteVideo(f media.VideoFrame) {
	p.mu.Lock()
	p.lost = p.paused || p.lost && !f.Key()
	lost := p.lost
	p.mu.Unlock()
	if !lost {
		p.sink.WriteVideo(f)
	}
}

func (p *videoPause) SetVideoActive(on bool) { p.sink.SetVideoActive(on) }

// ReadPCM is AudioOut: the far side's tone once answered.
func (l *e2eLeg) ReadPCM(dst []float32) bool {
	l.mu.Lock()
	answered := l.answered
	l.mu.Unlock()
	return answered && l.say.ReadPCM(dst)
}
func (l *e2eLeg) Hangup(reason string)  { l.record("hangup " + reason); l.end(reason) }
func (l *e2eLeg) Done() <-chan struct{} { return l.done }
func (l *e2eLeg) EndReason() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reason
}
func (l *e2eLeg) Answer() error { l.record("answer"); l.pickUp(); return nil }

// accept is the callee accepting the outgoing call, or every member of the group.
func (l *e2eLeg) accept() {
	if l.people != nil {
		l.people.enter(l.people.all...)
	}
	l.pickUp()
	close(l.accepted)
}

func (l *e2eLeg) pickUp() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.answered {
		l.answered = true
		close(l.ready)
	}
}
func (l *e2eLeg) Accepted() <-chan struct{} { return l.accepted }
func (l *e2eLeg) Reject() error             { l.record("reject"); l.end("rejected"); return nil }
func (l *e2eLeg) EndLocally(reason string) bool {
	if l.EndReason() != "" {
		return false
	}
	l.record("drop")
	l.end(reason)
	return true
}
func (l *e2eLeg) Ready() <-chan struct{} { return l.ready }

// Refused is wa.Leg's: WhatsApp's server refused the offer ("server:<code>").
func (l *e2eLeg) Refused() bool { return strings.HasPrefix(l.EndReason(), "server:") }

// Stats reports a second of inbound audio per call once answered, so the watchdog
// stays quiet.
func (l *e2eLeg) Stats() (rx, tx media.RingStats) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.answered {
		rx.In = media.SampleRate
	}
	return rx, tx
}

var (
	_ bridge.VideoSource = (*e2eLeg)(nil)
	_ bridge.VideoTarget = (*e2eLeg)(nil)
)

// e2eRing is a ring notification as bob's /notifications lists it.
type e2eRing struct {
	ID      id.EventID
	Sender  id.UserID
	Content map[string]any
	Actions []any
}

// waitRing waits for bob's /notifications to list a new ring sent after since.
func (e *e2eEnv) waitRing(t *testing.T, since time.Time) e2eRing {
	t.Helper()
	var resp struct {
		Notifications []struct {
			Actions []any `json:"actions"`
			Event   struct {
				ID      id.EventID     `json:"event_id"`
				Sender  id.UserID      `json:"sender"`
				Type    string         `json:"type"`
				TS      int64          `json:"origin_server_ts"`
				Content map[string]any `json:"content"`
			} `json:"event"`
		} `json:"notifications"`
	}
	u := e.human.BuildURLWithQuery(mautrix.ClientURLPath{"v3", "notifications"}, map[string]string{"limit": "20"})
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		resp.Notifications = nil
		if _, err := e.human.MakeRequest(t.Context(), http.MethodGet, u, nil, &resp); err != nil {
			t.Fatalf("GET /notifications: %v", err)
		}
		for _, n := range resp.Notifications {
			if n.Event.Type == rtc.NotificationType && n.Event.TS >= since.UnixMilli() && !e.rings[n.Event.ID] {
				e.rings[n.Event.ID] = true
				return e2eRing{ID: n.Event.ID, Sender: n.Event.Sender, Content: n.Event.Content, Actions: n.Actions}
			}
		}
	}
	t.Fatal("bob's /notifications never listed the ring")
	return e2eRing{}
}

// checkRing: the ghost rings bob only (the bot is a service member), with Synapse's
// msc4075 push actions.
func (e *e2eEnv) checkRing(t *testing.T, r e2eRing) {
	t.Helper()
	mentions, _ := r.Content["m.mentions"].(map[string]any)
	if r.Sender != e.rooms["A"].Ghost || !reflect.DeepEqual(mentions["user_ids"], []any{string(e.human.UserID)}) ||
		r.Content["notification_type"] != "ring" {
		got, _ := json.Marshal(r.Content)
		t.Errorf("ring from %s: %s; want the ghost ringing bob only", r.Sender, got)
	}
	wantActions := []any{"notify", map[string]any{"set_tweak": "sound", "value": "ring"}}
	if !reflect.DeepEqual(r.Actions, wantActions) {
		got, _ := json.Marshal(r.Actions)
		t.Errorf("push actions = %s, want notify + sound ring", got)
	}
}

// decline declines notification as bob, in Element X's shape.
func (e *e2eEnv) decline(t *testing.T, room id.RoomID, notification id.EventID) {
	t.Helper()
	if err := rtc.Decline(t.Context(), e.human, room, notification); err != nil {
		t.Fatal(err)
	}
}

// rawJoin sends a call.member for bob without joining LiveKit, as Element Call's first
// step; it returns the state key and the event ID.
func (e *e2eEnv) rawJoin(t *testing.T, room id.RoomID) (string, id.EventID) {
	t.Helper()
	return e.rawJoinAs(t, e.human, room, "E2ERAW")
}

// rawJoinAs is rawJoin as cli's user on device.
func (e *e2eEnv) rawJoinAs(t *testing.T, cli *mautrix.Client, room id.RoomID, device id.DeviceID) (string, id.EventID) {
	t.Helper()
	svc, err := rtc.ServiceURL(t.Context(), cli)
	if err != nil {
		t.Fatal(err)
	}
	key := rtc.StateKey(cli.UserID, device, "10")
	resp, err := cli.SendStateEvent(t.Context(), room, rtc.CallMemberEventType, key,
		rtc.MemberContent(cli.UserID, device, svc, room, rtc.IntentAudio))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.rawLost(t, cli, room, key) })
	return key, resp.EventID
}

func (e *e2eEnv) rawLeave(t *testing.T, room id.RoomID, key string) {
	e.rawLeaveAs(t, e.human, room, key)
}

// rawLeaveAs ends rawJoinAs's membership as a hangup: the participant leaves LiveKit first.
func (e *e2eEnv) rawLeaveAs(t *testing.T, cli *mautrix.Client, room id.RoomID, key string) {
	t.Helper()
	device := strings.TrimSuffix(strings.TrimPrefix(key, "_"+string(cli.UserID)+"_"), "_m.call")
	sfu := e.sfu(t, cli, room, id.DeviceID(device))
	e2evideo.HangUp(t, sfu.URL, sfu.JWT)
	e.rawLost(t, cli, room, key)
}

// rawLost ends a membership as the homeserver does for a client it lost.
func (e *e2eEnv) rawLost(t *testing.T, cli *mautrix.Client, room id.RoomID, key string) {
	if _, err := cli.SendStateEvent(context.Background(), room, rtc.CallMemberEventType, key, map[string]any{}); err != nil {
		t.Error(err)
	}
}

// notify sends Element Call's ring notification for bob's membership member.
func (e *e2eEnv) notify(t *testing.T, room id.RoomID, member id.EventID) id.EventID {
	t.Helper()
	resp, err := e.human.SendMessageEvent(t.Context(), room, rtc.NotificationEventType, map[string]any{
		"m.mentions": map[string]any{"user_ids": []any{}, "room": true}, "notification_type": "ring",
		"m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": member},
		"sender_ts":    time.Now().UnixMilli(), "lifetime": 30000, "m.call.intent": "audio"})
	if err != nil {
		t.Fatal(err)
	}
	return resp.EventID
}

// timeline is room's timeline since since, oldest first.
func (e *e2eEnv) timeline(t *testing.T, room id.RoomID, since time.Time) []*event.Event {
	t.Helper()
	var out []*event.Event
	for from := ""; ; {
		resp, err := e.human.Messages(t.Context(), room, from, "", mautrix.DirectionBackward, nil, 100)
		if err != nil {
			t.Fatal(err)
		}
		older := false
		for _, evt := range resp.Chunk {
			if evt.Timestamp >= since.UnixMilli() {
				out = append(out, evt)
			} else {
				older = true
			}
		}
		if older || len(resp.Chunk) == 0 || resp.End == "" {
			break
		}
		from = resp.End
	}
	slices.Reverse(out)
	return out
}

// notices are the message bodies from sender in room since since.
func (e *e2eEnv) notices(t *testing.T, room id.RoomID, sender id.UserID, since time.Time) []string {
	t.Helper()
	var got []string
	for _, evt := range e.timeline(t, room, since) {
		if evt.Type.Type == event.EventMessage.Type && evt.Sender == sender {
			if body, _ := evt.Content.Raw["body"].(string); body != "" {
				got = append(got, body)
			}
		}
	}
	return got
}

// checkNotices: sender posted exactly one notice since start, beginning with want (no
// start notice in a portal).
func (e *e2eEnv) checkNotices(t *testing.T, room id.RoomID, sender id.UserID, start time.Time, want string) {
	t.Helper()
	var got []string
	e2eWaitFor(t, "the end notice", 10*time.Second, func() bool {
		got = e.notices(t, room, sender, start)
		return len(got) > 0
	})
	if len(got) != 1 || !strings.HasPrefix(got[0], want) {
		t.Errorf("notices from %s = %q, want one starting %q", sender, got, want)
	}
}

// decliners are the senders of declines of notification in room since since.
func (e *e2eEnv) decliners(t *testing.T, room id.RoomID, notification id.EventID, since time.Time) []id.UserID {
	var out []id.UserID
	for _, evt := range e.timeline(t, room, since) {
		if rtc.DeclinedNotification(evt) == notification {
			out = append(out, evt.Sender)
		}
	}
	return out
}

func (e *e2eEnv) stateContent(t *testing.T, room id.RoomID, typ, key string) map[string]any {
	t.Helper()
	var content map[string]any
	err := e.human.StateEvent(t.Context(), room, event.Type{Type: typ, Class: event.StateEventType}, key, &content)
	if err != nil && !errors.Is(err, mautrix.MNotFound) {
		t.Fatal(err)
	}
	return content
}

func (e *e2eEnv) stateEventID(t *testing.T, room id.RoomID, typ, key string) id.EventID {
	t.Helper()
	evt, err := e.human.FullStateEvent(t.Context(), room, event.Type{Type: typ, Class: event.StateEventType}, key)
	if err != nil {
		t.Fatal(err)
	}
	return evt.ID
}

// eventLevel is the power level call.member needs in room.
func (e *e2eEnv) eventLevel(t *testing.T, room id.RoomID) int {
	t.Helper()
	pl := &event.PowerLevelsEventContent{}
	if err := e.human.StateEvent(t.Context(), room, event.StatePowerLevels, "", pl); err != nil {
		t.Fatal(err)
	}
	return pl.GetEventLevel(rtc.CallMemberEventType)
}

// subscribe joins room's LiveKit call as an in-process viewer of bob's on device (lk-jwt's
// identity is user:device). It sends no call.member: the hub does not count it as in
// the call.
func (e *e2eEnv) subscribe(t *testing.T, room id.RoomID, device id.DeviceID) *e2evideo.Subscriber {
	t.Helper()
	sfu := e.sfu(t, e.human, room, device)
	return e2evideo.Join(t, sfu.URL, sfu.JWT, e.log.With().Str("leg", string(device)).Logger())
}

// sfu is the LiveKit server and token of as's user on device in room.
func (e *e2eEnv) sfu(t *testing.T, as *mautrix.Client, room id.RoomID, device id.DeviceID) rtc.SFU {
	t.Helper()
	cli, err := mautrix.NewClient(e.hs, as.UserID, as.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	cli.DeviceID = device
	svc, err := rtc.ServiceURL(t.Context(), cli)
	if err != nil {
		t.Fatal(err)
	}
	sfu, err := rtc.GetSFU(t.Context(), &http.Client{}, cli, svc, room)
	if err != nil {
		t.Fatal(err)
	}
	return sfu
}

// lastLine is the fields of the hubs' last log line with message msg.
func (e *e2eEnv) lastLine(t *testing.T, msg string) map[string]any {
	t.Helper()
	lines := strings.Split(e.logs.String(), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		var m map[string]any
		if json.Unmarshal([]byte(lines[i]), &m) == nil && m["message"] == msg {
			return m
		}
	}
	t.Fatalf("no %q line in the log", msg)
	return nil
}

// checkLeft: user's membership on device is {} after the call.
func (e *e2eEnv) checkLeft(t *testing.T, room id.RoomID, user id.UserID, device id.DeviceID) {
	t.Helper()
	if c := e.stateContent(t, room, rtc.CallMemberType, rtc.StateKey(user, device, "10")); len(c) != 0 {
		t.Errorf("%s's call.member is %v after the call, want {}", user, c)
	}
}

func (e *e2eEnv) dir(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(e.workdir, name)
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// recording is lk-test's one recording in dir (the ghost's track).
func (e *e2eEnv) recording(t *testing.T, dir string) []float32 {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the ghost's track)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// e2eLKTest is lk-test running as bob.
type e2eLKTest struct {
	cmd  *exec.Cmd
	log  string
	done chan error
}

// lkTest starts lk-test as bob in portal A: it joins (its call.member is what Element
// Call sends), publishes 660 Hz, records the others' tracks and leaves after dur.
func (e *e2eEnv) lkTest(t *testing.T, dir string, dur time.Duration) *e2eLKTest {
	t.Helper()
	return e.lkTestAs(t, dir, dur, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
}

// lkTestAs is lkTest as whoever the login flags name.
func (e *e2eEnv) lkTestAs(t *testing.T, dir string, dur time.Duration, login ...string) *e2eLKTest {
	t.Helper()
	return e.lkTestIn(t, e.rooms["A"].ID, e.password, e2eHumanHz, dir, dur, login...)
}

// lkTestIn is lk-test in room, publishing tone, as whoever the login flags name (password
// for its first login).
func (e *e2eEnv) lkTestIn(t *testing.T, room id.RoomID, password string, tone int, dir string, dur time.Duration,
	login ...string) *e2eLKTest {
	t.Helper()
	logf, err := os.Create(filepath.Join(dir, "lk-test.log"))
	if err != nil {
		t.Fatal(err)
	}
	args := append([]string{"lk-test"}, login...)
	args = append(args, "-tone", fmt.Sprint(tone), "-max-duration", dur.String(), "-record-dir", dir, string(room))
	cmd := exec.Command(e.lktest, args...)
	cmd.Env = append(os.Environ(), "WA_RTC_PASSWORD="+password, "NO_COLOR=1")
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	l := &e2eLKTest{log: logf.Name(), cmd: cmd, done: make(chan error, 1)}
	go func() { l.done <- cmd.Wait(); logf.Close() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	return l
}

func (l *e2eLKTest) wait(t *testing.T) {
	t.Helper()
	select {
	case err := <-l.done:
		t.Logf("lk-test exited: %v (log: %s)", err, l.log)
	case <-time.After(45 * time.Second):
		t.Error("lk-test did not exit")
	}
}

func e2eClient(t *testing.T, hs, token string) *mautrix.Client {
	t.Helper()
	cli, err := mautrix.NewClient(hs, "", token)
	if err != nil {
		t.Fatal(err)
	}
	who, err := cli.Whoami(t.Context())
	if err != nil {
		t.Fatalf("whoami: %v", err)
	}
	cli.UserID, cli.DeviceID = who.UserID, who.DeviceID
	return cli
}

func e2eWaitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !cond(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// e2eSine is one second of a 0.3 sine at hz (a whole number of periods: it loops
// without a click).
func e2eSine(hz int) []float32 {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = 0.3 * float32(math.Sin(2*math.Pi*float64(hz)*float64(i)/media.SampleRate))
	}
	return s
}

func e2eTrim(x []float32, head, tail time.Duration) []float32 {
	h, tl := media.Samples(head), media.Samples(tail)
	if len(x) < h+tl {
		return nil
	}
	return x[h : len(x)-tl]
}

// e2eTone checks that every whole second of x carries want (amplitude ≥ 0.1, the
// sources send 0.3) and none of others (each ≤ a tenth of want).
func e2eTone(t *testing.T, what string, x []float32, want int, others ...int) {
	t.Helper()
	secs := len(x) / media.SampleRate
	if secs < 3 {
		t.Errorf("%s: only %d whole seconds of audio", what, secs)
		return
	}
	bad := 0
	for i := range secs {
		w := x[i*media.SampleRate : (i+1)*media.SampleRate]
		a := e2eGoertzel(w, want)
		clean := a >= 0.1
		for _, other := range others {
			clean = clean && e2eGoertzel(w, other) <= a/10
		}
		if !clean {
			bad++
		}
	}
	t.Logf("%s: %d of %d s carry a clean %d Hz", what, secs-bad, secs, want)
	if bad > 0 {
		t.Errorf("%s: %d of %d seconds lack a clean %d Hz", what, bad, secs, want)
	}
}

// e2eGoertzel is the amplitude of the hz component of x.
func e2eGoertzel(x []float32, hz int) float64 {
	c := 2 * math.Cos(2*math.Pi*float64(hz)/media.SampleRate)
	var s1, s2 float64
	for _, v := range x {
		s1, s2 = float64(v)+c*s1-s2, s1
	}
	return 2 * math.Sqrt(s1*s1+s2*s2-c*s1*s2) / float64(len(x))
}
