//go:build e2e

package portal

// m8b-plan §7.2's local e2e (tests/m8b/e2e.sh): group calls whose people have tiles, with 1, 3,
// 8 and 31 people who each say a tone of their own. The hub, Synapse, lk-jwt and LiveKit are
// real, the WhatsApp leg is TestE2EGroup's fake; bob and alice are in this process, with
// real media (e2eEar), so what they hear is known frame by frame. Besides TestE2EGroup's
// variables:
//
//	WA_RTC_E2E_LK_URL, WA_RTC_E2E_LK_KEY, WA_RTC_E2E_LK_SECRET  the harness's livekit-server
//	WA_RTC_E2E_BIGROOM  TestE2ETilesBigRoom only: how many more ghosts the room has
//	WA_RTC_E2E_CPU      TestE2ETilesCPU only: seconds per measurement

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/internal/e2evideo"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	tilesMost   = 31   // as many people as a group call has besides us
	camerasMost = 6    // as many cameras as a call shows (pkg/bridge)
	tilesAmp    = 0.06 // of each voice, so that 31 on the bot's track do not clip
)

// tilesHz is what the i-th person says: odd multiples of 50 Hz, which 20 ms frames tell
// apart, and none is a multiple of two of another, bob's 660 or alice's 1000 Hz.
func tilesHz(i int) int { return 350 + 100*i }

// tilesVoice is one second of it. The phases keep the peak of many voices low.
func tilesVoice(i int) []float32 {
	s := make([]float32, media.SampleRate)
	phase := math.Pi * float64(i*i) / tilesMost
	for k := range s {
		s[k] = float32(tilesAmp * math.Sin(2*math.Pi*float64(tilesHz(i))*float64(k)/media.SampleRate+phase))
	}
	return s
}

// tilesLID is the i-th person's LID, tilesPerson their peer, tilesGhost their ghost.
func tilesLID(i int) string { return fmt.Sprint(100000000000100 + i) }

func tilesPerson(i int) string { return tilesLID(i) + "@lid" }

func (e *e2eEnv) tilesGhost(i int) id.UserID {
	return id.NewUserID("whatsapp_lid-"+tilesLID(i), e.botID.Homeserver())
}

// e2ePeople are the people of a fake group leg (bridge.People): who is in the call is the
// test's, out is everyone not taken.
type e2ePeople struct {
	all     []*e2ePerson
	out     *media.Mixer
	changed chan struct{}

	mu sync.Mutex
	in []*e2ePerson
}

type e2ePerson struct {
	p     *e2ePeople
	id    string
	n     int // from 1
	voice *media.Clip
	here  atomic.Bool // in the call
	leave func()      // out of p.out; nil while taken

	*e2evideo.Source // their camera, off until a test starts it
}

// ReadPCM is the person's voice: a leg has none of someone who left.
func (x *e2ePerson) ReadPCM(dst []float32) bool { return x.here.Load() && x.voice.ReadPCM(dst) }

func newE2EPeople() *e2ePeople {
	return &e2ePeople{out: media.NewMixer(), changed: make(chan struct{}, 1)}
}

func (p *e2ePeople) person(id string, voice []float32) *e2ePerson {
	x := &e2ePerson{p: p, id: id, n: len(p.all) + 1, voice: media.NewClip(voice, true), Source: e2evideo.NewSource(nil)}
	x.leave = p.out.Add(x)
	return x
}

// enter and exit change who is in the call.
func (p *e2ePeople) enter(who ...*e2ePerson) {
	p.mu.Lock()
	for _, x := range who {
		if !slices.Contains(p.in, x) {
			p.in = append(p.in, x)
			x.here.Store(true)
		}
	}
	p.mu.Unlock()
	p.wake()
}

func (p *e2ePeople) exit(who ...*e2ePerson) {
	p.mu.Lock()
	for _, x := range who {
		p.in = slices.DeleteFunc(p.in, func(o *e2ePerson) bool { return o == x })
		x.here.Store(false)
	}
	p.mu.Unlock()
	p.wake()
}

func (p *e2ePeople) wake() {
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

func (p *e2ePeople) Connected() []bridge.Person {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []bridge.Person
	for _, x := range p.in {
		out = append(out, x)
	}
	return out
}

func (p *e2ePeople) Changed() <-chan struct{} { return p.changed }

func (x *e2ePerson) ID() string { return x.id }

func (x *e2ePerson) Number() int { return x.n }

func (x *e2ePerson) Take() media.Source {
	x.p.mu.Lock()
	defer x.p.mu.Unlock()
	if x.leave != nil {
		x.leave()
		x.leave = nil
	}
	return x
}

func (x *e2ePerson) Return() {
	x.p.mu.Lock()
	defer x.p.mu.Unlock()
	if x.leave == nil {
		x.leave = x.p.out.Add(x)
	}
}

// People are a group leg's (bridge.PeopleSource).
func (l *e2eLeg) People() bridge.People {
	if l.people == nil {
		return nil
	}
	return l.people
}

var _ bridge.PeopleSource = (*e2eLeg)(nil)

// e2eEar is a Matrix user in the room's call with real media: it says a tone and keeps every
// frame it gets, by the sender's identity.
type e2eEar struct {
	e     *e2eEnv
	call  id.RoomID
	room  *lk.Room
	leave func() // its membership, then LiveKit

	mu    sync.Mutex
	heard map[string][]e2eFrame
}

type e2eFrame struct {
	at  time.Time
	pcm []float32
}

type earSink struct {
	ear      *e2eEar
	identity string
}

func (s earSink) WritePCM(pcm []float32) {
	s.ear.mu.Lock()
	defer s.ear.mu.Unlock()
	s.ear.heard[s.identity] = append(s.ear.heard[s.identity], e2eFrame{time.Now(), slices.Clone(pcm)})
}

// attend joins room's call as cli's user on device, saying hz: the membership first, as
// Element Call does.
func (e *e2eEnv) attend(t *testing.T, cli *mautrix.Client, room id.RoomID, device id.DeviceID, hz int) *e2eEar {
	t.Helper()
	key, _ := e.rawJoinAs(t, cli, room, device)
	ear := &e2eEar{e: e, call: room, heard: map[string][]e2eFrame{}}
	sfu := e.sfu(t, cli, room, device)
	var err error
	ear.room, err = lk.Join(t.Context(), lk.Options{URL: sfu.URL, Token: sfu.JWT,
		Log:     e.log.With().Str("leg", string(device)).Logger().Level(2),
		OnAudio: func(tr lk.RemoteTrack) media.Sink { return earSink{ear, tr.Identity} }})
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	ear.leave = func() {
		once.Do(func() { e.rawLost(t, cli, room, key); ear.room.Close() })
	}
	t.Cleanup(ear.leave)
	if err := ear.room.Publish(context.WithoutCancel(t.Context()), "e2e", media.NewClip(e2eSine(hz), true), media.RealClock{}); err != nil {
		t.Fatal(err)
	}
	return ear
}

// shown are the times from which identity had a membership in room's call and from which it
// had none, in turn, as the room's events came.
func (e *e2eEnv) shown(room id.RoomID, identity string) []time.Time {
	at := strings.LastIndexByte(identity, ':')
	key := rtc.StateKey(id.UserID(identity[:at]), id.DeviceID(identity[at+1:]), "10")
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []time.Time
	for _, m := range e.tapped {
		if m.RoomID == room && *m.StateKey == key && (len(m.Content.Raw) > 0) == (len(out)%2 == 0) {
			out = append(out, m.at)
		}
	}
	return out
}

// shownAt reports whether times (shown's) have a membership at at.
func shownAt(times []time.Time, at time.Time) bool {
	n := 0
	for _, t := range times {
		if !t.After(at) {
			n++
		}
	}
	return n%2 == 1
}

// frames are what is heard of identity from since on: Element plays a track only while its
// sender has a membership.
func (r *e2eEar) frames(identity string, since time.Time) []e2eFrame {
	times := r.e.shown(r.call, identity)
	return slices.DeleteFunc(r.track(identity, since), func(f e2eFrame) bool { return !shownAt(times, f.at) })
}

// track is everything identity sent from since on.
func (r *e2eEar) track(identity string, since time.Time) []e2eFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	fs := r.heard[identity]
	i := len(fs)
	for i > 0 && !fs[i-1].at.Before(since) {
		i--
	}
	return slices.Clone(fs[i:])
}

// says reports whether f carries person i's voice.
func (f e2eFrame) says(i int) bool { return e2eGoertzel(f.pcm, tilesHz(i)) >= tilesAmp/2 }

// hears reports whether person i's voice came from identity for the last 300 ms.
func (r *e2eEar) hears(identity string, i int) bool {
	fs := r.frames(identity, time.Now().Add(-300*time.Millisecond))
	n := 0
	for _, f := range fs {
		if f.says(i) {
			n++
		}
	}
	return n >= 10 && n*10 >= len(fs)*9
}

// tilesRun is one group call of TestE2ETiles.
type tilesRun struct {
	e        *e2eEnv
	x        *e2eHub
	start    time.Time
	accepted time.Time
	leg      *e2eLeg
	bob      *e2eEar
	people   []*e2ePerson
}

func (e *e2eEnv) ghostID(i int) string { return string(e.tilesGhost(i)) + ":" + string(GhostDevice) }
func (e *e2eEnv) botIdentity() string  { return string(e.botID) + ":" + string(BotDevice) }

// tilesCall starts a call to n people of G, `!wa call` with args; they all connect at once at
// the accept.
func (e *e2eEnv) tilesCall(t *testing.T, x *e2eHub, n int, args ...string) *tilesRun {
	t.Helper()
	g := e.rooms["G"]
	targets := make([]string, n)
	for i := range targets {
		targets[i] = tilesPerson(i)
	}
	x.sess.mu.Lock()
	x.sess.groups = map[string][]string{g.Peer: targets}
	x.sess.voice = tilesVoice
	x.sess.mu.Unlock()
	r := &tilesRun{e: e, x: x, start: time.Now()}
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, args); got != replyGroupRing && got != replyGroupVideoRing {
		t.Fatalf("CallCommand = %q", got)
	}
	e.waitRing(t, r.start)
	r.bob = e.attend(t, e.human, g.ID, "E2ERAW", e2eHumanHz)
	r.leg = x.sess.dialled(t, 20*time.Second)
	r.people = r.leg.people.all
	e2eWaitFor(t, "the bot's track", 15*time.Second, func() bool { return len(r.bob.frames(e.botIdentity(), r.start)) > 0 })
	r.accepted = time.Now()
	r.leg.accept()
	return r
}

// onTile and onBot wait until bob hears person i there, and return how long it took.
func (r *tilesRun) onTile(t *testing.T, i int, timeout time.Duration) {
	r.on(t, r.e.ghostID(i), i, timeout)
}
func (r *tilesRun) onBot(t *testing.T, i int, timeout time.Duration) {
	r.on(t, r.e.botIdentity(), i, timeout)
}

func (r *tilesRun) on(t *testing.T, identity string, i int, timeout time.Duration) {
	t.Helper()
	e2eWaitFor(t, fmt.Sprintf("person %d on %s", i, identity), timeout, func() bool { return r.bob.hears(identity, i) })
}

// bot reports whether the bot's tile is there.
func (r *tilesRun) bot() bool {
	return shownAt(r.e.shown(r.e.rooms["G"].ID, r.e.botIdentity()), time.Now())
}

// hides waits until the bot's tile is hidden, and is how often it has been.
func (r *tilesRun) hides(t *testing.T, timeout time.Duration) int {
	t.Helper()
	e2eWaitFor(t, "the bot's tile to hide", timeout, func() bool { return !r.bot() })
	return r.botMoves() / 2
}

// botMoves counts the bot's joins and leaves in this call.
func (r *tilesRun) botMoves() int {
	times := r.e.shown(r.e.rooms["G"].ID, r.e.botIdentity())
	return len(slices.DeleteFunc(times, func(at time.Time) bool { return at.Before(r.start) }))
}

// clean checks d of what bob hears from now on: each of people's ghosts carries that person's
// voice alone, and the bot's track exactly the voices of bots. For none it is silent, and
// the bot's tile hidden: from soon on, and then all the time.
func (r *tilesRun) clean(t *testing.T, d time.Duration, people, bots []int) {
	t.Helper()
	if len(bots) == 0 {
		r.hides(t, 4*time.Second)
	}
	from, moves := time.Now(), r.botMoves()
	time.Sleep(d)
	if n := r.botMoves(); n != moves || r.bot() != (len(bots) > 0) {
		t.Errorf("the bot's tile joined or left %d times in %v; it is there: %v", n-moves, d, r.bot())
	}
	check := func(identity string, want ...int) {
		t.Helper()
		var pcm []float32
		for _, f := range r.bob.track(identity, from) {
			pcm = append(pcm, f.pcm...)
		}
		secs := len(pcm) / media.SampleRate
		if float64(secs) < d.Seconds()-1.5 {
			t.Errorf("%s: only %d s of audio in %v", identity, secs, d)
		}
		for s := range secs {
			w := pcm[s*media.SampleRate : (s+1)*media.SampleRate]
			for i := range r.people {
				if a := e2eGoertzel(w, tilesHz(i)); slices.Contains(want, i) != (a >= tilesAmp/2) || a < tilesAmp/2 && a > tilesAmp/20 {
					t.Errorf("%s, second %d: person %d's voice at %.4f; it should carry %v", identity, s, i, a, want)
				}
			}
			for _, hz := range []int{e2eHumanHz, e2eSecondHz, e2eRingbackHz} {
				if a := e2eGoertzel(w, hz); a > tilesAmp/20 {
					t.Errorf("%s, second %d: %d Hz at %.4f", identity, s, hz, a)
				}
			}
		}
	}
	for _, i := range people {
		check(r.e.ghostID(i), i)
	}
	check(r.e.botIdentity(), bots...)
}

// lost checks that bob missed none of people for longer than most at a time from since to now,
// wherever they were: the longest time between two frames with their voice.
func (r *tilesRun) lost(t *testing.T, people []int, since time.Time, most time.Duration) {
	t.Helper()
	var out []time.Duration
	for _, i := range people {
		at := []time.Time{since, time.Now()}
		for _, identity := range []string{r.e.botIdentity(), r.e.ghostID(i)} {
			for _, f := range r.bob.frames(identity, since) {
				if f.says(i) {
					at = append(at, f.at)
				}
			}
		}
		slices.SortFunc(at, time.Time.Compare)
		var gap time.Duration
		for k := range at[1:] {
			gap = max(gap, at[k+1].Sub(at[k]))
		}
		out = append(out, gap.Round(time.Millisecond))
		if gap > most {
			t.Errorf("person %d was not heard for %v", i, gap)
		}
	}
	slices.Sort(out)
	t.Logf("not heard for at most: min %v, median %v, max %v of %d people", out[0], out[len(out)/2], out[len(out)-1], len(out))
}

// end ends the call by bob's leave and checks what it leaves behind; the bot's tile was hidden
// hides times. The far side heard bob alone, and all the time.
func (r *tilesRun) end(t *testing.T, opened, noGhost, hides int) {
	t.Helper()
	r.bob.leave()
	r.x.idle(t, r.e.rooms["G"].ID, 20*time.Second)
	r.e.checkTiles(t, r.start, opened, noGhost)
	if l := r.e.callOverLine(t, r.start); e2eCount(l["tiles_own_hides"]) != hides || l["rejoins"] != 0.0 || l["keepalive_errors"] != 0.0 {
		t.Errorf("call over %v, want tiles_own_hides %d and no keep-alive trouble", l, hides)
	}
	others := []int{e2eSecondHz}
	for i := range r.people {
		others = append(others, tilesHz(i))
	}
	e2eTone(t, "what the WhatsApp people hear", e2eTrim(r.leg.recorded(), 2*time.Second, time.Second), e2eHumanHz, others...)
	time.Sleep(e2ePause)
}

func upTo(n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = i
	}
	return s
}

// faults lets a test answer the hub's Matrix requests itself.
type faults struct {
	hook atomic.Pointer[func(r *http.Request) (*http.Response, error)] // nil, nil: pass it on
}

func (f *faults) RoundTrip(r *http.Request) (*http.Response, error) {
	if h := f.hook.Load(); h != nil {
		if resp, err := (*h)(r); resp != nil || err != nil {
			return resp, err
		}
	}
	return http.DefaultTransport.RoundTrip(r)
}

func (f *faults) set(h func(r *http.Request) (*http.Response, error)) { f.hook.Store(&h) }

// as is the user r acts as.
func as(r *http.Request) id.UserID { return id.UserID(r.URL.Query().Get("user_id")) }

func (f *faults) client(e *e2eEnv) func(id.UserID) *mautrix.Client {
	return func(user id.UserID) *mautrix.Client {
		cli := e.as.NewMautrixClient(user)
		cli.Client = &http.Client{Transport: f}
		return cli
	}
}

// newTilesEnv is a run with G, whose ghosts are those of 31 people and extra.
func newTilesEnv(t *testing.T, extra ...id.UserID) *e2eEnv {
	get := e2eGetenv(t, "tests/m8b/e2e.sh")
	get("WA_RTC_E2E_LK_URL") // first: the other suites skip here
	e := newE2EEnv(t, get)
	e.second = e2eClient(t, e.hs, get("WA_RTC_E2E_SECOND_TOKEN"))
	e.groupCalls = GroupCalls{Users: []id.UserID{e.human.UserID}, Multi: true, Video: true}
	e.res.members = map[string]id.UserID{}
	var ghosts []id.UserID
	for i := range tilesMost {
		ghosts = append(ghosts, e.tilesGhost(i))
		e.res.members[tilesPerson(i)] = e.tilesGhost(i)
	}
	e.setupGroup(t, append(ghosts, extra...)...)
	return e
}

func TestE2ETiles(t *testing.T) {
	e := newTilesEnv(t)
	f := &faults{}
	x := e.newHub(t, f.client(e), nil, nil)
	for _, n := range []int{1, 3, 8, tilesMost} {
		t.Run(fmt.Sprintf("%d people: a tile each, the bot hidden, WhatsApp hears you alone", n), func(t *testing.T) {
			e.testTiles(t, x, n)
		})
	}
	t.Run("no ghost: heard on the bot; a failed ghost: there until the retry", func(t *testing.T) { e.testTileFails(t, x, f) })
	t.Run("leave and return, also during the close", func(t *testing.T) { e.testTileReturns(t, x, f) })
	t.Run("the bot's tile: back for an outsider and for nobody, hung up while hidden", func(t *testing.T) { e.testBotTile(t, x) })
	t.Run("video: your camera alone goes to WhatsApp, also behind the hidden bot", func(t *testing.T) { e.testTilesCamera(t, x) })
	t.Run("cameras: each on its tile, six at once", func(t *testing.T) { e.testPeopleCameras(t, x) })
	t.Run("a killed tile connection", func(t *testing.T) { e.testTileLost(t, x) })
	t.Run("a ghost leaves the room", func(t *testing.T) { e.testGhostLeaves(t, x) })
	t.Run("your connection lost and back: the tiles stay", func(t *testing.T) { e.testTilesHeld(t, x) })
	t.Run("your connection lost and back in a video call: the cameras", func(t *testing.T) { e.testCamerasHeld(t, x) })
	t.Run("burst: people come and go", func(t *testing.T) { e.testTileBurst(t, x) })
	t.Run("detach with 31 tiles, one of them stuck", func(t *testing.T) { e.testTileStuck(t, x, f) })
	x.h.Detach(x.l.key)
	e.cur.Store(nil)
	t.Run("kill -9 with 31 tiles, sweep, next call", func(t *testing.T) { e.testTilesKilled(t) })
}

// testTiles: n people connect at once. Each gets a tile with their voice alone, the bot falls
// silent and hides, and nobody is lost for long meanwhile. With three, alice is in the
// call as well, invited by hand: she hears the tiles, and WhatsApp never hears her.
func (e *e2eEnv) testTiles(t *testing.T, x *e2eHub, n int) {
	r := e.tilesCall(t, x, n)
	var alice *e2eEar
	if n == 3 {
		alice = e.attend(t, e.second, e.rooms["G"].ID, "E2ESECOND", e2eSecondHz)
	}
	for i := range n {
		r.onTile(t, i, 60*time.Second)
	}
	t.Logf("%d people: the last tile is heard %v after the accept", n, time.Since(r.accepted).Round(10*time.Millisecond))
	last := time.Now()
	r.hides(t, 4*time.Second)
	t.Logf("%d people: the bot's tile is hidden %v later", n, time.Since(last).Round(10*time.Millisecond))
	r.clean(t, 5*time.Second, upTo(n), nil)
	// 1.1 s if the voice moves once the tile is bound.
	r.lost(t, upTo(n), r.accepted, 600*time.Millisecond)
	if alice != nil {
		for i := range n {
			if !alice.hears(e.ghostID(i), i) {
				t.Errorf("alice does not hear person %d", i)
			}
		}
		alice.leave()
	}
	if n == tilesMost {
		for user, m := range e.present(t, e.rooms["G"].ID) {
			if !m.Active && user != e.second.UserID && user != e.botID {
				t.Errorf("%s has no membership", user)
			}
		}
	}
	left := time.Now()
	r.end(t, n, 0, 1)
	t.Logf("%d people: the call and its tiles were over %v after bob left", n, (time.Since(left) - e2ePause).Round(10*time.Millisecond))
}

// camera publishes a camera in G's call with cli's token for its device.
func (e *e2eEnv) camera(t *testing.T, cli *mautrix.Client, device id.DeviceID) *e2evideo.Publisher {
	t.Helper()
	sfu := e.sfu(t, cli, e.rooms["G"].ID, device)
	return e2evideo.Publish(t, sfu.URL, sfu.JWT, e.log.With().Str("leg", string(device)).Logger())
}

// ghostCamera publishes a camera in G's call as person i's ghost, on a device of its own.
func (e *e2eEnv) ghostCamera(t *testing.T, i int) *e2evideo.Publisher {
	t.Helper()
	cli := e.as.NewMautrixClient(e.tilesGhost(i))
	cli.DeviceID = "E2EGHOSTCAM"
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	sfu, err := rtc.GetSFU(t.Context(), &http.Client{}, cli, svc, e.rooms["G"].ID)
	if err != nil {
		t.Fatal(err)
	}
	p := e2evideo.Publish(t, sfu.URL, sfu.JWT, e.log.With().Str("leg", "ghost camera").Logger())
	if want := string(e.tilesGhost(i)) + ":E2EGHOSTCAM"; p.Identity() != want {
		t.Fatalf("the ghost's camera is %s, want %s", p.Identity(), want)
	}
	return p
}

// testTilesCamera (m8b-plan 4.1): `!wa call video` joins and dials as a video call. WhatsApp
// gets bob's camera and nobody else's, although a tile's ghost and alice, invited by hand, had
// theirs on first: neither before bob's is on nor while it is off. It goes on while the bot's
// tile is hidden. In a plain `!wa call` bob's is not even subscribed.
func (e *e2eEnv) testTilesCamera(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 3, "video")
	shown := &r.leg.shown
	if !x.sess.lastDial().video {
		t.Error("dialled a voice call")
	}
	key := rtc.StateKey(e.botID, BotDevice, "10")
	if c := e.stateContent(t, e.rooms["G"].ID, rtc.CallMemberType, key); c["m.call.intent"] != "video" {
		t.Errorf("the bot joined with intent %v, want video", c["m.call.intent"])
	}
	ghost, alice := e.ghostCamera(t, 0), e.camera(t, e.second, "E2ESECONDCAM")
	time.Sleep(3 * time.Second)
	if n := len(shown.Units()); n != 0 {
		t.Errorf("%d frames went to WhatsApp before bob's camera was on", n)
	}
	bob := e.camera(t, e.human, "E2ECAM")
	e2evideo.Wait(t, "bob's camera on WhatsApp", 15*time.Second, func() bool { return len(shown.Units()) > 0 })
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.hides(t, 5*time.Second)
	hidden := time.Now()
	r.clean(t, 5*time.Second, upTo(3), nil)
	at, units := hidden, shown.UnitsSince(hidden)
	var gap time.Duration
	for _, u := range units {
		gap, at = max(gap, u.At.Sub(at)), u.At
	}
	if gap = max(gap, time.Since(at)); gap > time.Second {
		t.Errorf("no picture for %v while the bot's tile is hidden", gap)
	}
	t.Logf("%d frames of bob's camera in %v behind the hidden tile, at most %v apart", len(units),
		time.Since(hidden).Round(10*time.Millisecond), gap.Round(time.Millisecond))

	bob.SetMuted(true)
	e2evideo.Wait(t, "our camera off", 5*time.Second, func() bool {
		s := shown.States()
		return len(s) > 0 && !s[len(s)-1].On
	})
	time.Sleep(time.Second) // the frames under way
	off := time.Now()
	time.Sleep(3 * time.Second)
	if n := len(shown.UnitsSince(off)); n != 0 {
		t.Errorf("%d frames went to WhatsApp while bob's camera was off", n)
	}
	bob.SetMuted(false)
	e2evideo.Wait(t, "bob's camera on WhatsApp again", 10*time.Second, func() bool { return len(shown.UnitsSince(off)) > 0 })
	if b, g, a := bob.Subscriptions(), ghost.Subscriptions(), alice.Subscriptions(); b == 0 || g != 0 || a != 0 {
		t.Errorf("cameras subscribed: bob's %d times, the ghost's %d, alice's %d; want bob's alone", b, g, a)
	}
	if n := r.leg.VideoRefusals(); n != 0 {
		t.Errorf("a video call refused video %d times", n)
	}
	for _, p := range []*e2evideo.Publisher{bob, ghost, alice} {
		p.Leave()
	}
	r.end(t, 3, 0, 1)

	r = e.tilesCall(t, x, 1)
	bob = e.camera(t, e.human, "E2ECAM")
	r.onTile(t, 0, 20*time.Second)
	r.hides(t, 5*time.Second)
	time.Sleep(5 * time.Second)
	if n, b, v := len(r.leg.shown.Units()), bob.Subscriptions(), r.leg.VideoRefusals(); n != 0 || b != 0 || v != 1 ||
		x.sess.lastDial().video {
		t.Errorf("a plain call: %d frames to WhatsApp, bob's camera subscribed %d times, video refused %d times, "+
			"dialled as video %v", n, b, v, x.sess.lastDial().video)
	}
	bob.Leave()
	r.end(t, 1, 0, 1)
}

// viewer is bob watching identity's camera on a device of its own.
type viewer struct {
	*e2evideo.Subscriber
	name string
}

func (e *e2eEnv) view(t *testing.T, identity, name string) viewer {
	t.Helper()
	sfu := e.sfu(t, e.human, e.rooms["G"].ID, id.DeviceID("E2EVIEW"+name))
	return viewer{e2evideo.JoinWatching(t, sfu.URL, sfu.JWT, identity, e.log.With().Str("leg", "viewer "+name).Logger()), name}
}

// shows waits for a key frame and half a second of pictures from since on and checks that
// they are person i's, upright and w by h; it returns when the first one came.
func (v viewer) shows(t *testing.T, since time.Time, i, w, h int, timeout time.Duration) time.Time {
	t.Helper()
	var units []e2evideo.Unit
	e2evideo.Wait(t, fmt.Sprintf("person %d's camera on tile %s", i, v.name), timeout, func() bool {
		units = v.UnitsSince(since)
		for len(units) > 0 && !units[0].Key() {
			units = units[1:]
		}
		return len(units) > e2evideo.FPS/2 && !v.Muted()
	})
	if n, gotW, gotH := e2evideo.Shows(t, units, filepath.Join(t.TempDir(), "tile.h264")); n != i+1 || gotW != w || gotH != h {
		t.Errorf("tile %s shows colour %d at %dx%d, want %d at %dx%d", v.name, n, gotW, gotH, i+1, w, h)
	}
	return units[0].At
}

// testPeopleCameras (m8b-plan 4.2), in a plain `!wa call`: each of three people's cameras
// is on their ghost's tile alone, also one that needs a turn, and a viewer's key frame request
// reaches its person alone. Of seven the seventh waits until one is off, without a word from
// WhatsApp, for 5 s, and nothing turns that picture any more; whoever comes back waits in turn,
// until someone leaves with the camera on.
// Someone without a ghost has their voice on the bot, and no camera.
func (e *e2eEnv) testPeopleCameras(t *testing.T, x *e2eHub) {
	const outsider, turned = 7, 0 // who is turned also goes off and comes back
	e.res.mu.Lock()
	delete(e.res.members, tilesPerson(outsider))
	e.res.mu.Unlock()
	x.sess.mu.Lock()
	x.sess.film = func(i int) [][]byte { return e2evideo.ColourClip(t, max(1, (i+1)&7), i == turned) }
	x.sess.mu.Unlock()
	defer func() {
		e.res.mu.Lock()
		e.res.members[tilesPerson(outsider)] = e.tilesGhost(outsider)
		e.res.mu.Unlock()
		x.sess.mu.Lock()
		x.sess.film = nil
		x.sess.mu.Unlock()
	}()
	r := e.tilesCall(t, x, 8)
	if x.sess.lastDial().video {
		t.Error("dialled as a video call")
	}
	for i := range 7 {
		r.onTile(t, i, 30*time.Second)
	}
	r.onBot(t, outsider, 5*time.Second)
	var tiles []viewer
	for i := range 7 {
		tiles = append(tiles, e.view(t, e.ghostID(i), fmt.Sprint(i)))
	}
	bot := e.view(t, e.botIdentity(), "BOT")
	size := func(i int) (w, h int) {
		if i == turned {
			return 240, 320
		}
		return 320, 240
	}
	shows := func(i int, since time.Time, timeout time.Duration) time.Time {
		t.Helper()
		w, h := size(i)
		return tiles[i].shows(t, since, i, w, h, timeout)
	}

	r.people[outsider].Start(false) // first in line, if it could stand there
	r.people[turned].SetOrientation(1)
	start := time.Now()
	for i := range 3 {
		r.people[i].Start(false)
	}
	for i := range 3 {
		t.Logf("camera %d is on its tile after %v", i, shows(i, start, 10*time.Second).Sub(start).Round(time.Millisecond))
	}
	for i := 3; i < 7; i++ {
		if n := len(tiles[i].Units()); n != 0 {
			t.Errorf("tile %d shows %d frames of someone else", i, n)
		}
	}

	for _, i := range []int{0, 2} {
		time.Sleep(time.Second)
		asked := time.Now()
		tiles[i].PLI(t)
		e2evideo.Wait(t, "the viewer's request at its person", 3*time.Second, func() bool { return len(r.people[i].RequestsSince(asked)) > 0 })
		time.Sleep(500 * time.Millisecond)
		for k := range 3 {
			if n := len(r.people[k].RequestsSince(asked)); k != i && n != 0 {
				t.Errorf("person %d was asked %d times for person %d's viewer", k, n, i)
			}
		}
		shows(i, asked, 3*time.Second)
	}

	for i := 3; i < 7; i++ {
		start = time.Now()
		r.people[i].Start(false)
		if i < 6 {
			shows(i, start, 10*time.Second)
		}
	}
	time.Sleep(3 * time.Second)
	if n := len(tiles[6].Units()); n != 0 || !tiles[6].Muted() {
		t.Errorf("the seventh camera is shown: %d frames, muted %v", n, tiles[6].Muted())
	}

	off := time.Now()
	r.people[0].Pause()
	e2evideo.Wait(t, "the camera that is off to be muted", 8*time.Second, tiles[0].Muted)
	muted := time.Since(off)
	moved := shows(6, off, 10*time.Second).Sub(off)
	t.Logf("muted %v after the last frame, the seventh is shown after %v", muted.Round(10*time.Millisecond), moved.Round(10*time.Millisecond))
	if muted < 4900*time.Millisecond || muted > 6*time.Second || moved < 4900*time.Millisecond || moved > 7*time.Second {
		t.Errorf("muted after %v and moved up after %v, want 5 to 6 s and up to 7 s", muted, moved)
	}
	if n := childrenOf(os.Getpid(), "ffmpeg"); len(n) != 0 {
		t.Errorf("%d ffmpeg processes turn a camera that is off", len(n))
	}
	back := time.Now()
	r.people[0].Start(false)
	time.Sleep(3 * time.Second)
	if n := len(tiles[0].UnitsSince(back)); n != 0 || !tiles[0].Muted() {
		t.Errorf("whoever came back jumped the line: %d frames, muted %v", n, tiles[0].Muted())
	}

	left := time.Now()
	r.leg.people.exit(r.people[3]) // the camera sends on
	t.Logf("shown %v after another one left", shows(0, left, 15*time.Second).Sub(left).Round(10*time.Millisecond))
	for _, i := range []int{1, 2, 4, 5, 6} {
		shows(i, left.Add(5*time.Second), 5*time.Second)
	}
	if _, in := r.memberEvent(t, 3); in {
		t.Error("who left still has their tile")
	}
	if got := bot.Tracks(e.botIdentity()); !slices.Equal(got, []string{"audio/MICROPHONE"}) || len(bot.Units()) != 0 {
		t.Errorf("the bot publishes %v with %d frames, want its microphone alone", got, len(bot.Units()))
	}
	r.end(t, 7, 1, 0)
	l := e.callOverLine(t, r.start)
	if e2eCount(l["tiles_cameras"]) != 6 || e2eCount(l["tiles_cameras_waited"]) != 2 {
		t.Errorf("call over %v, want tiles_cameras 6 and tiles_cameras_waited 2", l)
	}
	if n := childrenOf(os.Getpid(), "ffmpeg"); len(n) != 0 {
		t.Errorf("%d ffmpeg processes outlived the call", len(n))
	}
}

// childrenOf are the processes named name whose parent is pid.
func childrenOf(pid int, name string) (pids []int) {
	stats, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, path := range stats {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue // it ended
		}
		self, rest, _ := strings.Cut(string(raw), " (")
		comm, rest, _ := strings.Cut(rest, ") ")
		if f := strings.Fields(rest); comm == name && len(f) > 1 && f[1] == strconv.Itoa(pid) {
			n, _ := strconv.Atoi(self)
			pids = append(pids, n)
		}
	}
	return pids
}

// testTileFails: of three people, the first one's ghost gets no LiveKit token once, the third
// has no ghost in the room. Both are heard on the bot; the first moves to a tile after the
// retry, the third stays and never joins the room, and so does the bot's tile.
func (e *e2eEnv) testTileFails(t *testing.T, x *e2eHub, f *faults) {
	outsider := tilesPerson(2)
	e.res.mu.Lock()
	delete(e.res.members, outsider)
	e.res.mu.Unlock()
	defer func() { e.res.mu.Lock(); e.res.members[outsider] = e.tilesGhost(2); e.res.mu.Unlock() }()
	var failed atomic.Int64
	f.set(func(r *http.Request) (*http.Response, error) {
		if as(r) == e.tilesGhost(0) && strings.HasSuffix(r.URL.Path, "/openid/request_token") && failed.CompareAndSwap(0, time.Now().UnixNano()) {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{"Content-Type": {"application/json"}}, Request: r,
				Body: io.NopCloser(strings.NewReader(`{"errcode":"M_FORBIDDEN","error":"no token for you"}`))}, nil
		}
		return nil, nil
	})
	defer f.hook.Store(nil)
	r := e.tilesCall(t, x, 3)
	r.onTile(t, 1, 15*time.Second)
	if failed.Load() == 0 {
		t.Fatal("no token request of the first ghost's failed")
	}
	if !r.bob.hears(e.botIdentity(), 0) || !r.bob.hears(e.botIdentity(), 2) {
		t.Error("the person whose tile failed, or the one without a ghost, is not on the bot")
	}
	r.onTile(t, 0, 15*time.Second)
	if d := time.Since(time.Unix(0, failed.Load())); d < 2*time.Second {
		t.Errorf("tried again %v after the failure", d)
	}
	r.clean(t, 4*time.Second, []int{0, 1}, []int{2})
	r.end(t, 2, 1, 0)
	if l := e.callOverLine(t, r.start); e2eCount(l["tiles_failed"]) != 1 {
		t.Errorf("call over %v, want tiles_failed 1", l)
	}
}

// memberEvent is the ID of person i's ghost's call.member event, and whether it is a join.
func (r *tilesRun) memberEvent(t *testing.T, i int) (id.EventID, bool) {
	t.Helper()
	evt, err := r.e.human.FullStateEvent(t.Context(), r.e.rooms["G"].ID, rtc.CallMemberEventType,
		rtc.StateKey(r.e.tilesGhost(i), GhostDevice, "10"))
	if err != nil {
		t.Fatal(err)
	}
	return evt.ID, len(evt.Content.Raw) > 0
}

// testTileReturns: a person gone for 2 s keeps their tile (rosters flicker), one gone for
// longer loses it and gets a new one when they return, also when they return while the old one
// is still leaving. The others' tiles stay, and the bot's is hidden until one who returned has
// been without for 5 s.
func (e *e2eEnv) testTileReturns(t *testing.T, x *e2eHub, f *faults) {
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.hides(t, 4*time.Second)
	first, _ := r.memberEvent(t, 0)
	other, _ := r.memberEvent(t, 1)
	r.leg.people.exit(r.people[0])
	time.Sleep(2 * time.Second)
	r.leg.people.enter(r.people[0])
	time.Sleep(5 * time.Second)
	if now, _ := r.memberEvent(t, 0); now != first {
		t.Error("a person gone for 2 s got a new membership")
	}
	r.clean(t, 3*time.Second, upTo(3), nil)

	gone := func() bool { _, in := r.memberEvent(t, 0); return !in }
	r.leg.people.exit(r.people[0])
	e2eWaitFor(t, "the tile of who left to go", 15*time.Second, gone)
	r.leg.people.enter(r.people[0])
	r.onTile(t, 0, 15*time.Second)
	if n := r.botMoves(); n != 2 {
		t.Errorf("the bot joined and left %d times, want a join and the hiding", n)
	}

	// Again, with the leave held back until they have returned.
	left, back := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.set(func(r *http.Request) (*http.Response, error) {
		if as(r) == e.tilesGhost(0) && r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/send") {
			once.Do(func() { close(left) })
			select {
			case <-back:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return nil, nil
	})
	defer f.hook.Store(nil)
	r.leg.people.exit(r.people[0])
	select {
	case <-left:
	case <-time.After(15 * time.Second):
		t.Fatal("the tile of who left never closed")
	}
	returned := time.Now()
	r.leg.people.enter(r.people[0])
	r.onBot(t, 0, 10*time.Second)
	if d := time.Since(returned); d < 5*time.Second {
		t.Errorf("the bot's tile was back after %v", d)
	}
	close(back)
	r.onTile(t, 0, 15*time.Second)
	r.clean(t, 4*time.Second, upTo(3), nil)
	if now, _ := r.memberEvent(t, 1); now != other {
		t.Error("another person's tile was touched")
	}
	r.end(t, 5, 0, 2)
}

// testBotTile: the bot's tile comes back at once for someone without a ghost, who joined the
// running call, stays while the roster flickers, hides once they have left, and comes back
// when nobody is left; whoever returns then is heard at once. The others are heard all the time, and bob to the end, which comes while it
// is hidden.
func (e *e2eEnv) testBotTile(t *testing.T, x *e2eHub) {
	outsider := tilesPerson(2)
	e.res.mu.Lock()
	delete(e.res.members, outsider)
	e.res.mu.Unlock()
	defer func() { e.res.mu.Lock(); e.res.members[outsider] = e.tilesGhost(2); e.res.mu.Unlock() }()
	r := e.tilesCall(t, x, 3)
	r.onBot(t, 2, 5*time.Second)
	r.leg.people.exit(r.people[2])
	r.onTile(t, 0, 15*time.Second)
	r.onTile(t, 1, 15*time.Second)
	r.hides(t, 10*time.Second)

	from := time.Now()
	r.leg.people.enter(r.people[2])
	r.onBot(t, 2, 3*time.Second)
	t.Logf("a newcomer without a ghost is heard after %v", time.Since(from).Round(10*time.Millisecond))
	moves := r.botMoves()
	for range 3 {
		r.leg.people.exit(r.people[2])
		time.Sleep(time.Second)
		r.leg.people.enter(r.people[2])
		time.Sleep(time.Second)
	}
	if n := r.botMoves(); n != moves {
		t.Errorf("the bot's tile joined or left %d times while the roster flickered", n-moves)
	}
	r.clean(t, 4*time.Second, upTo(2), []int{2})
	r.leg.people.exit(r.people[2])
	left := time.Now()
	r.hides(t, 10*time.Second)
	t.Logf("the bot's tile is hidden %v after they left", time.Since(left).Round(10*time.Millisecond))
	r.clean(t, 4*time.Second, upTo(2), nil)
	r.lost(t, upTo(2), from, 300*time.Millisecond)

	r.leg.people.exit(r.people[:2]...)
	e2eWaitFor(t, "the bot's tile to be back", 10*time.Second, r.bot)
	times := e.shown(e.rooms["G"].ID, e.botIdentity())
	for i := range 2 {
		gone := e.shown(e.rooms["G"].ID, e.ghostID(i))
		t.Logf("nobody is left: the bot's tile is back %v after ghost %d's went", times[len(times)-1].Sub(gone[len(gone)-1]).Round(time.Millisecond), i)
	}
	time.Sleep(2 * time.Second)
	back := time.Now()
	r.leg.people.enter(r.people[:2]...)
	r.onTile(t, 0, 15*time.Second)
	r.onTile(t, 1, 15*time.Second)
	r.clean(t, 4*time.Second, upTo(2), nil)
	r.lost(t, upTo(2), back, 600*time.Millisecond)
	r.end(t, 4, 2, 3)
}

// livekit is the SFU's admin API and the LiveKit room of G.
func (e *e2eEnv) livekit(t *testing.T) (*lksdk.RoomServiceClient, string) {
	t.Helper()
	get := e2eGetenv(t, "tests/m8b/e2e.sh")
	rs := lksdk.NewRoomServiceClient(strings.Replace(get("WA_RTC_E2E_LK_URL"), "ws", "http", 1), get("WA_RTC_E2E_LK_KEY"),
		get("WA_RTC_E2E_LK_SECRET"))
	rooms, err := rs.ListRooms(t.Context(), &livekit.ListRoomsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, room := range rooms.Rooms {
		ps, err := rs.ListParticipants(t.Context(), &livekit.ListParticipantsRequest{Room: room.Name})
		if err == nil && slices.ContainsFunc(ps.Participants, func(p *livekit.ParticipantInfo) bool { return p.Identity == e.ghostID(0) }) {
			return rs, room.Name
		}
	}
	t.Fatal("no LiveKit room has the first ghost")
	return nil, ""
}

// testTileLost: the SFU throws one tile out. The person's voice is on the bot's track at once
// and back on a tile after the retry; that is too soon for the bot's tile to come back, so
// they are not heard in between. Nobody else notices.
func (e *e2eEnv) testTileLost(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.hides(t, 4*time.Second)
	rs, room := e.livekit(t)
	killed := time.Now()
	if _, err := rs.RemoveParticipant(t.Context(), &livekit.RoomParticipantIdentity{Room: room, Identity: e.ghostID(0)}); err != nil {
		t.Fatal(err)
	}
	var onBot []e2eFrame // the bot's track, which nobody plays now
	e2eWaitFor(t, "the voice on the bot's track", 5*time.Second, func() bool {
		onBot = slices.DeleteFunc(r.bob.track(e.botIdentity(), killed), func(f e2eFrame) bool { return !f.says(0) })
		return len(onBot) > 0
	})
	t.Logf("on the bot's track %v after the kill", onBot[0].at.Sub(killed).Round(time.Millisecond))
	e2eWaitFor(t, "the old tile to fall silent", 5*time.Second, func() bool { return !r.bob.hears(e.ghostID(0), 0) })
	r.onTile(t, 0, 15*time.Second)
	t.Logf("back on a tile %v after the kill", time.Since(killed).Round(10*time.Millisecond))
	r.lost(t, []int{0}, killed.Add(-time.Second), 6*time.Second)
	r.lost(t, []int{1, 2}, killed.Add(-time.Second), 500*time.Millisecond)
	r.clean(t, 4*time.Second, upTo(3), nil)
	r.end(t, 4, 0, 1)
	if l := e.callOverLine(t, r.start); e2eCount(l["tiles_lost"]) != 1 {
		t.Errorf("call over %v, want tiles_lost 1", l)
	}
}

// testGhostLeaves: a person's ghost leaves the room while they stay in the call. Element plays
// it no more, so they are heard on the bot's track, and its tile comes back for them. Nobody
// else notices. The ghost can no longer clear its membership: it does here, back in the room.
func (e *e2eEnv) testGhostLeaves(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.hides(t, 4*time.Second)
	who, ghost, room := tilesPerson(0), e.as.NewMautrixClient(e.tilesGhost(0)), e.rooms["G"].ID
	member := func(in bool) {
		e.res.mu.Lock()
		defer e.res.mu.Unlock()
		if delete(e.res.members, who); in {
			e.res.members[who] = ghost.UserID
		}
	}
	member(false)
	left := time.Now()
	if _, err := ghost.LeaveRoom(t.Context(), room); err != nil {
		t.Fatal(err)
	}
	r.onBot(t, 0, 5*time.Second) // the tile's first retry finds no ghost
	t.Logf("on the bot's tile %v after the ghost left the room", time.Since(left).Round(10*time.Millisecond))
	r.clean(t, 4*time.Second, []int{1, 2}, []int{0})
	r.lost(t, []int{1, 2}, left.Add(-time.Second), 500*time.Millisecond)

	if _, err := e.as.NewMautrixClient(e.botID).InviteUser(t.Context(), room, &mautrix.ReqInviteUser{UserID: ghost.UserID}); err != nil {
		t.Fatal(err)
	}
	if _, err := ghost.JoinRoomByID(t.Context(), room); err != nil {
		t.Fatal(err)
	}
	member(true)
	e.rawLost(t, ghost, room, rtc.StateKey(ghost.UserID, GhostDevice, "10"))
	r.end(t, 3, 1, 1)
	if l := e.callOverLine(t, r.start); e2eCount(l["tiles_lost"]) != 1 {
		t.Errorf("call over %v, want tiles_lost 1", l)
	}
}

// testTilesHeld: your membership ends without a goodbye in LiveKit, and 5 s later it is back
// (D75). The call is held, and everyone's tile and voice stay as they are.
func (e *e2eEnv) testTilesHeld(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.hides(t, 4*time.Second)
	room, lost := e.rooms["G"].ID, time.Now()
	e.rawLost(t, e.human, room, rtc.StateKey(e.human.UserID, "E2ERAW", "10"))
	r.clean(t, 5*time.Second, upTo(3), nil)
	e.rawJoinAs(t, e.human, room, "E2ERAW")
	r.clean(t, 4*time.Second, upTo(3), nil)
	r.lost(t, upTo(3), lost.Add(-time.Second), 500*time.Millisecond)
	r.end(t, 3, 0, 1)
	if l := e.callOverLine(t, r.start); e2eCount(l["tiles_lost"]) != 0 || l["holds"] == nil || l["reason"] != "everyone left the Matrix call" {
		t.Errorf("call over %v, want no lost tile, a hold and the hangup", l)
	}
}

// testCamerasHeld: testTilesHeld in a `!wa call video` with your camera and three people's on
// (D73, D74), one of them turned. During the hold WhatsApp gets no frame of yours, also when your
// camera is back before your membership; after it your picture starts at a key frame. The people
// keep their places: who still watches one sees no gap, and who comes back gets a picture.
func (e *e2eEnv) testCamerasHeld(t *testing.T, x *e2eHub) {
	const turned = 0
	x.sess.mu.Lock()
	x.sess.film = func(i int) [][]byte { return e2evideo.ColourClip(t, i+1, i == turned) }
	x.sess.mu.Unlock()
	defer func() { x.sess.mu.Lock(); x.sess.film = nil; x.sess.mu.Unlock() }()
	r := e.tilesCall(t, x, 3, "video")
	shown := &r.leg.shown
	r.people[turned].SetOrientation(1)
	for i, who := range r.people {
		r.onTile(t, i, 20*time.Second)
		who.Start(false)
	}
	r.hides(t, 5*time.Second)
	watches := e.view(t, e.ghostID(1), "WATCHES")
	watches.shows(t, r.start, 1, 320, 240, 10*time.Second)
	cam := e.camera(t, e.human, "E2ECAM")
	e2evideo.Wait(t, "bob's camera on WhatsApp", 15*time.Second, func() bool { return len(shown.Units()) > e2evideo.FPS })

	room := e.rooms["G"].ID
	e.rawLost(t, e.human, room, rtc.StateKey(e.human.UserID, "E2ERAW", "10"))
	e2evideo.Wait(t, "the hold", 5*time.Second, r.leg.pause.is)
	held := time.Now()
	time.Sleep(2 * time.Second)
	cam.Leave()
	e2evideo.Wait(t, "our camera off", 5*time.Second, func() bool {
		s := shown.StatesSince(held)
		return len(s) > 0 && !s[len(s)-1].On
	})
	time.Sleep(2 * time.Second)
	cam = e.camera(t, e.human, "E2ECAM")
	e2evideo.Wait(t, "the new camera's subscription", 10*time.Second, func() bool { return cam.Subscriptions() > 0 })
	time.Sleep(2 * time.Second)
	if n := len(shown.UnitsSince(held.Add(100 * time.Millisecond))); n != 0 || !r.leg.pause.is() {
		t.Errorf("%d frames went to WhatsApp during the hold; paused %v", n, r.leg.pause.is())
	}

	back := time.Now()
	e.rawJoinAs(t, e.human, room, "E2ERAW")
	e2evideo.Wait(t, "bob's camera on WhatsApp again", 10*time.Second, func() bool { return len(shown.UnitsSince(back)) > e2evideo.FPS })
	first := shown.UnitsSince(back)[0]
	if !first.Key() {
		t.Error("bob's picture does not start at a key frame")
	}
	t.Logf("MEASURED held for %.1f s; bob's picture is back %v after his membership was sent", back.Sub(held).Seconds(),
		first.At.Sub(back).Round(time.Millisecond))
	for i, size := range [][2]int{{240, 320}, {320, 240}, {320, 240}} {
		v := e.view(t, e.ghostID(i), fmt.Sprintf("BACK%d", i))
		joined := time.Now() // which may take the viewer's own LiveKit client 5 s (JoinWatching)
		at := v.shows(t, back, i, size[0], size[1], 10*time.Second)
		t.Logf("MEASURED a new viewer sees person %d's camera %v after joining", i, at.Sub(joined).Round(time.Millisecond))
	}
	at, gap := held, time.Duration(0)
	for _, u := range watches.UnitsSince(held) {
		gap, at = max(gap, u.At.Sub(at)), u.At
	}
	if gap = max(gap, time.Since(at)); gap > time.Second {
		t.Errorf("the camera of someone still watched stopped for %v", gap)
	}
	cam.Leave()
	r.end(t, 3, 0, 1)
	l := e.callOverLine(t, r.start)
	if e2eCount(l["holds"]) != 1 || e2eCount(l["tiles_lost"]) != 0 || e2eCount(l["tiles_cameras"]) != 3 || e2eCount(l["tiles_cameras_waited"]) != 0 {
		t.Errorf("call over %v, want one hold, no lost tile and three cameras, none waiting", l)
	}
}

// testTileBurst: for 12 s eight people come and go, each at a pace of their own; then those
// who are there have a tile each and the others none. The bot's tile does not flap with them.
func (e *e2eEnv) testTileBurst(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 8)
	in := make([]bool, 8)
	for i := range in {
		in[i] = true
	}
	for tick, end := 1, time.Now().Add(12*time.Second); time.Now().Before(end); tick++ {
		for i, who := range r.people {
			if tick%(i+2) != 0 {
				continue
			}
			if in[i] = !in[i]; in[i] {
				r.leg.people.enter(who)
			} else {
				r.leg.people.exit(who)
			}
		}
		time.Sleep(700 * time.Millisecond)
	}
	var there []int
	for i := range in {
		if want := i < 5; want != in[i] {
			if want {
				r.leg.people.enter(r.people[i])
			} else {
				r.leg.people.exit(r.people[i])
			}
		}
		if i < 5 {
			there = append(there, i)
		}
	}
	for _, i := range there {
		r.onTile(t, i, 30*time.Second)
	}
	e2eWaitFor(t, "the tiles of who left to go", 15*time.Second, func() bool {
		n := 0
		for user, m := range e.present(t, e.rooms["G"].ID) {
			if m.Active && strings.HasPrefix(user.Localpart(), "whatsapp_") {
				n++
			}
		}
		return n == len(there)
	})
	r.clean(t, 4*time.Second, there, nil)
	r.bob.leave()
	x.idle(t, e.rooms["G"].ID, 20*time.Second)
	l := e.callOverLine(t, r.start)
	e.checkTiles(t, r.start, e2eCount(l["tiles_opened"]), 0)
	t.Logf("call over: tiles_opened %v, tiles_failed %v, tiles_own_hides %v", l["tiles_opened"], l["tiles_failed"], l["tiles_own_hides"])
	if n := e2eCount(l["tiles_own_hides"]); n < 1 || n > 2 {
		t.Errorf("the bot's tile hid %d times", n)
	}
	if e2eCount(l["tiles_failed"]) != 0 {
		t.Error("a tile failed")
	}
	time.Sleep(e2ePause)
}

// active are the users in G's call.
func (e *e2eEnv) active(t *testing.T) []id.UserID {
	t.Helper()
	var out []id.UserID
	for user, m := range e.present(t, e.rooms["G"].ID) {
		if m.Active {
			out = append(out, user)
		}
	}
	return out
}

// testTileStuck: the bridge shuts down (Detach) in a call with 31 tiles, one of which gets no
// answer from the homeserver any more. Detach keeps its 3 s, by when the 30 others have left,
// and the bot, whose tile is hidden, has nothing to leave; the stuck one follows once it is answered.
func (e *e2eEnv) testTileStuck(t *testing.T, x *e2eHub, f *faults) {
	r := e.tilesCall(t, x, tilesMost)
	for i := range tilesMost {
		r.onTile(t, i, 60*time.Second)
	}
	r.hides(t, 4*time.Second)
	stuck, release := e.tilesGhost(7), make(chan struct{})
	f.set(func(r *http.Request) (*http.Response, error) {
		if as(r) == stuck {
			select {
			case <-release:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return nil, nil
	})
	defer f.hook.Store(nil)
	start := time.Now()
	x.h.Detach(x.l.key)
	took := time.Since(start)
	got := e.active(t)
	t.Logf("Detach returned after %v; still in the call: %d", took.Round(time.Millisecond), len(got))
	if took > DetachTimeout+500*time.Millisecond {
		t.Errorf("Detach took %v", took)
	}
	got = slices.DeleteFunc(got, func(u id.UserID) bool { return u == e.human.UserID })
	if !slices.Equal(got, []id.UserID{stuck}) {
		t.Errorf("still in the call: %v, want only the stuck ghost", got)
	}
	close(release)
	e2eWaitFor(t, "the stuck ghost to leave", 10*time.Second, func() bool { return !slices.Contains(e.active(t), stuck) })
	r.bob.leave()
	x.idle(t, e.rooms["G"].ID, 15*time.Second)
	e.checkTiles(t, r.start, tilesMost, 0)
	x.reattach(t)
	time.Sleep(e2ePause)
}

// fileKV is a KV in a JSON file, which outlives a killed process.
type fileKV struct {
	path string
	mu   sync.Mutex
}

func (k *fileKV) load() (map[string]string, error) {
	m := map[string]string{}
	raw, err := os.ReadFile(k.path)
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	} else if err != nil {
		return nil, err
	}
	return m, json.Unmarshal(raw, &m)
}

func (k *fileKV) change(f func(map[string]string)) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	m, err := k.load()
	if err != nil {
		return err
	}
	f(m)
	raw, _ := json.Marshal(m)
	if err := os.WriteFile(k.path+".new", raw, 0o600); err != nil {
		return err
	}
	return os.Rename(k.path+".new", k.path)
}

func (k *fileKV) Get(_ context.Context, key string) (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	m, err := k.load()
	return m[key], err
}

func (k *fileKV) Set(_ context.Context, key, value string) error {
	return k.change(func(m map[string]string) { m[key] = value })
}

func (k *fileKV) Delete(_ context.Context, key string) error {
	return k.change(func(m map[string]string) { delete(m, key) })
}

const tilesChildEnv = "WA_RTC_E2E_TILES_CHILD" // set in a childBridge's process: its childCall as JSON

// childCall is what a childBridge calls: People of the group Room, the first Cameras of whom
// have a camera of 640x424 at 15 fps and 600 kbit/s, which needs a turn if Turned.
type childCall struct {
	Room            Room
	People, Cameras int
	Turned          bool
}

func (c childCall) film(t *testing.T) func(int) [][]byte {
	clip := e2evideo.H264Clip(t, fmt.Sprintf("testsrc2=size=640x424:rate=%d", e2evideo.FPS))
	return func(int) [][]byte { return clip }
}

// TestE2ETilesChild is the bridge process of a childBridge: a hub that calls G's people and
// stays in the call. Its parent has the appservice and writes it the events.
func TestE2ETilesChild(t *testing.T) {
	raw := os.Getenv(tilesChildEnv)
	if raw == "" {
		t.Skip("only as testTilesKilled's child")
	}
	var c childCall
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	g := c.Room
	e := newE2EClients(t, e2eGetenv(t, "tests/m8b/e2e.sh"))
	e.newAppservice(t)
	e.groupCalls = GroupCalls{Users: []id.UserID{e.human.UserID}, Multi: true, Video: true}
	e.res.rooms[g.ID], e.res.members = g, map[string]id.UserID{}
	x := e.newHub(t, e.as.NewMautrixClient, nil, &fileKV{path: filepath.Join(e.workdir, "killed-kv.json")})
	var targets []string
	for i := range c.People {
		targets = append(targets, tilesPerson(i))
		e.res.members[tilesPerson(i)] = e.tilesGhost(i)
	}
	x.sess.groups, x.sess.voice, x.sess.film = map[string][]string{g.Peer: targets}, tilesVoice, c.film(t)
	go func() {
		in := bufio.NewScanner(os.Stdin)
		in.Buffer(nil, 1<<20)
		for in.Scan() {
			var evt event.Event
			if err := json.Unmarshal(in.Bytes(), &evt); err != nil {
				panic(err)
			}
			x.h.OnEvent(context.Background(), &evt)
		}
	}()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	leg := x.sess.dialled(t, 60*time.Second)
	leg.accept()
	for _, who := range leg.people.all[:c.Cameras] {
		if c.Turned {
			who.SetOrientation(3)
		}
		who.Start(false)
	}
	time.Sleep(5 * time.Minute) // until the kill
}

// childBridge is a bridge in a process of its own, in a call with bob.
type childBridge struct {
	*exec.Cmd
	bob *e2eEar
	kv  *fileKV
}

// startChild starts a childBridge and waits until bob hears everyone on their tiles.
func (e *e2eEnv) startChild(t *testing.T, c childCall) *childBridge {
	t.Helper()
	b := &childBridge{kv: &fileKV{path: filepath.Join(e.workdir, "killed-kv.json")}}
	_ = os.Remove(b.kv.path)
	logf, err := os.Create(filepath.Join(e.workdir, "killed.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { logf.Close() })
	c.Room = e.rooms["G"]
	raw, _ := json.Marshal(c)
	b.Cmd = exec.Command(os.Args[0], "-test.run", "^TestE2ETilesChild$", "-test.v")
	b.Env = append(os.Environ(), tilesChildEnv+"="+string(raw))
	b.Stdout, b.Stderr = logf, logf
	in, err := b.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Process.Kill() })
	forward := func(evt *event.Event) {
		line, _ := json.Marshal(evt)
		_, _ = in.Write(append(line, '\n'))
	}
	e.forward.Store(&forward)
	e.waitRing(t, start)
	b.bob = e.attend(t, e.human, c.Room.ID, "E2ERAW", e2eHumanHz)
	for i := range c.People {
		e2eWaitFor(t, fmt.Sprintf("person %d's tile", i), 60*time.Second, func() bool { return b.bob.hears(e.ghostID(i), i) })
	}
	return b
}

// kill is a crash (kill -9).
func (b *childBridge) kill(t *testing.T, e *e2eEnv) {
	t.Helper()
	e.forward.Store(nil)
	if err := b.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = b.Wait()
}

// testTilesKilled: a bridge process with 31 tiles, six of them with a camera that is turned,
// and the bot's hidden is killed (kill -9). Its ffmpegs end with it. The next one's sweep,
// which has the bot's marker as well, clears all 31 memberships before their delayed leaves
// would, and the next call works, on the same state keys and LiveKit identities, a camera too.
func (e *e2eEnv) testTilesKilled(t *testing.T) {
	g := e.rooms["G"]
	child := e.startChild(t, childCall{People: tilesMost, Cameras: camerasMost, Turned: true})
	bob, kv := child.bob, child.kv
	camera := e.view(t, e.ghostID(camerasMost-1), "KILLED")
	e2evideo.Wait(t, "the sixth camera", 20*time.Second, func() bool { return len(camera.Units()) > 0 })
	ffmpegs := childrenOf(child.Process.Pid, "ffmpeg")
	if len(ffmpegs) != camerasMost {
		t.Errorf("%d ffmpeg processes for %d cameras to turn", len(ffmpegs), camerasMost)
	}
	e2eWaitFor(t, "the bot's tile to hide", 4*time.Second, func() bool { return !shownAt(e.shown(g.ID, e.botIdentity()), time.Now()) })
	time.Sleep(5 * time.Second) // each delayed leave restarted once more
	child.kill(t, e)
	killed := time.Now()
	if n := len(e.active(t)); n != tilesMost+1 {
		t.Fatalf("%d in the call right after the kill, want 31 ghosts and bob", n)
	}
	var err error
	if e.kv.m, err = kv.load(); err != nil {
		t.Fatal(err)
	}
	if n := len(e.kv.markers(t)); n != tilesMost+1 {
		t.Fatalf("%d markers after the kill, want 32", n)
	}
	restart := time.Now()
	x := e.newHub(t, e.as.NewMautrixClient, nil, nil) // waits for the sweep
	took := time.Since(restart)
	left := e.active(t)
	t.Logf("the sweep of 31 memberships took %v and was over %v after the kill", took.Round(time.Millisecond),
		time.Since(killed).Round(time.Millisecond))
	if since := time.Since(killed); since > rtc.DelayedLeave-2*rtc.RestartEvery {
		t.Errorf("%v after the kill the delayed leaves may have done the sweep's work", since)
	}
	if !slices.Equal(left, []id.UserID{e.human.UserID}) {
		t.Errorf("in the call after the sweep: %v, want bob alone", left)
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("%d markers after the sweep", len(ms))
	}
	for _, pid := range ffmpegs {
		if raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err == nil && !strings.Contains(string(raw), ") Z") {
			t.Errorf("an ffmpeg outlived its bridge by %v", time.Since(killed).Round(time.Second))
		}
	}
	bob.leave()
	time.Sleep(e2ePause)
	x.sess.mu.Lock()
	x.sess.film = func(i int) [][]byte { return e2evideo.ColourClip(t, i+1, false) }
	x.sess.mu.Unlock()
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	again, start := e.view(t, e.ghostID(0), "AGAIN"), time.Now()
	r.people[0].Start(false)
	again.shows(t, start, 0, 320, 240, 10*time.Second)
	r.clean(t, 5*time.Second, upTo(3), nil)
	r.end(t, 3, 0, 1)
	x.h.Detach(x.l.key)
}

// TestE2ETilesCPU measures what a bridge process uses in a call with six people, of whom 0, 1,
// 3 and 6 have a camera, as it comes and turned, over WA_RTC_E2E_CPU seconds each: its own CPU
// time and its ffmpegs', in cores, and both's memory. Run it without -race.
func TestE2ETilesCPU(t *testing.T) {
	secs, err := strconv.Atoi(os.Getenv("WA_RTC_E2E_CPU"))
	if err != nil {
		t.Skip("WA_RTC_E2E_CPU not set (tests/m8b/e2e.sh)")
	}
	e := newTilesEnv(t)
	for _, c := range []childCall{{}, {Cameras: 1}, {Cameras: 3}, {Cameras: 6}, {Cameras: 1, Turned: true},
		{Cameras: 3, Turned: true}, {Cameras: 6, Turned: true}} {
		c.People = 6
		child := e.startChild(t, c)
		var tiles []viewer
		for i := range c.Cameras {
			tiles = append(tiles, e.view(t, e.ghostID(i), fmt.Sprintf("CPU%d", i)))
		}
		time.Sleep(5 * time.Second)
		pid := child.Process.Pid
		ffmpegs := childrenOf(pid, "ffmpeg")
		bridge, turning := usedBy(t, pid), usedBy(t, ffmpegs...)
		start := time.Now()
		time.Sleep(time.Duration(secs) * time.Second)
		took := time.Since(start).Seconds()
		b, f := usedBy(t, pid), usedBy(t, ffmpegs...)
		for i, v := range tiles {
			if n := len(v.UnitsSince(start)); n < secs*e2evideo.FPS*9/10 {
				t.Errorf("tile %d showed %d frames in %d s", i, n, secs)
			}
		}
		t.Logf("%d cameras, turned %v: the bridge %.3f cores and %d MB, %d ffmpegs %.3f cores and %d MB", c.Cameras, c.Turned,
			(b.cpu-bridge.cpu)/took, b.mb, len(ffmpegs), (f.cpu-turning.cpu)/took, f.mb)
		child.kill(t, e)
		child.bob.leave()
		if e.kv.m, err = child.kv.load(); err != nil {
			t.Fatal(err)
		}
		x := e.newHub(t, e.as.NewMautrixClient, nil, nil) // sweeps
		x.h.Detach(x.l.key)
		time.Sleep(e2ePause)
	}
}

// usage is processes' CPU seconds so far and their resident memory.
type usage struct {
	cpu float64
	mb  int
}

func usedBy(t *testing.T, pids ...int) (u usage) {
	t.Helper()
	for _, pid := range pids {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			t.Fatal(err)
		}
		_, rest, _ := strings.Cut(string(raw), ") ")
		f := strings.Fields(rest) // from the state on, the third field
		for _, i := range []int{11, 12} {
			ticks, _ := strconv.ParseFloat(f[i], 64)
			u.cpu += ticks / 100
		}
		pages, _ := strconv.Atoi(f[21])
		u.mb += pages * os.Getpagesize() >> 20
	}
	return u
}

// TestE2ETilesBigRoom measures a call with 31 people in a room with WA_RTC_E2E_BIGROOM more
// members: every tile's join reads the room's whole state.
func TestE2ETilesBigRoom(t *testing.T) {
	n, err := strconv.Atoi(os.Getenv("WA_RTC_E2E_BIGROOM"))
	if err != nil {
		t.Skip("WA_RTC_E2E_BIGROOM not set (tests/m8b/e2e.sh)")
	}
	e := newTilesEnv(t)
	g := e.rooms["G"]
	bots := e.as.NewMautrixClient(e.botID)
	rule := func(rule string) {
		if _, err := bots.SendStateEvent(t.Context(), g.ID, event.StateJoinRules, "", map[string]any{"join_rule": rule}); err != nil {
			t.Fatal(err)
		}
	}
	rule("public")
	start := time.Now()
	next := make(chan int)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range next {
				ghost := id.NewUserID(fmt.Sprintf("whatsapp_e2ebulk%d", i), e.botID.Homeserver())
				if err := e.as.Intent(ghost).EnsureRegistered(t.Context()); err != nil {
					t.Error(err)
				} else if _, err := e.as.NewMautrixClient(ghost).JoinRoomByID(t.Context(), g.ID); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
	rule("invite")
	t.Logf("%d more members joined in %v", n, time.Since(start).Round(time.Second))
	start = time.Now()
	if _, err := bots.State(t.Context(), g.ID); err != nil {
		t.Fatal(err)
	}
	t.Logf("one read of the room's state takes %v", time.Since(start).Round(time.Millisecond))
	x := e.newHub(t, e.as.NewMautrixClient, nil, nil)
	e.testTiles(t, x, tilesMost)
	x.h.Detach(x.l.key)
}
