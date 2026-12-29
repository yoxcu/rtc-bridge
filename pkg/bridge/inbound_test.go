package bridge

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	self  = id.UserID("@bot:hs")
	alice = id.UserID("@alice:hs")
	notif = id.EventID("$notif")
)

// fakeWA is an InboundLeg and an OutboundLeg that records what the state machine does
// to it. Reject closes Done synchronously, as wa.Leg does.
type fakeWA struct {
	ready     chan struct{}
	accepted  chan struct{} // close to accept an outgoing call
	answerErr error
	onAnswer  func() // runs inside Answer, if set
	onReject  func() // runs inside Reject, before its end, if set
	rejectErr error
	rxIn      int          // samples per Stats call
	out       media.Source // AudioOut, the same every call
	// limits is SilenceLimits' answer; nil = zero, the options' values.
	limits  func() (warn, noMedia time.Duration)
	onPause func() // runs inside PauseMedia(true), if set

	mu      sync.Mutex
	log     []string // "answer", "reject", "hangup <reason>", "play", "play nil", "pause", "resume"
	playing media.Source
	done    chan struct{}
	reason  string
}

func newFakeWA() *fakeWA {
	return &fakeWA{ready: make(chan struct{}), accepted: make(chan struct{}), done: make(chan struct{}),
		out: media.NewRing(0, 1)}
}

func (w *fakeWA) SilenceLimits() (warn, noMedia time.Duration) {
	if w.limits == nil {
		return 0, 0
	}
	return w.limits()
}

func (w *fakeWA) PauseMedia(paused bool) {
	if !paused {
		w.record("resume")
		return
	}
	w.record("pause")
	if w.onPause != nil {
		w.onPause()
	}
}

func (w *fakeWA) record(s string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.log = append(w.log, s)
}

func (w *fakeWA) calls() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.log)
}

// end ends the leg as the far side would (or as a local Hangup/Reject does).
func (w *fakeWA) end(reason string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.done:
	default:
		w.reason = reason
		close(w.done)
	}
}

func (w *fakeWA) Play(src media.Source) {
	w.mu.Lock()
	w.playing = src
	w.mu.Unlock()
	if src == nil {
		w.record("play nil")
	} else {
		w.record("play")
	}
}
func (w *fakeWA) AudioOut() media.Source { return w.out }
func (w *fakeWA) Hangup(reason string)   { w.record("hangup " + reason); w.end(reason) }
func (w *fakeWA) Done() <-chan struct{}  { return w.done }
func (w *fakeWA) EndReason() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reason
}
func (w *fakeWA) Answer() error {
	w.record("answer")
	if w.onAnswer != nil {
		w.onAnswer()
	}
	return w.answerErr
}
func (w *fakeWA) Reject() error {
	w.record("reject")
	if w.onReject != nil {
		w.onReject()
	}
	w.end("rejected")
	return w.rejectErr
}
func (w *fakeWA) Ready() <-chan struct{}    { return w.ready }
func (w *fakeWA) Accepted() <-chan struct{} { return w.accepted }
func (w *fakeWA) Refused() bool             { return strings.HasPrefix(w.EndReason(), "server:") } // as wa.Leg
func (w *fakeWA) Stats() (rx, tx media.RingStats) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return media.RingStats{In: w.rxIn}, media.RingStats{Out: 960}
}

// fakeRoom hands out call (as as, if set), or fails with joinErr; every Notice fails
// with noticeErr.
type fakeRoom struct {
	call      *fakeCall
	as        MatrixCall // call with more methods (video_test.go)
	joinErr   error
	join      func(ctx context.Context) // runs inside JoinCall, if set
	noticeErr error

	mu      sync.Mutex
	notices []string
	modes   []VideoMode // each JoinCall's
}

func (r *fakeRoom) Notice(_ context.Context, text string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notices = append(r.notices, text)
	return r.noticeErr
}

func (r *fakeRoom) JoinCall(ctx context.Context, video VideoMode) (MatrixCall, error) {
	r.mu.Lock()
	r.modes = append(r.modes, video)
	r.mu.Unlock()
	if r.join != nil {
		r.join(ctx)
	}
	if r.joinErr != nil {
		return nil, r.joinErr
	}
	if r.as != nil {
		return r.as, nil
	}
	return r.call, nil
}

func (r *fakeRoom) joinedWith() []VideoMode {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.modes)
}

func (r *fakeRoom) posted() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.notices)
}

// fakeCall is a MatrixCall; die ends it as a LiveKit disconnect would.
type fakeCall struct {
	present    map[string]rtc.CallMember
	presentErr error
	ringErr    error
	connectErr error
	connect    func(ctx context.Context) // runs inside ConnectMedia, if set
	ring       func()                    // runs inside Ring, if set
	codec      media.VideoCodec          // ConnectMedia's
	noMembers  bool                      // Ring finds nobody to ring
	service    []id.UserID               // not For
	callers    func(id.UserID) bool      // For's callers (Matrix.WithCallers); nil = every human
	stats      MatrixStats               // what Stats returns
	bound      chan struct{}
	heard      chan struct{}
	changed    chan struct{}
	rang       chan time.Duration // gets the lifetime of every Ring
	out        media.Source       // AudioOut, the same every call

	mu      sync.Mutex
	steps   []string // "ring" and "connect", in order
	hangups []string
	plays   int
	playing media.Source // the last Play's source
	done    chan struct{}
	reason  string
	lost    map[string]bool // who is not HungUp: everyone else left on purpose
	silent  map[string]bool // who is Lost
}

func newFakeCall() *fakeCall {
	return &fakeCall{bound: make(chan struct{}), heard: make(chan struct{}), rang: make(chan time.Duration, 1), done: make(chan struct{}),
		changed: make(chan struct{}, 1), lost: map[string]bool{}, silent: map[string]bool{}, out: media.NewMixer(), stats: MatrixStats{Membership: rtc.MembershipStats{Restarts: 1}}}
}

func (c *fakeCall) Play(src media.Source) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.plays++
	c.playing = src
}
func (c *fakeCall) AudioOut() media.Source { return c.out }
func (c *fakeCall) HandOver()              {}
func (c *fakeCall) Hangup(reason string) {
	c.mu.Lock()
	c.hangups = append(c.hangups, reason)
	c.mu.Unlock()
	c.die(reason)
}
func (c *fakeCall) die(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.done:
	default:
		c.reason = reason
		close(c.done)
	}
}
func (c *fakeCall) Done() <-chan struct{} { return c.done }
func (c *fakeCall) EndReason() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reason
}
func (c *fakeCall) Self() id.UserID { return self }
func (c *fakeCall) For(user id.UserID) bool {
	return user != self && !slices.Contains(c.service, user) && (c.callers == nil || c.callers(user))
}
func (c *fakeCall) ConnectMedia(ctx context.Context, codec media.VideoCodec) error {
	c.mu.Lock()
	c.codec = codec
	c.mu.Unlock()
	c.step("connect")
	if c.connect != nil {
		c.connect(ctx)
	}
	return c.connectErr
}
func (c *fakeCall) Ring(_ context.Context, lifetime time.Duration) (id.EventID, error) {
	c.step("ring")
	if c.ring != nil {
		c.ring()
	}
	c.rang <- lifetime
	if c.ringErr != nil || c.noMembers {
		return "", c.ringErr
	}
	return notif, nil
}
func (c *fakeCall) Present(context.Context) (map[string]rtc.CallMember, error) {
	return c.present, c.presentErr
}
func (c *fakeCall) Bound() <-chan struct{} { return c.bound }
func (c *fakeCall) Heard() <-chan struct{} { return c.heard }
func (c *fakeCall) Stats() MatrixStats     { return c.stats }
func (c *fakeCall) HungUp(identity string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.lost[identity]
}
func (c *fakeCall) Lost(identity string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.silent[identity]
}
func (c *fakeCall) Changes() <-chan struct{} { return c.changed }

// session is identity's new LiveKit session, or a lost one: it did not hang up.
func (c *fakeCall) session(identity string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lost[identity] = true
}

// goodbye is identity's latest session leaving on purpose.
func (c *fakeCall) goodbye(identity string) {
	c.mu.Lock()
	delete(c.lost, identity)
	c.mu.Unlock()
	c.changed <- struct{}{}
}

// media is identity's media stopping, or coming again.
func (c *fakeCall) media(identity string, comes bool) {
	c.mu.Lock()
	c.silent[identity] = !comes
	c.mu.Unlock()
	c.changed <- struct{}{}
}

func (c *fakeCall) step(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.steps = append(c.steps, s)
}

func (c *fakeCall) setup() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.steps)
}

func (c *fakeCall) hungUp() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.hangups)
}

// run is one RunInbound or RunOutbound in the background.
type run struct {
	wa     *fakeWA
	video  *videoWA // wa as a VideoSource, handed over instead of wa (withVideo)
	room   *fakeRoom
	call   *fakeCall
	events chan *event.Event
	cancel context.CancelFunc
	out    chan Outcome
	notice string // the start notice checkNotices expects

	mu         sync.Mutex
	stats      []Stats
	dials      int    // Dialer calls (outbound)
	videoDials []bool // their video arguments
}

// options are long enough never to fire unless a test shortens them.
func options() CallOptions {
	return CallOptions{Peer: "Alice (+491)", RingTimeout: time.Minute, SilenceWarn: time.Minute,
		NoMediaTimeout: time.Minute, MaxDuration: time.Hour, StatsEvery: time.Hour, Log: zerolog.Nop()}
}

func newRun() *run {
	call := newFakeCall()
	return &run{wa: newFakeWA(), room: &fakeRoom{call: call}, call: call,
		events: make(chan *event.Event, 64), out: make(chan Outcome, 1)}
}

func (r *run) start(o CallOptions) *run {
	ctx := r.prepare(&o)
	r.notice = "Incoming WhatsApp call from Alice (+491)"
	go func() { r.out <- RunInbound(ctx, r.leg(), r.room, r.events, o) }()
	return r
}

// leg is the WhatsApp leg the run hands over: wa, or wa as a VideoSource.
func (r *run) leg() interface {
	InboundLeg
	OutboundLeg
} {
	if r.video != nil {
		return r.video
	}
	return r.wa
}

// prepare makes the run's context and collects its stats.
func (r *run) prepare(o *CallOptions) context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	o.OnStats = func(_ time.Time, s Stats) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.stats = append(r.stats, s)
	}
	return ctx
}

// rang waits for the ring, i.e. for the call to be about to enter its loop.
func (r *run) rang(t *testing.T) {
	t.Helper()
	select {
	case <-r.call.rang:
	case <-time.After(5 * time.Second):
		t.Fatal("never rang")
	}
}

func (r *run) wait(t *testing.T) Outcome {
	t.Helper()
	defer r.cancel()
	select {
	case o := <-r.out:
		return o
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not return")
		return Outcome{}
	}
}

// waitFor polls until cond holds (a leg call made by the state machine's goroutine).
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func memberEvent(sender id.UserID, key string, content map[string]any) *event.Event {
	return &event.Event{Type: rtc.CallMemberEventType, StateKey: &key, Sender: sender, RoomID: "!room:hs",
		Timestamp: time.Now().UnixMilli(), Content: event.Content{Raw: content}}
}

func joined(sender id.UserID, key string) *event.Event { return joinedWith(sender, key, "DEV") }

func joinedWith(sender id.UserID, key, device string) *event.Event {
	return memberEvent(sender, key, map[string]any{"application": "m.call", "call_id": "", "scope": "m.room",
		"device_id": device, "expires": 14400000})
}

func left(sender id.UserID, key string) *event.Event {
	return memberEvent(sender, key, map[string]any{})
}

// at sets evt's origin_server_ts.
func at(evt *event.Event, ts int64) *event.Event {
	evt.Timestamp = ts
	return evt
}

// leftRoom is user's m.room.member leave (or kick, sent by someone else) at ts.
func leftRoom(sender, user id.UserID, ts int64) *event.Event {
	return roomMember(sender, user, ts, event.MembershipLeave)
}

// roomMember is user's m.room.member at ts. Its parsed content says something else: the
// appservice's state store may have changed it since.
func roomMember(sender, user id.UserID, ts int64, m event.Membership) *event.Event {
	key := string(user)
	return &event.Event{Type: event.StateMember, StateKey: &key, Sender: sender, RoomID: "!room:hs", Timestamp: ts,
		Content: event.Content{Raw: map[string]any{"membership": string(m)}, Parsed: &event.MemberEventContent{Membership: "stale"}}}
}

func decline(sender id.UserID, notification id.EventID) *event.Event {
	return &event.Event{Type: rtc.DeclineEventType, Sender: sender, RoomID: "!room:hs",
		Content: event.Content{Raw: map[string]any{
			"m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": string(notification)}}}}
}

func check(t *testing.T, o Outcome, res Result, reason string) {
	t.Helper()
	if o.Result != res || !strings.Contains(o.Reason, reason) {
		t.Errorf("outcome = %q (%q), want %q (containing %q)", o.Result, o.Reason, res, reason)
	}
	if o.Ended.IsZero() {
		t.Error("Ended not set")
	}
}

func checkCalls(t *testing.T, who string, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s calls = %q, want %q", who, got, want)
	}
}

func checkNotices(t *testing.T, r *run, end string) {
	t.Helper()
	want := []string{r.notice, end}
	if got := r.room.posted(); !slices.Equal(got, want) {
		t.Errorf("notices = %q, want %q", got, want)
	}
}

const key1 = "_@alice:hs_DEV_m.call"

func TestAnswerOnJoin(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.events <- joined(self, "_@bot:hs_BOT_m.call") // our own: ignored
	r.events <- joined(alice, key1)
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	close(r.wa.ready)
	close(r.call.bound)
	r.events <- decline(alice, notif) // after the answer: ignored
	time.Sleep(20 * time.Millisecond)
	r.wa.end("hangup")
	o := r.wait(t)

	check(t, o, Answered, "whatsapp: hangup")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
	checkNotices(t, r, "WhatsApp call from Alice (+491) ended after 0:00")
	for name, ts := range map[string]time.Time{"Joining": o.Joining, "Rang": o.Rang, "FirstJoin": o.FirstJoin,
		"Answered": o.Answered, "Ready": o.Ready, "Bound": o.Bound, "Ended": o.Ended} {
		if ts.IsZero() {
			t.Errorf("%s not set", name)
		}
	}
	if !(!o.Rang.Before(o.Joining) && !o.FirstJoin.Before(o.Rang) && !o.Answered.Before(o.FirstJoin) &&
		!o.Ended.Before(o.Answered)) {
		t.Errorf("timestamps out of order: %+v", o)
	}
	r.call.mu.Lock()
	defer r.call.mu.Unlock()
	if r.call.plays != 1 {
		t.Errorf("matrix Play called %d times, want 1 (Connect)", r.call.plays)
	}
}

// The ring's lifetime is the ring timeout.
func TestRingLifetime(t *testing.T) {
	o := options()
	o.RingTimeout = 77 * time.Second
	r := newRun().start(o)
	select {
	case got := <-r.call.rang:
		if got != 77*time.Second {
			t.Errorf("Ring lifetime = %s, want 77s", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("never rang")
	}
	r.cancel()
	r.wait(t)
}

// A human already in the call when we join is answered at once, without ringing.
func TestAnswerMemberPresentAtJoin(t *testing.T) {
	r := newRun()
	r.call.present = map[string]rtc.CallMember{"_@bot:hs_BOT_m.call": {Sender: self, Timestamp: 1, Active: true},
		key1: {Sender: alice, Timestamp: 1, Active: true}, "_@bob:hs_DEV_m.call": {Sender: "@bob:hs", Timestamp: 1}}
	r.start(options())
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	r.events <- left(alice, key1)
	o := r.wait(t)

	check(t, o, Answered, "everyone left the Matrix call")
	if !o.Rang.IsZero() || len(r.call.rang) != 0 || o.RingErr != nil {
		t.Errorf("rang although someone was in the call (ring error %v)", o.RingErr)
	}
	if o.FirstJoin.IsZero() || o.Answered.IsZero() {
		t.Errorf("FirstJoin/Answered not set: %+v", o)
	}
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup everyone left the Matrix call")
	checkCalls(t, "matrix", r.call.hungUp(), "everyone left the Matrix call")
}

// A membership sent while JoinCall or ConnectMedia runs waits in the buffered
// channel; the answer comes only once the media is connected.
func TestJoinDuringSetupNotLost(t *testing.T) {
	for _, during := range []string{"JoinCall", "ConnectMedia"} {
		t.Run(during, func(t *testing.T) {
			r := newRun()
			hook := func(context.Context) { r.events <- joined(alice, key1) }
			if during == "JoinCall" {
				r.room.join = hook
			} else {
				r.call.connect = hook
			}
			r.start(options())
			r.rang(t)
			waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
			r.cancel()
			check(t, r.wait(t), Interrupted, "interrupted")
			checkCalls(t, "matrix setup", r.call.setup(), "ring", "connect")
		})
	}
}

// Events buffered while joining are older than Present's snapshot: a leave and rejoin
// (an Element Call reload) must not end the call answered from the snapshot.
func TestBufferedEventsOlderThanSnapshot(t *testing.T) {
	ts := time.Now().UnixMilli()
	r := newRun()
	r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: ts, Active: true}}
	r.room.join = func(context.Context) {
		r.events <- at(left(alice, key1), ts-2)
		r.events <- at(joined(alice, key1), ts-1)
	}
	r.start(options())
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	time.Sleep(20 * time.Millisecond)
	select {
	case o := <-r.out:
		t.Fatalf("ended with alice still in the call: %+v", o)
	default:
	}
	r.events <- at(left(alice, key1), ts) // same timestamp, newer event: applied
	check(t, r.wait(t), Answered, "everyone left the Matrix call")
}

// A human who joined and left while we were joining is not answered for: the room
// rings instead.
func TestJoinedAndLeftDuringSetup(t *testing.T) {
	ts := time.Now().UnixMilli()
	o := options()
	o.RingTimeout = 50 * time.Millisecond
	r := newRun()
	r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: ts - 1}}
	r.room.join = func(context.Context) {
		r.events <- at(joined(alice, key1), ts-2)
		r.events <- at(left(alice, key1), ts-1)
	}
	r.start(o)
	r.rang(t)
	out := r.wait(t)
	check(t, out, Missed, "nobody joined")
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
}

// A caller who hangs up while we join the Matrix call is caller gone: no ring, no
// answer, whether or not someone is in the call.
func TestCallerGoneDuringJoin(t *testing.T) {
	for _, present := range []bool{false, true} {
		r := newRun()
		if present {
			r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1, Active: true}}
		}
		r.room.join = func(context.Context) { r.wa.end("terminated") }
		o := r.start(options()).wait(t)

		check(t, o, CallerGone, "whatsapp: terminated")
		if len(r.call.rang) != 0 || o.RingErr != nil {
			t.Errorf("present %v: rang for a caller who was gone (ring error %v)", present, o.RingErr)
		}
		checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
		checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
		checkNotices(t, r, "Missed WhatsApp call from Alice (+491)")
	}
}

// meowcaller's 1:1 Answer fails only for a call it has dropped, and it closes Done
// just after: caller gone, not failed.
func TestCallerGoneAtAnswer(t *testing.T) {
	r := newRun()
	r.wa.answerErr = errors.New("meowcaller: unknown call X")
	r.wa.onAnswer = func() { time.AfterFunc(20*time.Millisecond, func() { r.wa.end("terminated") }) }
	r.start(options())
	r.rang(t)
	r.events <- joined(alice, key1)
	o := r.wait(t)

	check(t, o, CallerGone, "whatsapp: terminated")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "play nil")
	checkNotices(t, r, "Missed WhatsApp call from Alice (+491)")
}

// A human who leaves the room (or is kicked) cannot clear their membership: the room
// leave drops it. An older leave, from before the membership, does not.
func TestRoomLeaveEndsCall(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	member := joined(alice, key1)
	r.events <- member
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	r.events <- leftRoom(alice, alice, member.Timestamp-1)                         // left and rejoined before the membership
	r.events <- leftRoom(self, self, member.Timestamp+1)                           // ours: not handled
	r.events <- roomMember(alice, alice, member.Timestamp+1, event.MembershipJoin) // a profile change
	time.Sleep(20 * time.Millisecond)
	select {
	case o := <-r.out:
		t.Fatalf("ended with alice still in the call: %+v", o)
	default:
	}
	r.events <- leftRoom("@admin:hs", alice, member.Timestamp+1) // kicked
	o := r.wait(t)

	check(t, o, Answered, "everyone left the Matrix call")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup everyone left the Matrix call")
}

func TestDecline(t *testing.T) {
	for _, rejectErr := range []error{nil, errors.New("send failed")} {
		r := newRun()
		r.wa.rejectErr = rejectErr
		r.start(options())
		r.rang(t)
		r.events <- decline(alice, notif)
		o := r.wait(t)

		// Reject closed the WA leg's Done: still declined, not caller gone.
		check(t, o, Declined, "declined by @alice:hs")
		if (o.Err != nil) != (rejectErr != nil) {
			t.Errorf("Err = %v with reject error %v", o.Err, rejectErr)
		}
		checkCalls(t, "wa", r.wa.calls(), "play", "reject", "play nil")
		checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
		checkNotices(t, r, "Declined WhatsApp call from Alice (+491)")
	}
}

// A decline in Element while your phone's answer ended the leg (wa.Leg's Reject then
// sends nothing and returns with the earlier end's reason): not our decline.
func TestDeclineAnsweredElsewhere(t *testing.T) {
	r := newRun()
	r.wa.onReject = func() { r.wa.end(AnsweredElsewhere) }
	r.start(options())
	r.rang(t)
	r.events <- decline(alice, notif)
	o := r.wait(t)

	check(t, o, CallerGone, "whatsapp: "+AnsweredElsewhere)
	checkNotices(t, r, "WhatsApp call from Alice (+491) answered on another device")
}

func TestDeclineOtherNotificationIgnored(t *testing.T) {
	o := options()
	o.RingTimeout = 100 * time.Millisecond
	r := newRun().start(o)
	r.rang(t)
	r.events <- decline(alice, "$other")
	r.events <- decline(self, notif) // never from ourselves
	check(t, r.wait(t), Missed, "nobody joined")
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
}

// Ring timeout: leave Matrix, leave WhatsApp ringing (D7) but stop it pulling our mixer.
func TestRingTimeout(t *testing.T) {
	o := options()
	o.RingTimeout = 50 * time.Millisecond
	r := newRun().start(o)
	out := r.wait(t)

	check(t, out, Missed, "nobody joined within 50ms")
	if out.Rang.IsZero() || out.RingErr != nil {
		t.Errorf("Rang %v, RingErr %v", out.Rang, out.RingErr)
	}
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
	checkCalls(t, "matrix", r.call.hungUp(), out.Reason)
	checkNotices(t, r, "Missed WhatsApp call from Alice (+491)")
	if !out.Answered.IsZero() || !out.FirstJoin.IsZero() {
		t.Errorf("answered/joined set: %+v", out)
	}
}

// Without anyone to ring (Ring returns "", or fails) the call still waits for a joiner,
// and RingErr says why there was no ring.
func TestRingFailedStillWaits(t *testing.T) {
	for _, c := range []struct {
		ringErr   error
		noMembers bool
		want      string
	}{{errors.New("429"), false, "ringing the room: 429"}, {nil, true, "nobody else in the room to ring"}} {
		r := newRun()
		r.call.ringErr, r.call.noMembers = c.ringErr, c.noMembers
		r.start(options())
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
		r.wa.end("hangup")
		o := r.wait(t)
		check(t, o, Answered, "whatsapp: hangup")
		if !o.Rang.IsZero() {
			t.Error("Rang set although Ring sent nothing")
		}
		if o.RingErr == nil || o.RingErr.Error() != c.want {
			t.Errorf("RingErr = %v, want %q", o.RingErr, c.want)
		}
	}
}

func TestCallerGoneBeforeAnswer(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.wa.end("timeout")
	o := r.wait(t)

	check(t, o, CallerGone, "whatsapp: timeout")
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
	checkNotices(t, r, "Missed WhatsApp call from Alice (+491)")
}

// Your phone answered the call while it rang in Matrix (m5-plan R1): caller gone, the
// ring and our membership end as for a caller who hung up, its own notice.
func TestAnsweredElsewhere(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.wa.end(AnsweredElsewhere)
	o := r.wait(t)

	check(t, o, CallerGone, "whatsapp: "+AnsweredElsewhere)
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
	checkNotices(t, r, "WhatsApp call from Alice (+491) answered on another device")
}

// A caller who hung up before we joined: no Matrix call at all.
func TestCallerGoneBeforeJoin(t *testing.T) {
	r := newRun()
	r.wa.end("hangup")
	r.room.joinErr = errors.New("JoinCall must not run")
	o := r.start(options()).wait(t)
	check(t, o, CallerGone, "whatsapp: hangup")
	if !o.Joining.IsZero() {
		t.Error("joined the Matrix call for a caller who was gone")
	}
}

func TestEveryoneLeft(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.events <- joined(alice, key1)
	r.events <- joined("@bob:hs", "_@bob:hs_DEV_m.call")
	r.events <- left(alice, key1)
	time.Sleep(20 * time.Millisecond)
	select {
	case o := <-r.out:
		t.Fatalf("ended with one human still in the call: %+v", o)
	default:
	}
	// An expired membership counts as gone (re-sent with a created_ts 5 h ago).
	expired := joined("@bob:hs", "_@bob:hs_DEV_m.call")
	expired.Content.Raw["created_ts"] = time.Now().Add(-5 * time.Hour).UnixMilli()
	r.events <- expired
	o := r.wait(t)

	check(t, o, Answered, "everyone left the Matrix call")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup everyone left the Matrix call")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
}

// A failed Answer leaves WhatsApp alone, like any Matrix-side failure before the answer.
// (meowcaller fails a 1:1 Answer only for a dropped call; a group accept can fail to send.)
func TestAnswerFails(t *testing.T) {
	r := newRun()
	r.wa.answerErr = errors.New("send accept")
	r.start(options())
	r.rang(t)
	r.events <- joined(alice, key1)
	o := r.wait(t)
	check(t, o, Failed, "answering the WhatsApp call: send accept")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "play nil")
	if !o.Answered.IsZero() || o.Err == nil {
		t.Errorf("outcome %+v", o)
	}
}

// The Matrix leg dying before the answer leaves WhatsApp ringing, without our mixer.
func TestMatrixDiesBeforeAnswer(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.call.die("livekit: duplicate identity")
	o := r.wait(t)

	check(t, o, Failed, "livekit: duplicate identity")
	if o.Err == nil {
		t.Error("Err not set")
	}
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason) // to leave the membership
	checkNotices(t, r, "WhatsApp call from Alice (+491) failed: livekit: duplicate identity")
}

func TestMatrixDiesAfterAnswer(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.events <- joined(alice, key1)
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	r.call.die("livekit: room closed")
	o := r.wait(t)

	check(t, o, Answered, "livekit: room closed")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup livekit: room closed")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
}

func TestWatchdogNoMedia(t *testing.T) {
	o := options()
	o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 60*time.Millisecond
	r := newRun().start(o)
	r.rang(t)
	r.events <- joined(alice, key1)
	out := r.wait(t)

	check(t, out, Answered, "watchdog: no WhatsApp audio for 60ms")
	if d := out.Ended.Sub(out.Answered); d < 60*time.Millisecond {
		t.Errorf("watchdog fired after %s", d)
	}
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup "+out.Reason)
	checkCalls(t, "matrix", r.call.hungUp(), out.Reason)
}

// The far leg's limits, once it gives some (a 1:1 call that became a group call, m8-plan
// D58), replace the options' in the running call, also for the silence already counted.
func TestWatchdogFarLimits(t *testing.T) {
	o := options()
	o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond
	r := newRun()
	var checks atomic.Int32
	r.wa.limits = func() (warn, noMedia time.Duration) {
		if checks.Add(1) < 4 {
			return 0, 0
		}
		return 300 * time.Millisecond, 400 * time.Millisecond
	}
	r.start(o)
	r.rang(t)
	r.events <- joined(alice, key1)
	out := r.wait(t)

	check(t, out, Answered, "watchdog: no WhatsApp audio for 400ms")
	if d := out.Ended.Sub(out.Answered); d < 400*time.Millisecond {
		t.Errorf("watchdog fired after %s", d)
	}
}

// Inbound audio keeps the watchdog quiet; no watchdog before the answer either.
func TestWatchdogQuietWithAudio(t *testing.T) {
	o := options()
	o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 10*time.Millisecond, 30*time.Millisecond
	r := newRun()
	r.wa.rxIn = 320
	r.start(o)
	r.rang(t)
	time.Sleep(60 * time.Millisecond) // unanswered: no watchdog
	r.events <- joined(alice, key1)
	time.Sleep(100 * time.Millisecond)
	r.wa.end("hangup")
	check(t, r.wait(t), Answered, "whatsapp: hangup")

	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.stats) < 5 {
		t.Fatalf("OnStats called %d times", len(r.stats))
	}
	last := r.stats[len(r.stats)-1]
	if last.FarRx.In != 320 || last.FarTx.Out != 960 || last.Matrix.Membership.Restarts != 1 {
		t.Errorf("stats = %+v", last)
	}
}

func TestMaxDuration(t *testing.T) {
	o := options()
	o.MaxDuration = 50 * time.Millisecond
	r := newRun().start(o)
	r.rang(t)
	r.events <- joined(alice, key1)
	out := r.wait(t)
	check(t, out, Answered, "max duration reached")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup max duration reached")
}

func TestInterruptedBeforeAnswer(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.cancel()
	o := r.wait(t)

	check(t, o, Interrupted, "interrupted")
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil") // left ringing
	checkCalls(t, "matrix", r.call.hungUp(), "interrupted")
	checkNotices(t, r, "Missed WhatsApp call from Alice (+491)") // posted despite the cancelled ctx
}

func TestInterruptedAfterAnswer(t *testing.T) {
	r := newRun().start(options())
	r.rang(t)
	r.events <- joined(alice, key1)
	waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
	r.cancel()
	o := r.wait(t)

	check(t, o, Interrupted, "interrupted")
	checkCalls(t, "wa", r.wa.calls(), "play", "answer", "hangup interrupted")
	checkCalls(t, "matrix", r.call.hungUp(), "interrupted")
	checkNotices(t, r, "WhatsApp call from Alice (+491) ended after 0:00")
}

// A Matrix setup failure leaves the WhatsApp call ringing, untouched (nothing was wired),
// and says so in the room.
func TestSetupFailure(t *testing.T) {
	r := newRun()
	r.room.joinErr = errors.New("lk-jwt: HTTP 502")
	o := r.start(options()).wait(t)

	check(t, o, Failed, "joining the Matrix call: lk-jwt: HTTP 502")
	if o.Err == nil || o.Joining.IsZero() {
		t.Errorf("outcome %+v", o)
	}
	checkCalls(t, "wa", r.wa.calls())
	checkNotices(t, r, "WhatsApp call from Alice (+491) failed: joining the Matrix call: lk-jwt: HTTP 502")
}

// The room rings before the media is connected, which takes seconds; a media failure
// after the ring fails the call like any setup failure, and leaves the Matrix call.
func TestMediaFailureAfterRing(t *testing.T) {
	r := newRun()
	r.call.connectErr = errors.New("lk-jwt: HTTP 502")
	o := r.start(options()).wait(t)

	check(t, o, Failed, "joining the Matrix call: lk-jwt: HTTP 502")
	if o.Rang.IsZero() {
		t.Error("Rang not set")
	}
	checkCalls(t, "matrix setup", r.call.setup(), "ring", "connect")
	checkCalls(t, "matrix", r.call.hungUp(), o.Reason)
	checkCalls(t, "wa", r.wa.calls(), "play", "play nil")
	checkNotices(t, r, "WhatsApp call from Alice (+491) failed: joining the Matrix call: lk-jwt: HTTP 502")
}

// Shutdown while joining is an interruption, not a failure.
func TestSetupInterrupted(t *testing.T) {
	r := newRun()
	r.room.joinErr = context.Canceled
	r.room.join = func(context.Context) { r.cancel() }
	check(t, r.start(options()).wait(t), Interrupted, "interrupted")
}

// A closed events channel is not an end, and does not spin the loop.
func TestEventsClosed(t *testing.T) {
	o := options()
	o.RingTimeout = 50 * time.Millisecond
	r := newRun()
	close(r.events)
	check(t, r.start(o).wait(t), Missed, "nobody joined")
}

func TestMinSec(t *testing.T) {
	for d, want := range map[time.Duration]string{0: "0:00", 59600 * time.Millisecond: "1:00",
		61 * time.Second: "1:01", 3*time.Hour + 50*time.Minute: "230:00"} {
		if got := minSec(d); got != want {
			t.Errorf("minSec(%s) = %q, want %q", d, got, want)
		}
	}
}

// With RingFirst (an incoming group call, D76) only a join after our ring is the answer.
// Someone in the Matrix call before that, by the snapshot or by an event that came while we
// joined or while the ring was under way, ends the call unanswered, with a notice that says
// so; so do, at once, a ring that failed or found nobody, and a room that refuses to be rung.
func TestRingFirst(t *testing.T) {
	present := map[string]rtc.CallMember{key1: {Sender: alice, Active: true}}
	const refused = "Incoming WhatsApp call from Alice (+491). Use the WhatsApp app to answer: "
	for _, tc := range []struct {
		name  string
		setup func(r *run)
		rings bool
		after bool // alice joins after the ring (or its failure)
		why   NotRung
	}{
		{name: "in it at the join", setup: func(r *run) { r.call.present = present }, why: AlreadyInCall},
		{name: "joins while we join", setup: func(r *run) {
			r.room.join = func(context.Context) { r.events <- joined(alice, key1) }
		}, why: AlreadyInCall},
		{name: "leaves while we join", setup: func(r *run) {
			r.call.present = present
			r.room.join = func(context.Context) { r.events <- left(alice, key1) }
		}, rings: true, after: true},
		{name: "answers the ring", setup: func(*run) {}, rings: true, after: true},
		{name: "joins while the ring is under way", setup: func(r *run) {
			r.call.ring = func() { r.events <- joined(alice, key1) }
		}, rings: true, why: AlreadyInCall},
		{name: "answers before the ring's response", setup: func(r *run) {
			r.call.ring = func() {
				r.events <- &event.Event{Type: rtc.NotificationEventType, ID: notif}
				r.events <- joined(alice, key1)
			}
		}, rings: true},
		{name: "joins just before the ring", setup: func(r *run) {
			r.call.ring = func() {
				r.events <- joined(alice, key1)
				r.events <- &event.Event{Type: rtc.NotificationEventType, ID: notif}
			}
		}, rings: true, why: AlreadyInCall},
		{name: "the ring fails", setup: func(r *run) { r.call.ringErr = errors.New("no") }, rings: true, why: RingFailed},
		{name: "nobody to ring", setup: func(r *run) { r.call.noMembers = true }, rings: true, why: RingFailed},
		{name: "the room refuses", setup: func(r *run) { r.room.joinErr = fmt.Errorf("portal: %w", NotRung("so there")) },
			why: "so there"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRun()
			tc.setup(r)
			o := options()
			o.RingFirst = true
			r.start(o)
			if tc.rings {
				r.rang(t)
			}
			if tc.after {
				r.events <- joined(alice, key1)
			}
			if tc.why == "" {
				waitFor(t, "the answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
				r.wa.end("over")
				check(t, r.wait(t), Answered, "whatsapp: over")
				return
			}
			got := r.wait(t)
			check(t, got, Missed, string(tc.why))
			if took := got.Ended.Sub(got.Joining); took > time.Second {
				t.Errorf("ended after %s", took)
			}
			if steps := r.call.setup(); !tc.rings && len(steps) != 0 {
				t.Errorf("before the ring: %q", steps)
			}
			if slices.Contains(r.wa.calls(), "answer") {
				t.Errorf("the leg got %q", r.wa.calls())
			}
			if rang := tc.rings && tc.why != RingFailed; got.Rang.IsZero() == rang {
				t.Errorf("rang %v, want %v", got.Rang, rang)
			}
			if n := r.room.posted(); n[len(n)-1] != refused+string(tc.why) {
				t.Errorf("notices %q", n)
			}
		})
	}
}
