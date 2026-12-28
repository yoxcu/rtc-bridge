package wa

import (
	"bytes"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The send half (m7-plan D27, D29, D30) on the control fake, which models meowcaller's
// sender: the tests assert what the fake would packetize, and that the Leg's taken is
// that count, not the order of calls.

// testCamera is a source for VideoIn as the VP8 stage is (D25): the Main clip's P frames,
// its IDR for the first frame and the first frame after a request; it ignores the
// first lose requests (lost ones).
type testCamera struct {
	sink media.VideoSink
	aus  [][]byte // the Main clip: an IDR, then P frames up to 59

	mu       sync.Mutex
	want     bool // the next frame is an IDR
	lose     int
	requests int
	n        int // frames written
}

func (c *testCamera) request() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests++
	if c.lose > 0 {
		c.lose--
		return
	}
	c.want = true
}

func (c *testCamera) asked() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requests
}

// frame writes the next frame with RTP time rtp.
func (c *testCamera) frame(rtp uint32) {
	c.mu.Lock()
	au := c.aus[1+c.n%59]
	if c.want {
		au = c.aus[0]
	}
	c.want = false
	c.n++
	c.mu.Unlock()
	c.sink.WriteVideo(media.VideoFrame{AU: au, RTPTime: rtp})
}

// sendTest is a Leg on the fake call in virtual time with a camera on its VideoIn, the
// camera's frames 50 ms apart.
type sendTest struct {
	t    *testing.T
	l    *Leg
	f    *fakeCall
	clk  *media.FakeClock
	cam  *testCamera
	rtp  uint32 // the next frame's
	logs *syncBuffer
}

// syncBuffer is the Leg's log: the stanza goroutine and the test's own calls write it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func (s *syncBuffer) Bytes() []byte { return []byte(s.String()) }

func (s *syncBuffer) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b.Reset()
}

func newSendTest(t *testing.T, video bool) *sendTest {
	var logs syncBuffer
	l, f := newFakeCallLeg(&fakeCall{video: video}, zerolog.New(&logs))
	clk := &media.FakeClock{}
	clk.Advance(time.Hour) // the sender's zero times mean "none yet"
	l.clk = clk
	st := &sendTest{t: t, l: l, f: f, clk: clk, cam: &testCamera{aus: mainClip(t), want: true}, logs: &logs}
	st.cam.sink = l.VideoIn(st.cam.request)
	t.Cleanup(func() { l.finish("test over") })
	return st
}

// frames writes n frames, lets the Leg send what each asked for, and then lets 50 ms pass: the
// Leg's goroutines read the clock too.
func (st *sendTest) frames(n int) {
	for range n {
		st.cam.frame(st.rtp)
		st.rtp += 4500
		st.settle()
		st.clk.Advance(50 * time.Millisecond)
	}
}

// settle waits until the Leg's stanza goroutine and writer are done.
func (st *sendTest) settle() {
	st.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); st.l.stanzas.busy() || st.l.out.busy(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			st.t.Fatal("the Leg's goroutines are still busy")
		}
	}
}

// open is the media start and our answer.
func (st *sendTest) open() {
	st.l.mediaReady(st.clk.Now())
	if err := st.l.Answer(); err != nil {
		st.t.Fatal(err)
	}
	st.settle()
}

// keys is what the fake packetized since packet from: I for an IDR, P else.
func (st *sendTest) keys(from int) string {
	var b strings.Builder
	for _, p := range st.f.sent()[from:] {
		b.WriteString(map[bool]string{true: "I", false: "P"}[p.key])
	}
	return b.String()
}

// stanzas is the fake's calls without the answer.
func (st *sendTest) stanzas() []string {
	return slices.DeleteFunc(st.f.got(), func(c string) bool { return c == "answer" })
}

// tx takes the Leg's send counters and checks that taken is what the fake packetized.
func (st *sendTest) tx() media.VideoTxStats {
	st.t.Helper()
	_, tx := st.l.VideoStats()
	if n := len(st.f.sent()); tx.Taken != n {
		st.t.Errorf("taken %d, the fake packetized %d", tx.Taken, n)
	}
	return tx
}

// A new Leg's send half: not open, the latch clear, nothing announced, no IDR wanted,
// no timer (D29's initial state).
func TestSendInitialState(t *testing.T) {
	l, _ := newFakeCallLeg(&fakeCall{video: true}, zerolog.Nop())
	if s := l.snd; s.open() || s.latch || s.announced != announcedNone || s.needIDR || !s.video || s.idle != sendIdle ||
		l.idle != nil {
		t.Errorf("initial state %+v, timer %v", s, l.idle)
	}
}

// A WhatsApp video call with our camera on while it rings (R59): nothing reaches the
// caller before the answer; after it no stanza (the call says our camera is on, D40:
// no 6 → 1 flip), the first P frame asks for an IDR, and from the IDR on all is sent.
func TestSendInboundVideoCall(t *testing.T) {
	st := newSendTest(t, true)
	st.l.mediaReady(st.clk.Now())
	st.frames(3) // ringing
	if len(st.f.sent()) != 0 || st.l.idle != nil || st.l.out.busy() {
		t.Fatalf("before the answer: %d packetized, timer %v, writer %v", len(st.f.sent()), st.l.idle, st.l.out.busy())
	}
	if err := st.l.Answer(); err != nil {
		t.Fatal(err)
	}
	st.frames(5)
	if got := st.keys(0); got != "IPPP" {
		t.Errorf("packetized %s, want IPPP", got)
	}
	if got := st.stanzas(); len(got) != 0 {
		t.Errorf("stanzas %v", got)
	}
	tx := st.tx()
	if tx.Frames != 8 || tx.DroppedBeforeAnswer != 3 || tx.DroppedWaitIDR != 1 || tx.IDRs != 1 || tx.OwnRequests != 1 ||
		tx.MaxKeyframeWait != 50*time.Millisecond || st.cam.asked() != 1 {
		t.Errorf("tx %+v, %d requests", tx, st.cam.asked())
	}
}

// A video call we dialled: frames before the callee's accept are dropped, after it the
// same as an answer.
func TestSendOutboundVideoCall(t *testing.T) {
	st := newSendTest(t, true)
	st.l.mediaReady(st.clk.Now()) // media runs from the offer ack
	st.frames(2)
	st.l.markAccepted()
	st.frames(3)
	if got := st.keys(0); got != "IP" {
		t.Errorf("packetized %s, want IP", got)
	}
	if tx := st.tx(); tx.DroppedBeforeAnswer != 2 || tx.DroppedWaitIDR != 1 {
		t.Errorf("tx %+v", tx)
	}
}

// D40: the camera 1 s after the answer gets no 6; no camera for sendIdle does, and the
// camera that comes later turns ours on (1, then one request, then its IDR). Frames
// that stop announce our camera off sendIdle later, not before.
func TestSendIdle(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.clk.Advance(time.Second)
	st.frames(2)
	if got := st.stanzas(); len(got) != 0 || st.keys(0) != "IP" {
		t.Errorf("camera 1 s late: stanzas %v, packetized %s", got, st.keys(0))
	}

	st = newSendTest(t, true)
	st.open()
	st.clk.Advance(sendIdle)
	st.l.idleFired()
	st.settle()
	st.frames(3)
	if got, want := st.stanzas(), []string{"stop video", "video enabled true"}; !slices.Equal(got, want) {
		t.Errorf("no camera, then one: %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IP" { // the 1's frame dropped, then the IDR asked for after it
		t.Errorf("packetized %s, want IP", got)
	}
	st.clk.Advance(sendIdle - 100*time.Millisecond)
	st.l.idleFired()
	st.settle()
	if n := len(st.stanzas()); n != 2 {
		t.Errorf("off before sendIdle: %v", st.stanzas())
	}
	st.clk.Advance(100 * time.Millisecond)
	st.l.idleFired()
	st.settle()
	if got := st.stanzas(); len(got) != 3 || got[2] != "stop video" {
		t.Errorf("frames stopped: %v", got)
	}
	tx := st.tx()
	if tx.CameraOn != 1 || tx.CameraOff != 2 || tx.DroppedGated != 1 || tx.OwnRequests != 1 {
		t.Errorf("tx %+v", tx)
	}
	if !strings.Contains(st.logs.String(), `"why":"idle"`) {
		t.Errorf("no idle off line:\n%s", st.logs)
	}
}

// The idle timer itself: armed at the answer, reset by each frame, stopped at the end
// and never armed again after it.
func TestSendIdleTimer(t *testing.T) {
	l, f := newFakeCallLeg(&fakeCall{video: true}, zerolog.Nop())
	l.snd.idle = 200 * time.Millisecond
	sink := l.VideoIn(func() {})
	l.mediaReady(time.Now())
	if err := l.Answer(); err != nil {
		t.Fatal(err)
	}
	aus := mainClip(t)
	for i := range 5 {
		sink.WriteVideo(media.VideoFrame{AU: aus[i], RTPTime: uint32(4500 * i)})
		time.Sleep(10 * time.Millisecond)
	}
	if got := waitCalls(t, f, 2); !slices.Equal(got, []string{"answer", "stop video"}) {
		t.Errorf("calls %v", got)
	}
	l.finish("test over")
	sink.WriteVideo(media.VideoFrame{AU: aus[5], RTPTime: 4500 * 5})
	l.smu.Lock()
	armed := l.idle.Stop()
	l.smu.Unlock()
	if armed {
		t.Error("the idle timer was armed after the end")
	}
}

// An off before the answer (the source's SetVideoActive(false)) gives our 6 at the
// answer; frames while latched are dropped; true clears the latch and the next frame
// turns our camera on.
func TestSendLatchBeforeOpen(t *testing.T) {
	st := newSendTest(t, true)
	st.cam.sink.SetVideoActive(false)
	st.open()
	st.frames(2)
	st.cam.sink.SetVideoActive(true)
	if got := st.stanzas(); !slices.Equal(got, []string{"stop video"}) {
		t.Errorf("latched at the answer: %v", got)
	}
	st.frames(3)
	if got, want := st.stanzas(), []string{"stop video", "video enabled true"}; !slices.Equal(got, want) {
		t.Errorf("after the latch: %v, want %v", got, want)
	}
	if tx := st.tx(); tx.DroppedOff != 2 || tx.DroppedGated != 1 || st.keys(0) != "IP" {
		t.Errorf("tx %+v, packetized %s", tx, st.keys(0))
	}
}

// A camera-off, then P frames only (the stage's process goes on, m7-plan facts): our
// 1 at the first frame, a request after it (lost here), the retry 500 ms later while P
// frames come, and from the IDR on everything is sent.
func TestSendTurnOnRetry(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(2)
	st.cam.sink.SetVideoActive(false)
	st.cam.sink.SetVideoActive(true)
	st.settle()
	st.cam.mu.Lock()
	st.cam.lose = 1
	st.cam.mu.Unlock()
	before := len(st.f.sent())
	st.frames(1) // the 1 goes out, then the request
	if got, want := st.stanzas(), []string{"stop video", "video enabled true"}; !slices.Equal(got, want) {
		t.Fatalf("stanzas %v, want %v", got, want)
	}
	st.frames(10) // P frames; the 10th, 500 ms after the request, asks again
	if n := st.cam.asked(); n != 2 {
		t.Errorf("%d requests, want 2", n)
	}
	st.frames(2)
	if got := st.keys(before); got != "IP" {
		t.Errorf("packetized after the 6: %s, want IP", got)
	}
	tx := st.tx()
	if tx.DroppedGated != 1 || tx.DroppedWaitIDR != 10 || tx.OwnRequests != 2 ||
		tx.MaxKeyframeWait != 550*time.Millisecond {
		t.Errorf("tx %+v", tx)
	}
}

// Our 1 fails (whatsmeow's connection is down while the relay runs on): our camera stays
// off, frames retry the 1 every keyframeRetry, not each frame, and the call logs one
// Error; once a 1 goes out the turn-on runs as usual.
func TestSendTurnOnFails(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(2)
	st.cam.sink.SetVideoActive(false)
	st.cam.sink.SetVideoActive(true)
	st.settle()
	st.f.mu.Lock()
	st.f.enableErr = errors.New("not connected")
	st.f.mu.Unlock()
	before := len(st.f.sent())
	st.frames(40) // 2 s: a 1 at the first frame, then one per keyframeRetry
	ons := func() int { return strings.Count(strings.Join(st.stanzas(), ","), "video enabled true") }
	if n := ons(); n != 4 {
		t.Errorf("%d attempts in 2 s, want 4", n)
	}
	st.f.mu.Lock()
	st.f.enableErr = nil
	st.f.mu.Unlock()
	st.frames(9) // the first, keyframeRetry after the last failure, sends the 1
	if n := ons(); n != 5 {
		t.Errorf("%d attempts, want 5", n)
	}
	if got := st.keys(before); got != "IPPPPPPP" {
		t.Errorf("packetized after the outage: %s, want IPPPPPPP", got)
	}
	if n := strings.Count(st.logs.String(), "announcing our camera failed"); n != 1 {
		t.Errorf("%d failure lines, want 1", n)
	}
	if tx := st.tx(); tx.CameraOn != 1 || tx.DroppedGated != 41 || tx.OwnRequests != 1 {
		t.Errorf("tx %+v", tx)
	}
}

// The phone's PLI: meowcaller waits for an IDR, so the Leg drops P frames and asks;
// the stage's IDR on the next frame ends the wait.
func TestSendPeerKeyframe(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(3)
	st.f.pli()
	st.clk.Advance(20 * time.Millisecond)
	st.frames(2)
	if got := st.keys(0); got != "IPPIP" {
		t.Errorf("packetized %s, want IPPIP", got)
	}
	if tx := st.tx(); tx.KeyframeRequests != 1 || tx.OwnRequests != 0 || tx.MaxKeyframeWait != 20*time.Millisecond {
		t.Errorf("tx %+v", tx)
	}
}

// meowcaller drops our frames while the relay is congested, a P frame and an IDR, and asks for
// an IDR from inside the send: none of them counts as taken, the Leg hands it nothing but an
// IDR meanwhile, and the picture starts again with one.
func TestSendCongestion(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(3)
	congested := func(on bool) {
		st.f.mu.Lock()
		st.f.congested = on
		st.f.mu.Unlock()
	}
	congested(true)
	st.frames(2) // a P frame, then the IDR it cost
	congested(false)
	st.frames(3)
	if got := st.keys(0); got != "IPPIPP" {
		t.Errorf("packetized %s, want IPPIPP", got)
	}
	if tx := st.tx(); tx.DroppedSender != 2 || tx.IDRs != 2 || tx.KeyframeRequests != 2 || tx.DroppedWaitIDR != 0 {
		t.Errorf("tx %+v", tx)
	}
}

// meowcaller answers the phone's 4 with our 1 by itself (R27): with our camera off the
// Leg sends 6 again, and nothing is packetized.
func TestSendPeer4AfterOff(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(2)
	st.cam.sink.SetVideoActive(false)
	st.settle()
	st.f.peer4()
	st.settle()
	st.frames(3)
	want := []string{"stop video", "their 4: meowcaller's 1", "stop video"}
	if got := st.stanzas(); !slices.Equal(got, want) {
		t.Errorf("stanzas %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IP" {
		t.Errorf("packetized %s, want IP", got)
	}
	st.tx()
}

// The phone's 0 [U]: the call is voice for us, nothing more is handed, no stanza. Its
// switch back to video finds meowcaller's sender still running: the first frame handed
// after it is an IDR, asked for at the first P frame.
func TestSendPeerVoice(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(2)
	st.l.videoState(meowcaller.VideoState{Raw: 0})
	st.frames(3)
	if got := st.keys(0); got != "IP" || len(st.stanzas()) != 0 {
		t.Errorf("packetized %s, stanzas %v", got, st.stanzas())
	}
	st.l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	st.settle()
	st.frames(3)
	if got := st.keys(0); got != "IPIP" || !slices.Equal(st.stanzas(), []string{"accept video"}) {
		t.Errorf("after the switch back: packetized %s, stanzas %v", got, st.stanzas())
	}
	if tx := st.tx(); tx.DroppedVoice != 3 || tx.DroppedWaitIDR != 1 || tx.OwnRequests != 1 ||
		tx.MaxKeyframeWait != 50*time.Millisecond {
		t.Errorf("tx %+v", tx)
	}
}

// The phone cancels its own switch (its 8) before our AcceptVideo ran, which then fails
// (meowcaller dropped the switch), or the accept fails by itself: the next frame decides
// again, and our camera sends our 11.
func TestSendPeerSwitchCancelled(t *testing.T) {
	for _, cancel := range []bool{true, false} {
		st := newSendTest(t, false)
		st.open()
		st.f.acceptErr = errors.New("meowcaller: no pending peer video upgrade")
		block := make(chan struct{})
		st.f.acceptBlock = block
		st.l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
		if cancel {
			st.f.peer(8)
		}
		close(block)
		st.settle()
		st.frames(3)
		if got, want := st.stanzas(), []string{"accept video", "start video"}; !slices.Equal(got, want) {
			t.Errorf("cancelled %v: stanzas %v, want %v", cancel, got, want)
		}
		if tx := st.tx(); tx.CameraUpgradeSent != 1 || tx.DroppedGated != 3 {
			t.Errorf("cancelled %v: tx %+v", cancel, tx)
		}
	}
}

// The phone switches a voice call to video, and our camera comes on with its camera-on
// (wa-test's run B): the frames before our accept returned wait for it (gated) and ask
// for no switch of ours (D30's order trap); after it our 1 at once and an IDR (no second
// 6). Without a camera the accept is all, and a camera that comes later turns ours on.
func TestSendAcceptedSwitch(t *testing.T) {
	st := newSendTest(t, false)
	st.open()
	block := make(chan struct{})
	st.f.acceptBlock = block
	st.l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	for range 3 { // the accept still on its way: no settle
		st.cam.frame(st.rtp)
		st.rtp += 4500
		st.clk.Advance(50 * time.Millisecond)
	}
	close(block)
	st.settle()
	st.frames(3)
	if got, want := st.stanzas(), []string{"accept video", "video enabled true"}; !slices.Equal(got, want) {
		t.Errorf("stanzas %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IPP" {
		t.Errorf("packetized %s, want IPP", got)
	}
	if tx := st.tx(); tx.DroppedGated != 3 || tx.CameraOn != 1 || tx.OwnRequests != 1 || tx.CameraUpgradeSent != 0 {
		t.Errorf("tx %+v", tx)
	}

	st = newSendTest(t, false)
	st.open()
	st.l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	st.settle()
	if got := st.stanzas(); !slices.Equal(got, []string{"accept video"}) {
		t.Errorf("no camera: %v", got)
	}
	st.frames(3)
	if got, want := st.stanzas(), []string{"accept video", "video enabled true"}; !slices.Equal(got, want) ||
		st.keys(0) != "IP" {
		t.Errorf("camera later: %v, packetized %s", got, st.keys(0))
	}
}

// D31 as the phone did it (docs/m7.md block 1d): our camera on in a voice call sends our
// 11 at its first frame, once; until the phone answers meowcaller gates our frames, and
// so does the Leg. The phone answers by itself with its 4: meowcaller sends our 1 and
// asks for a key frame, and from the IDR on all is sent. The call is video for us from
// then on: our camera off gives our 6 (the phone shows our avatar, the call stays video),
// on again our 1, never a second 11. A voice call we dialled (D32, D42) does the same
// after the accept.
func TestSendUpgrade(t *testing.T) {
	st := newSendTest(t, false)
	st.open()
	st.frames(5)
	if got := st.stanzas(); !slices.Equal(got, []string{"start video"}) || len(st.f.sent()) != 0 {
		t.Fatalf("stanzas %v, packetized %s", got, st.keys(0))
	}
	st.f.peer4()
	st.settle()
	st.frames(3)
	if got := st.keys(0); got != "IPP" {
		t.Errorf("packetized %s, want IPP", got)
	}
	tx := st.tx()
	if tx.CameraUpgradeSent != 1 || tx.CameraUpgradeAccepted != 1 || tx.DroppedGated != 5 || tx.KeyframeRequests != 1 ||
		tx.OwnRequests != 0 || tx.CameraOn != 0 || st.cam.asked() != 1 {
		t.Errorf("tx %+v, %d requests", tx, st.cam.asked())
	}
	l := st.logs.String()
	if !strings.Contains(l, `"state":11`) || strings.Count(l, "the contact accepted our switch to video") != 1 ||
		strings.Contains(l, "not sent") {
		t.Errorf("log:\n%s", l)
	}
	st.cam.sink.SetVideoActive(false)
	st.frames(2)
	st.cam.sink.SetVideoActive(true)
	before := len(st.f.sent())
	st.frames(3)
	want := []string{"start video", "their 4: meowcaller's 1", "stop video", "video enabled true"}
	if got := st.stanzas(); !slices.Equal(got, want) {
		t.Errorf("off and on: %v, want %v", got, want)
	}
	if got := st.keys(before); got != "IP" {
		t.Errorf("packetized after the 1: %s, want IP", got)
	}

	// The phone's 1 answers it too: meowcaller opens our sender and asks for a key frame.
	st = newSendTest(t, false)
	st.open()
	st.frames(2)
	st.f.peer(1)
	st.settle()
	st.frames(2)
	if got := st.stanzas(); !slices.Equal(got, []string{"start video"}) || st.keys(0) != "IP" {
		t.Errorf("the phone's 1: stanzas %v, packetized %s", got, st.keys(0))
	}
	if tx := st.tx(); tx.CameraUpgradeAccepted != 1 {
		t.Errorf("tx %+v", tx)
	}

	// Our camera stopped before the phone answered: our 6 after its 4.
	st = newSendTest(t, false)
	st.open()
	st.frames(2)
	st.clk.Advance(sendIdle)
	st.f.peer4()
	st.settle()
	if got, want := st.stanzas(), []string{"start video", "their 4: meowcaller's 1", "stop video"}; !slices.Equal(got, want) {
		t.Errorf("not live at the 4: %v, want %v", got, want)
	}
	if tx := st.tx(); tx.CameraUpgradeAccepted != 1 || tx.CameraOff != 1 {
		t.Errorf("tx %+v", tx)
	}

	// A voice call we dialled: nothing before the callee's accept, then our 11.
	st = newSendTest(t, false)
	st.l.mediaReady(st.clk.Now())
	st.frames(2)
	if len(st.stanzas()) != 0 {
		t.Errorf("before the accept: %v", st.stanzas())
	}
	st.l.markAccepted()
	st.frames(2)
	if got := st.stanzas(); !slices.Equal(got, []string{"start video"}) {
		t.Errorf("after the accept: %v", got)
	}
	if tx := st.tx(); tx.DroppedBeforeAnswer != 2 || tx.DroppedGated != 2 || tx.CameraUpgradeSent != 1 {
		t.Errorf("tx %+v", tx)
	}
}

// The phone declines our 11 (its 5 or 8; not seen on the test server, whose phone accepts by
// itself): meowcaller closes our sender, the frames are dropped as in a voice call
// (one line), and no 11 goes out again until our camera went off and on. Our 6 while
// the 11 waits is the only way back (meowcaller cannot send 8); it goes out after it.
func TestSendUpgradeDeclined(t *testing.T) {
	for _, raw := range []int{5, 8} {
		st := newSendTest(t, false)
		st.open()
		st.frames(2)
		st.f.peer(raw)
		st.frames(3)
		if got := st.stanzas(); !slices.Equal(got, []string{"start video"}) {
			t.Errorf("%d: stanzas %v", raw, got)
		}
		st.cam.sink.SetVideoActive(false)
		st.cam.sink.SetVideoActive(true)
		st.frames(2)
		if got, want := st.stanzas(), []string{"start video", "start video"}; !slices.Equal(got, want) || len(st.f.sent()) != 0 {
			t.Errorf("%d: after off and on: %v, want %v; packetized %s", raw, got, want, st.keys(0))
		}
		tx := st.tx()
		if tx.CameraUpgradeSent != 2 || tx.CameraUpgradeDeclined != 1 || tx.DroppedVoice != 3 || tx.CameraOff != 0 {
			t.Errorf("%d: tx %+v", raw, tx)
		}
		l := st.logs.String()
		if strings.Count(l, "the contact declined our switch to video") != 1 ||
			strings.Count(l, "our camera is on in a voice call: not sent") != 1 {
			t.Errorf("%d: log:\n%s", raw, l)
		}
	}

	st := newSendTest(t, false)
	st.open()
	st.frames(2)
	st.cam.sink.SetVideoActive(false)
	st.settle()
	st.frames(2)
	if got, want := st.stanzas(), []string{"start video", "stop video"}; !slices.Equal(got, want) || len(st.f.sent()) != 0 {
		t.Errorf("off while our 11 waits: %v, want %v; packetized %s", got, want, st.keys(0))
	}
	if tx := st.tx(); tx.CameraOff != 1 || tx.DroppedOff != 2 {
		t.Errorf("tx %+v", tx)
	}
}

// Our camera goes off while our 11 waits, and the phone accepts it by itself after our
// 6 (block 1d: its 4 ~0.6 s after the 11): the call is video for us. Latched at the 4,
// meowcaller's 1 gets our 6 again; on again, our 1, never a second 11. An off and an on
// inside that window send no second 11 either (an 11 into a call the phone made video is
// untested): the frames stay gated until the phone's 4, and then our 1 goes out behind
// the 6, also when the 4 overtakes a 6 that is still queued.
func TestSendUpgradeAfterOff(t *testing.T) {
	st := newSendTest(t, false)
	st.open()
	st.frames(2)
	st.cam.sink.SetVideoActive(false)
	st.settle()
	st.f.peer4()
	st.settle()
	st.cam.sink.SetVideoActive(true)
	st.frames(4)
	want := []string{"start video", "stop video", "their 4: meowcaller's 1", "stop video", "video enabled true"}
	if got := st.stanzas(); !slices.Equal(got, want) {
		t.Errorf("off, the 4, on: %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IPP" {
		t.Errorf("packetized %s, want IPP", got)
	}
	if tx := st.tx(); tx.CameraUpgradeSent != 1 || tx.CameraUpgradeAccepted != 1 || tx.CameraOn != 1 || tx.CameraOff != 2 {
		t.Errorf("tx %+v", tx)
	}
	if !strings.Contains(st.logs.String(), `"why":"phone_4"`) {
		t.Errorf("no phone_4 off:\n%s", st.logs)
	}

	// Off and on before the phone's 4, which comes while our 6 is still queued.
	st = newSendTest(t, false)
	st.open()
	st.frames(2)
	block := make(chan struct{})
	st.f.stopBlock = block
	frame := func() { // no settle: the 6 is held
		st.cam.frame(st.rtp)
		st.rtp += 4500
		st.clk.Advance(50 * time.Millisecond)
	}
	st.cam.sink.SetVideoActive(false)
	st.cam.sink.SetVideoActive(true)
	frame()
	frame()
	st.f.peer4()
	frame() // queues our 1 behind the 6
	close(block)
	st.settle()
	st.frames(3)
	want = []string{"start video", "their 4: meowcaller's 1", "stop video", "video enabled true"}
	if got := st.stanzas(); !slices.Equal(got, want) {
		t.Errorf("off and on, then the 4: %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IPP" {
		t.Errorf("packetized %s, want IPP", got)
	}
	if tx := st.tx(); tx.CameraUpgradeSent != 1 || tx.CameraUpgradeAccepted != 1 || tx.CameraOn != 1 || tx.DroppedGated != 5 {
		t.Errorf("tx %+v", tx)
	}
}

// Our 11 fails (whatsmeow's connection is down): as a failed 1, frames retry it every
// keyframeRetry, and the call logs one Error.
func TestSendUpgradeFails(t *testing.T) {
	st := newSendTest(t, false)
	st.open()
	st.f.mu.Lock()
	st.f.startErr = errors.New("not connected")
	st.f.mu.Unlock()
	st.frames(20) // 1 s: an 11 at the first frame, then one per 550 ms
	if n := strings.Count(strings.Join(st.stanzas(), ","), "start video"); n != 2 {
		t.Errorf("%d attempts in 1 s, want 2", n)
	}
	st.f.mu.Lock()
	st.f.startErr = nil
	st.f.mu.Unlock()
	st.frames(12)
	if n := strings.Count(strings.Join(st.stanzas(), ","), "start video"); n != 3 {
		t.Errorf("%d attempts, want 3", n)
	}
	if n := strings.Count(st.logs.String(), "announcing our camera failed"); n != 1 {
		t.Errorf("%d failure lines, want 1", n)
	}
	if tx := st.tx(); tx.CameraUpgradeSent != 1 || tx.DroppedGated != 32 {
		t.Errorf("tx %+v", tx)
	}
}

// A call that takes no video (RefuseVideo) sends no frame; an unsolicited 4 of the phone
// gets our 0, not 6 (B7: the phone turns the call to voice).
func TestSendRefused(t *testing.T) {
	st := newSendTest(t, true)
	st.l.RefuseVideo()
	st.open()
	st.frames(3)
	if got := st.stanzas(); !slices.Equal(got, []string{"video enabled false"}) || len(st.f.sent()) != 0 {
		t.Errorf("stanzas %v, packetized %s", got, st.keys(0))
	}
	if tx := st.tx(); tx.DroppedVoice != 3 {
		t.Errorf("tx %+v", tx)
	}

	// A voice call that takes no video (D21's voice): no 11 either.
	st = newSendTest(t, false)
	st.l.RefuseVideo()
	st.open()
	st.frames(3)
	if got := st.stanzas(); len(got) != 0 || len(st.f.sent()) != 0 {
		t.Errorf("voice call: stanzas %v, packetized %s", got, st.keys(0))
	}
	if tx := st.tx(); tx.DroppedVoice != 3 || tx.CameraUpgradeSent != 0 {
		t.Errorf("tx %+v", tx)
	}

	st = newSendTest(t, false)
	st.l.RefuseVideo()
	st.open()
	st.f.peer4()
	st.settle()
	if got, want := st.stanzas(), []string{"their 4: meowcaller's 1", "video enabled false"}; !slices.Equal(got, want) {
		t.Errorf("4 in a refused call: %v, want %v", got, want)
	}
}

// D27 through meowcaller's clock: the first frame and the one after a 2 s pause get the
// nominal step, so RTP steps stay 50 ms; a 1-tick step (a layer switch) the floor.
func TestSendDurations(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	st.frames(3)
	st.rtp += 2 * media.VideoClockRate
	st.clk.Advance(2 * time.Second)
	st.frames(2)
	st.rtp -= 4500 - 1
	st.frames(2)
	var got []time.Duration
	for _, p := range st.f.sent() {
		got = append(got, p.d)
	}
	ms := 50 * time.Millisecond
	if want := []time.Duration{ms, ms, ms, ms, ms, minStep, ms}; !slices.Equal(got, want) {
		t.Errorf("durations %v, want %v", got, want)
	}
}

func TestDuration(t *testing.T) {
	for _, c := range []struct {
		ticks uint32
		want  time.Duration
	}{
		{4500, 50 * time.Millisecond}, {3000, time.Second / 30}, {1500, minStep}, {1, minStep}, {0, minStep},
		{18000, maxStep}, {18001, nominalStep}, {2 * 90000, nominalStep}, {^uint32(0), nominalStep},
	} {
		if got := duration(c.ticks); got != c.want {
			t.Errorf("duration(%d) = %s, want %s", c.ticks, got, c.want)
		}
	}
}

// The writer: a goroutine only while frames wait; a full queue drops the frame and the
// Leg asks for an IDR, which the P frames after it need.
func TestSendQueue(t *testing.T) {
	st := newSendTest(t, true)
	st.open()
	block := make(chan struct{})
	st.f.block = block
	st.cam.frame(0) // the IDR, taken by the writer, which waits
	for deadline := time.Now().Add(5 * time.Second); st.l.out.len() > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the writer did not take the frame")
		}
	}
	for i := range sendQueue + 1 {
		st.cam.frame(uint32(4500 * (i + 1)))
	}
	close(block)
	st.settle()
	st.frames(1)
	if got := st.keys(0); got != "I"+strings.Repeat("P", sendQueue)+"I" {
		t.Errorf("packetized %s", got)
	}
	if tx := st.tx(); tx.DroppedQueue != 1 || tx.OwnRequests != 1 {
		t.Errorf("tx %+v", tx)
	}
	if st.l.out.busy() {
		t.Error("the writer runs with nothing to send")
	}
}

// Legs that ring with the camera on keep no goroutine and no timer.
func TestSendUnansweredIdle(t *testing.T) {
	before := runtime.NumGoroutine()
	aus := mainClip(t)
	legs := make([]*Leg, 50)
	for i := range legs {
		legs[i], _ = newFakeCallLeg(&fakeCall{video: true}, zerolog.Nop())
		legs[i].mediaReady(time.Now())
		sink := legs[i].VideoIn(func() {})
		for j := range 3 {
			sink.WriteVideo(media.VideoFrame{AU: aus[j]})
		}
	}
	if n := runtime.NumGoroutine() - before; n > 5 {
		t.Errorf("%d goroutines for %d ringing legs", n, len(legs))
	}
	for _, l := range legs {
		if l.idle != nil {
			t.Fatal("a ringing leg holds a timer")
		}
	}
}

// D30's rows that the scenarios above do not reach, on the sender alone.
func TestSenderRows(t *testing.T) {
	t0 := time.Unix(1000, 0)
	open := func() *sender {
		s := &sender{idle: sendIdle, video: true}
		s.mediaReady(true)
		s.answer()
		s.frame(t0, true, 0, false)
		return s
	}

	// The phone's 4 with our camera on: meowcaller's 1 changes nothing.
	s := open()
	if st := s.peerState(t0, 4); st != (step{}) || s.announced != announcedOn {
		t.Errorf("4 while on: %+v, %d", st, s.announced)
	}
	// The phone's 4 while announced off with a live camera in a video call: taken, and
	// the IDR wait meowcaller's keyframe callback began (before the 4) is measured.
	s = open()
	s.announced = announcedOff
	s.peerKeyframe(t0, true)
	if st := s.peerState(t0, 4); st.stanza != noStanza || s.announced != announcedOn {
		t.Errorf("4 while off and live: %+v, %d", st, s.announced)
	}
	if s.frame(t0.Add(300*time.Millisecond), true, 0, false); s.st.MaxKeyframeWait != 300*time.Millisecond {
		t.Errorf("wait after the 4: %s", s.st.MaxKeyframeWait)
	}
	// A key frame a phone asked for: the frames before it still go out, but for a wait of
	// our own (D85).
	s = open()
	for _, held := range []bool{false, true, false} {
		waits := held || s.needIDR
		if st := s.peerKeyframe(t0, held); !st.request {
			t.Error("the source was not asked")
		}
		if st := s.frame(t0, false, 0, false); st.hand == waits {
			t.Errorf("asked, held %v: the next frame is handed: %v", held, st.hand)
		}
	}
	// SetVideoActive(true) without a latch changes nothing; with one only clears it.
	s = open()
	if st := s.setActive(true); st != (step{}) || s.latch {
		t.Errorf("true: %+v", st)
	}
	// The idle timer with a frame inside idle: nothing.
	s = open()
	if st := s.idleFired(t0.Add(sendIdle - time.Millisecond)); st != (step{}) {
		t.Errorf("idle with a recent frame: %+v", st)
	}
	// A failed 1: announced off, a frame keyframeRetry later tries again, and only the
	// first failure is logged.
	s = open()
	s.setActive(false)
	s.setActive(true)
	if st := s.frame(t0, false, 0, false); st.stanza != stanzaOn {
		t.Fatalf("turn-on: %+v", st)
	}
	failed := errors.New("not connected")
	if st, logErr := s.sent(t0, stanzaOn, failed); st != (step{}) || !logErr || s.announced != announcedOff {
		t.Errorf("failed 1: %+v, log %v, %d", st, logErr, s.announced)
	}
	if st := s.frame(t0.Add(keyframeRetry-time.Millisecond), false, 0, false); st.stanza != noStanza {
		t.Errorf("a retry inside keyframeRetry: %+v", st)
	}
	t1 := t0.Add(keyframeRetry)
	if st := s.frame(t1, false, 0, false); st.stanza != stanzaOn {
		t.Errorf("after a failed 1: %+v", st)
	}
	if _, logErr := s.sent(t1, stanzaOn, failed); logErr {
		t.Error("the second failure is logged")
	}
	// An off queued behind our 1: the 1's return changes nothing.
	s.frame(t1.Add(keyframeRetry), false, 0, false)
	s.setActive(false)
	if st, _ := s.sent(t0, stanzaOn, nil); st != (step{}) || s.announced != announcedOff {
		t.Errorf("1 returned after an off: %+v, %d", st, s.announced)
	}
	// Our camera off while our 1 is on its way: 6 after it.
	s = open()
	s.announced = turningOn
	if st := s.setActive(false); st.stanza != stanzaOff || !st.stop {
		t.Errorf("off while turning on: %+v", st)
	}

	// D31 in a voice call.
	voice := func() *sender {
		s := &sender{idle: sendIdle}
		s.mediaReady(false)
		s.answer()
		if st := s.frame(t0, true, 0, false); st.stanza != stanzaUpgrade || st.hand || !s.asked {
			t.Fatalf("voice call, first frame: %+v, %d", st, s.announced)
		}
		return s
	}
	// The phone's 4 before our 11 returned: its return changes nothing but the count.
	s = voice()
	s.peerState(t0, 4)
	if st, logErr := s.sent(t0, stanzaUpgrade, nil); st != (step{}) || logErr || s.announced != announcedOn ||
		s.st.CameraUpgradeSent != 1 {
		t.Errorf("11 returned after the 4: %+v, %d, %+v", st, s.announced, s.st)
	}
	// Glare: the phone's own 11 while ours waits. Our AcceptVideo makes the call video,
	// but meowcaller keeps our sender gated (AcceptVideo sends no 6: our camera is on for
	// it), so frames stay gated until the phone's 1.
	s = voice()
	s.peerState(t0, 11)
	if st := s.frame(t0, false, 0, false); st.stanza != noStanza || !s.peerUpgrade {
		t.Errorf("glare, before the accept: %+v", st)
	}
	if st := s.accepted(t0); st != (step{}) || !s.video || !s.asked || s.peerUpgrade {
		t.Errorf("glare, accepted: %+v, %+v", st, s)
	}
	if st := s.frame(t0, false, 0, false); st.hand || st.stanza != noStanza {
		t.Errorf("glare, after the accept: %+v", st)
	}
	s.peerKeyframe(t0, true)
	if st := s.peerState(t0, 1); s.announced != announcedOn || !st.arm || s.st.CameraUpgradeAccepted != 1 {
		t.Errorf("glare, the phone's 1: %+v, %d", st, s.announced)
	}
	if st := s.frame(t0, true, 0, false); !st.hand {
		t.Errorf("glare, the IDR after the 1: %+v", st)
	}
	// The phone's 1 to our 11 after our 6: the call is video, our camera stays off
	// (meowcaller opened nothing), no stanza.
	s = voice()
	s.setActive(false)
	if st := s.peerState(t0, 1); st.stanza != noStanza || !s.video || s.asked || s.announced != announcedOff ||
		s.st.CameraUpgradeAccepted != 1 {
		t.Errorf("the phone's 1 after our 6: %+v, %+v", st, s)
	}
	// The phone cancels its own switch (its 5 or 8): meowcaller drops it, and so does
	// the Leg; the next frame sends our 11.
	for _, raw := range []int{5, 8} {
		s = &sender{idle: sendIdle}
		s.mediaReady(false)
		s.answer()
		s.peerState(t0, 11)
		if st := s.peerState(t0, raw); st != (step{}) || s.peerUpgrade || s.noUpgrade {
			t.Errorf("the phone's 11, then its %d: %+v, %+v", raw, st, s)
		}
		if st := s.frame(t0, false, 0, false); st.stanza != stanzaUpgrade {
			t.Errorf("after the phone's %d: %+v", raw, st)
		}
	}
	// The phone's 1 or 5 while no 11 of ours waits: nothing.
	s = &sender{idle: sendIdle}
	s.mediaReady(false)
	s.answer()
	for _, raw := range []int{1, 5, 8} {
		if st := s.peerState(t0, raw); st != (step{}) || s.video || s.noUpgrade {
			t.Errorf("the phone's %d, no 11 waiting: %+v", raw, st)
		}
	}
	// The phone's 0: no 11 until the latch was set; a latch resets it.
	s.peerState(t0, 0)
	if st := s.frame(t0, false, 0, false); st.stanza != noStanza || st.info == "" {
		t.Errorf("after the phone's 0: %+v", st)
	}
	s.setActive(false)
	s.setActive(true)
	if st := s.frame(t0, false, 0, false); st.stanza != stanzaUpgrade {
		t.Errorf("after the latch: %+v", st)
	}
}
