package wa

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// media.KeyFrame is our own NAL scan (pkg/media imports no meowcaller); it must agree
// with meowcaller's, which decides what it withholds after a loss. On the Main clip only:
// cmd/ is not synced into the fork, so cmd's TestTestVideoClip checks wa-test's clip.
func TestKeyFrameMatchesMeowcaller(t *testing.T) {
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) == 0 {
		t.Fatal("no access units")
	}
	for i, au := range aus {
		if got, want := media.KeyFrame(au), rtp.AUHasIDR(au); got != want {
			t.Errorf("access unit %d: KeyFrame %v, meowcaller %v", i, got, want)
		}
		if got, want := len(media.NALTypes(au)), len(rtp.SplitAnnexB(au)); got != want {
			t.Errorf("access unit %d: %d NAL units, meowcaller %d", i, got, want)
		}
	}
}

// videoSink records what the Leg passes on, in order.
type videoSink struct {
	mu     sync.Mutex
	events []string // "frame", "key frame", "on", "off"
	frames []media.VideoFrame
}

func (s *videoSink) WriteVideo(f media.VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if media.KeyFrame(f.AU) {
		s.events = append(s.events, "key frame")
	} else {
		s.events = append(s.events, "frame")
	}
	s.frames = append(s.frames, f)
}

func (s *videoSink) SetVideoActive(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, map[bool]string{true: "on", false: "off"}[on])
}

func (s *videoSink) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// turned are the frames' orientations.
func (s *videoSink) turned() (got []int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.frames {
		got = append(got, f.Orientation)
	}
	return got
}

// mainClip is the WhatsApp-shaped test clip's access units: IDRs at 0 and 60.
func mainClip(t *testing.T) [][]byte {
	t.Helper()
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	return media.SplitAccessUnits(data)
}

// The peer's frames are counted by media.KeyFrame and passed on with the RTP time and
// the Leg's best orientation: the per-packet value, else the last stanza's, else -1.
func TestLegVideoFrames(t *testing.T) {
	var logs bytes.Buffer
	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.New(&logs))
	aus := mainClip(t)
	at := time.Unix(1000, 0)
	frame := func(i, rtpOrientation int, after time.Duration) {
		at = at.Add(after)
		l.videoFrame(at, meowcaller.ParticipantVideoFrame{AccessUnit: aus[i], RTPTimestamp: uint32(6000 * i),
			Orientation: rtpOrientation, SSRC: 7})
	}

	frame(0, -1, 0) // before SendVideoTo: dropped, but counted
	sink := &videoSink{}
	l.SendVideoTo(sink)
	frame(1, -1, 66*time.Millisecond)
	l.videoState(meowcaller.VideoState{Active: true, Orientation: 1, Raw: 1})
	frame(2, -1, 300*time.Millisecond)
	frame(3, 2, 66*time.Millisecond)
	frame(4, 2, 66*time.Millisecond)

	s, _ := l.VideoStats()
	first := time.Unix(1000, 0)
	size := len(aus[0]) + len(aus[1]) + len(aus[2]) + len(aus[3]) + len(aus[4])
	if s.Frames != 5 || s.Bytes != size || s.KeyFrames != 1 || s.MaxGap != 300*time.Millisecond ||
		!s.First.Equal(first) || !s.FirstKey.Equal(first) || !s.Last.Equal(at) || s.States != 1 || s.LastRaw != 1 ||
		s.RTPOrientation != 2 || s.StanzaOrientation != 1 || s.Orientation != 2 || s.CameraOff {
		t.Errorf("stats %+v", s)
	}
	var orientations []int
	for i, f := range sink.frames { // frames 1-4 of the clip
		orientations = append(orientations, f.Orientation)
		if !bytes.Equal(f.AU, aus[i+1]) || f.RTPTime != uint32(6000*(i+1)) {
			t.Errorf("sink frame %d: RTP time %d, or not the clip's access unit %d", i, f.RTPTime, i+1)
		}
	}
	if want := []int{-1, 3, 2, 2}; !slices.Equal(orientations, want) {
		t.Errorf("orientations %v, want %v", orientations, want)
	}
	if n := strings.Count(logs.String(), "whatsapp video started"); n != 1 {
		t.Errorf("%d start lines", n)
	}
	if n := strings.Count(logs.String(), "whatsapp video orientation"); n != 2 { // -1 → 3 → 2
		t.Errorf("%d orientation lines:\n%s", n, logs.String())
	}

	// The next take has only what came since; the times and last values are kept.
	frame(5, 2, time.Second)
	s, _ = l.VideoStats()
	if s.Frames != 1 || s.KeyFrames != 0 || s.MaxGap != time.Second || s.States != 0 || !s.First.Equal(first) ||
		!s.FirstKey.Equal(first) || !s.Last.Equal(at) || s.LastRaw != 1 || s.Orientation != 2 || s.StanzaOrientation != 1 {
		t.Errorf("second take %+v", s)
	}
	l.SendVideoTo(nil)
	frame(6, 2, 66*time.Millisecond)
	if len(sink.frames) != 5 { // 1-5
		t.Errorf("%d frames reached the sink after SendVideoTo(nil)", len(sink.frames))
	}
}

// A 1:1 call's picture in the log: each new size with the one before, and every 10 s of
// frames their rate and what we reported; a pause counts for neither line. A group call's
// cameras have no such lines.
func TestLegPictureLines(t *testing.T) {
	key := mainClip(t)[0]                                                                         // 320x212
	big, err := hex.DecodeString("00000001" + "674d4015eca0f05360220000030002000003003c1e2c5b2c") // an SPS: 480x320
	if err != nil {
		t.Fatal(err)
	}
	p := make([]byte, 1250) // at 10 fps 100 kbit/s
	copy(p, []byte{0, 0, 0, 1, 0x41})
	for i := 5; i < len(p); i++ {
		p[i] = 0xff
	}
	var logs bytes.Buffer
	call := &fakeCall{}
	l, _ := newFakeCallLeg(call, zerolog.New(&logs))
	at := time.Unix(1000, 0)
	frame := func(au []byte, after time.Duration) {
		at = at.Add(after)
		l.videoFrame(at, meowcaller.ParticipantVideoFrame{AccessUnit: au, Orientation: 0, SSRC: 7})
	}
	run := func(n int) {
		for range n {
			frame(p, 100*time.Millisecond)
		}
	}
	lines := func() (got []string) {
		defer logs.Reset()
		for line := range strings.Lines(logs.String()) {
			var m struct{ Message string }
			if err := json.Unmarshal([]byte(line), &m); err != nil {
				t.Fatal(err)
			}
			if m.Message == "whatsapp video size" || m.Message == "whatsapp video received" {
				got = append(got, strings.TrimSpace(line))
			}
		}
		return got
	}
	check := func(when string, want ...string) {
		t.Helper()
		if got := lines(); !slices.Equal(got, want) {
			t.Errorf("%s:\n%s\nwant\n%s", when, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}

	frame(key, 0)
	check("first key frame", `{"level":"info","size":"320x212","was":"0x0","message":"whatsapp video size"}`)
	run(99)
	frame(key, 0) // the same size again
	check("before 10 s")
	call.report = &rtp.RtcpReceptionReport{ReceiveRateBps: 612_345, FractionLost: 64}
	run(5)
	if got := lines(); len(got) != 1 || !strings.Contains(got[0], `"reported_kbps":612,"reported_loss":0.25,`) {
		t.Errorf("after 10 s: %v", got)
	}
	call.report = nil

	run(50)
	frame(big, media.CameraIdle) // the counting starts here
	check("new size after a pause", `{"level":"info","size":"480x320","was":"320x212","message":"whatsapp video size"}`)
	run(99)
	check("9.9 s after the pause")
	run(1)
	check("10 s after the pause, no report", `{"level":"info","fps":10,"kbps":100,"message":"whatsapp video received"}`)

	c := newCamera(func(uint32) error { return nil }, zerolog.New(&logs))
	for i := range 20 {
		c.frame(at.Add(time.Duration(i)*time.Second), meowcaller.ParticipantVideoFrame{AccessUnit: key})
	}
	check("a group call's camera")

	l.escalated()
	for range 12 { // two members' cameras of different sizes
		frame(key, time.Second)
		frame(big, time.Second)
	}
	check("after the call turned into a group call")
}

// The raw states (D17): 0 and 6 are off, 1, 3, 4 and 11 on, the others say nothing; the
// state reaches the sink before a frame that follows the stanza.
func TestLegPeerCameraState(t *testing.T) {
	l, _ := newFakeLeg()
	sink := &videoSink{}
	l.SendVideoTo(sink)
	aus := mainClip(t)
	for _, raw := range []int{0, 1, 3, 4, 5, 6, 8, 11} {
		l.videoState(meowcaller.VideoState{Raw: raw})
	}
	if got, want := sink.got(), []string{"off", "on", "on", "on", "off", "on"}; !slices.Equal(got, want) {
		t.Errorf("raw 0 1 3 4 5 6 8 11 → %v, want %v", got, want)
	}
	if s, _ := l.VideoStats(); s.States != 8 || !s.CameraOff || s.LastRaw != 11 {
		t.Errorf("stats %+v", s)
	}
	if s, _ := l.VideoStats(); s.CameraOff {
		t.Error("CameraOff kept across takes")
	}

	// A 6, then the phone switches on again with an 11 and no 1, then its IDR.
	sink = &videoSink{}
	l.SendVideoTo(sink)
	l.videoState(meowcaller.VideoState{Raw: 6})
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[0], Orientation: -1})
	if got, want := sink.got(), []string{"off", "on", "key frame"}; !slices.Equal(got, want) {
		t.Errorf("6, 11, IDR → %v, want %v", got, want)
	}
}

// A stanza without device_orientation (meowcaller reports -1) keeps the last real
// value: a camera-off stanza must not turn an upright phone's 1 into 0, "no turn".
func TestLegStanzaOrientationKept(t *testing.T) {
	l, _ := newFakeLeg()
	sink := &videoSink{}
	l.SendVideoTo(sink)
	aus := mainClip(t)
	l.videoState(meowcaller.VideoState{Active: true, Orientation: 1, Raw: 1})
	l.videoState(meowcaller.VideoState{Orientation: -1, Raw: 0})
	l.videoState(meowcaller.VideoState{Active: true, Orientation: -1, Raw: 1})
	l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[0], Orientation: -1})
	if s, _ := l.VideoStats(); s.StanzaOrientation != 1 || s.Orientation != 3 {
		t.Errorf("stanza orientation %d, best %d, want 1 and 3", s.StanzaOrientation, s.Orientation)
	}
	if o := sink.frames[0].Orientation; o != 3 {
		t.Errorf("frame orientation %d, want 3", o)
	}
}

// waitCalls waits until f has recorded n calls and returns them.
func waitCalls(t *testing.T, f *fakeCall, n int) []string {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); len(f.got()) < n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d calls, have %v", n, f.got())
		}
	}
	return f.got()
}

// Our camera stanzas without a camera written (D30): the media start of a video call
// announces nothing (the call itself says our video is on), an accepted switch only
// AcceptVideo (it sent its own 6 before its 4; M6's second 6 is gone). After RefuseVideo
// (D21's voice): 0 at a video call's media start, also before the answer, and after
// the accepted switch, in order on the stanza goroutine.
func TestLegCameraStanzas(t *testing.T) {
	for _, c := range []struct {
		refuse, video bool
		want          []string
	}{
		{false, true, []string{"accept video"}},
		{false, false, []string{"accept video"}},
		{true, true, []string{"video enabled false", "accept video", "video enabled false"}},
		{true, false, []string{"accept video", "video enabled false"}},
	} {
		l, f := newFakeCallLeg(&fakeCall{video: c.video}, zerolog.Nop())
		if c.refuse {
			l.RefuseVideo()
		}
		ready := time.Unix(1000, 0)
		l.mediaReady(ready)
		l.mediaReady(ready.Add(time.Second)) // once only
		// The switch is queued after the ready stanza, so the two come in this order.
		l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
		waitCalls(t, f, len(c.want))
		time.Sleep(20 * time.Millisecond) // a further stanza would follow at once
		if got := f.got(); !slices.Equal(got, c.want) {
			t.Errorf("refused %v, video call %v: %v, want %v", c.refuse, c.video, got, c.want)
		}
		s, _ := l.VideoStats()
		if s.Upgrades != 1 || s.VideoOn.IsZero() || (c.video && !s.VideoOn.Equal(ready)) || s.VideoCall != c.video {
			t.Errorf("refused %v, video call %v: upgrades %d, video on %v, VideoCall %v", c.refuse, c.video,
				s.Upgrades, s.VideoOn, s.VideoCall)
		}
		if s, _ := l.VideoStats(); s.VideoCall != c.video {
			t.Errorf("refused %v, video call %v: VideoCall not kept", c.refuse, c.video)
		}
		l.finish("test over")
	}
}

// A failed AcceptVideo makes no switch: nothing follows, no switch counted.
func TestLegUpgradeFails(t *testing.T) {
	l, f := newFakeCallLeg(&fakeCall{acceptErr: errors.New("offline")}, zerolog.Nop())
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 3})
	l.videoState(meowcaller.VideoState{Raw: 1})
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	waitCalls(t, f, 2)
	time.Sleep(20 * time.Millisecond) // a camera stanza would follow at once
	if got := f.got(); !slices.Equal(got, []string{"accept video", "accept video"}) {
		t.Errorf("calls %v", got)
	}
	if s, _ := l.VideoStats(); s.Upgrades != 0 || !s.VideoOn.IsZero() {
		t.Errorf("stats %+v", s)
	}
}

// Nothing is sent once the call is over.
func TestLegStanzasStopAtEnd(t *testing.T) {
	l, f := newFakeCallLeg(&fakeCall{video: true}, zerolog.Nop())
	l.finish("hung up by the peer")
	l.mediaReady(time.Now())
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	time.Sleep(20 * time.Millisecond)
	if got := f.got(); len(got) != 0 {
		t.Errorf("sent after the end: %v", got)
	}
}

// The stanza queue runs a goroutine only while it has stanzas to send: a Leg whose call
// never ends (an unanswered call the bridge left, D7, whose terminate never comes) must
// not be kept alive by an idle goroutine.
func TestLegStanzaQueueIdle(t *testing.T) {
	before := runtime.NumGoroutine()
	legs := make([]*Leg, 50)
	for i := range legs {
		legs[i], _ = newFakeLeg()
	}
	if n := runtime.NumGoroutine() - before; n > 5 {
		t.Errorf("%d goroutines for %d idle legs", n, len(legs))
	}
	l, f := newFakeLeg()
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	waitCalls(t, f, 1) // accept video
	for deadline := time.Now().Add(time.Second); l.stanzas.busy(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the stanza goroutine is still running with nothing to send")
		}
	}
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11}) // a new one starts
	waitCalls(t, f, 2)
}

func TestLegRequestKeyframe(t *testing.T) {
	l, f := newFakeLeg()
	l.RequestKeyframe()
	l.RequestKeyframe()
	f.keyframeErr = errors.New("meowcaller: call is not active")
	l.RequestKeyframe() // not passed on: not counted
	if got := f.got(); len(got) != 3 || got[0] != "keyframe" {
		t.Errorf("calls %v", got)
	}
	if s, _ := l.VideoStats(); s.KeyframeRequests != 2 {
		t.Errorf("%d requests counted, want 2", s.KeyframeRequests)
	}
}

// orientation: the RTP value first, then the stanza's converted to the RTP scale, through
// turns (block 1b's values); an RTP value outside 0-3 or an unmeasured stanza value is unknown.
func TestOrientation(t *testing.T) {
	for _, tc := range []struct{ rtp, stanza, want int }{
		{-1, -1, -1}, {0, 4, 0}, {1, -1, 3}, {2, 1, 2}, {3, 2, 1}, {4, 1, -1},
		{-1, 1, 3}, {-1, 2, 0}, {-1, 4, 2}, {-1, 0, -1}, {-1, 3, -1}, {-1, 8, -1},
	} {
		if got := orientation(tc.rtp, tc.stanza); got != tc.want {
			t.Errorf("orientation(%d, %d) = %d, want %d", tc.rtp, tc.stanza, got, tc.want)
		}
	}
}

// What the packets of a frame named lasts for frames that name nothing until the stanzas name
// another orientation; then the stanza's counts. The same one again keeps it, and so does the
// stanza that follows a turn the packets already showed.
func TestOrientationOfThePacketsIsHeld(t *testing.T) {
	l, _ := newFakeLeg()
	c := l.cam
	sink := &videoSink{}
	c.SendVideoTo(sink)
	key := mainClip(t)[0]
	now := time.Unix(1000, 0)
	frame := func(rtp int) {
		now = now.Add(66 * time.Millisecond)
		c.frame(now, meowcaller.ParticipantVideoFrame{AccessUnit: key, Orientation: rtp})
	}
	stanza := func(o int) { c.state(now, meowcaller.VideoState{Active: true, Raw: 1, Orientation: o}) }
	check := func(what string, want ...int) {
		t.Helper()
		if got := sink.turned(); !slices.Equal(got, want) {
			t.Errorf("%s: turned %v, want %v", what, got, want)
		}
		*sink = videoSink{}
	}

	stanza(1)
	for _, rtp := range []int{1, -1, 1, -1} {
		frame(rtp)
	}
	check("some frames name none", 3, 3, 3, 3)

	// A third member joined: the packets name none any more, only the stanzas do.
	now = now.Add(time.Second)
	stanza(1)
	frame(-1)
	for _, o := range []int{2, 1, 4, 1} {
		stanza(o)
		frame(-1)
	}
	check("turned with three connected", 3, 0, 3, 2, 3)

	// The rear camera, upright with two connected, then a third joins.
	frame(3)
	now = now.Add(time.Second)
	stanza(1)
	frame(-1)
	check("rear", 1, 1)

	// A turn shows in the packets first.
	frame(0)
	frame(-1)
	stanza(2)
	frame(-1)
	check("the stanza after the packets", 0, 0, 0)

	c.turn(-1) // another device films
	frame(-1)
	check("another device", -1)
}
