package main

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

func TestControlSteps(t *testing.T) {
	s := time.Second
	for _, c := range []struct {
		start, toggle, until time.Duration
		want                 []controlStep
	}{
		{0, 0, 90 * s, nil},
		{10 * s, 0, 90 * s, []controlStep{{10 * s, actSwitch}}},
		{0, 10 * s, 45 * s, []controlStep{{10 * s, actOff}, {20 * s, actOn}, {30 * s, actOff}, {40 * s, actOn}}},
		// Together: one 6, toggle after the 11, and nothing more (block 1d).
		{10 * s, 20 * s, 240 * s, []controlStep{{10 * s, actSwitch}, {30 * s, actOff}}},
	} {
		if got := controlSteps(c.start, c.toggle, c.until); !slices.Equal(got, c.want) {
			t.Errorf("controlSteps(%s, %s, %s) = %v, want %v", c.start, c.toggle, c.until, got, c.want)
		}
	}
}

func TestWATestControlUsage(t *testing.T) {
	for _, args := range [][]string{
		{"-from", "+491731234567", "-start-video", "10s"},   // without -video
		{"-from", "+491731234567", "-camera-toggle", "10s"}, // without -video
		{"-from", "+491731234567", "-video", "-start-video", "-1s"},
		{"-from", "+491731234567", "-video", "-camera-toggle", "-1s"},
		{"-from", "+491731234567", "-video", "-play-video", "none", "-camera-toggle", "10s"},
		{"-from", "+491731234567", "-video", "-play-video", "none", "-start-video", "10s"},
		{"-dial", "+491731234567", "-video", "-start-video", "10s"},
	} {
		if code := runWATest(args); code != 2 {
			t.Errorf("wa-test %q exited %d, want 2", args, code)
		}
	}
	s := time.Second
	for _, c := range []struct {
		start, toggle time.Duration
		dial          bool
		play          string
		want          string // the refusal; "" = accepted
	}{
		{10 * s, 0, false, "", ""},
		{0, 10 * s, true, "", ""},
		{10 * s, 20 * s, false, "", ""},
		{0, 0, true, "none", ""},
		{-s, 0, false, "", "must not be negative"},
		{0, -s, false, "", "must not be negative"},
		{0, 10 * s, false, "none", "need a clip"},
		{10 * s, 0, false, "none", "need a clip"},
		{10 * s, 0, true, "", "does not apply to -dial"},
	} {
		err := checkControlFlags(c.start, c.toggle, c.dial, c.play)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("checkControlFlags(%s, %s, dial %v, %q) = %v, want %q", c.start, c.toggle, c.dial, c.play, err, c.want)
		}
	}
}

// -camera-toggle alone, on a video call, through the leg's VideoIn: our camera off
// (SetVideoActive(false)) and the clip paused, then on (SetVideoActive(true)) before the
// clip goes on at its IDR. The leg turns them into its 6 and its 1 (pkg/wa).
func TestVideoProbeCameraToggle(t *testing.T) {
	p, leg := attachTestProbe(t, "", true)
	var logs bytes.Buffer
	p.log = zerolog.New(&logs)
	p.toggle = 10 * time.Second
	next, n := 0, 0
	tick := func(k int) {
		for range k {
			next = p.step(next, n)
			n++
		}
	}
	t0 := time.Unix(1000, 0)
	tick(5)
	if !p.act(actOff, true, t0) {
		t.Fatal("off stopped the probe on a video call")
	}
	tick(10) // nothing goes out while our camera is off
	leg.request()
	p.act(actOn, false, t0.Add(p.toggle))
	tick(3)

	if want := []bool{false, true}; !slices.Equal(leg.active, want) {
		t.Errorf("camera states %v, want %v", leg.active, want)
	}
	if want := []int{0, 1, 2, 3, 4, 0, 1, 2}; !slices.Equal(leg.sent, want) {
		t.Errorf("sent %v, want %v", leg.sent, want)
	}
	if p.cam.offs != 1 || p.cam.ons != 1 {
		t.Errorf("camera %+v", p.cam)
	}
	for _, line := range []string{"-camera-toggle: our camera off", "-camera-toggle: our camera on"} {
		if !strings.Contains(logs.String(), line) {
			t.Errorf("no %s in the log:\n%s", line, logs.String())
		}
	}

	p.add(media.VideoRxStats{}, media.VideoTxStats{CameraOff: 1, CameraOn: 1})
	v := p.verdict(t0, t0.Add(30*time.Second))
	if c := find(v, "camera toggles"); !c.Info ||
		c.What != "every 10s: 1 off, 1 on; the leg announced our camera off 1 times (6), on 1 times (1)" {
		t.Errorf("verdict: %+v", c)
	}
	if slices.ContainsFunc(v, func(c probe.Check) bool { return c.Name == "our switch to video (state 11)" }) {
		t.Error("verdict has a switch line without -start-video")
	}
}

// -camera-toggle while our camera is not on (a voice call) does nothing.
func TestVideoProbeCameraToggleVoice(t *testing.T) {
	p, leg := attachTestProbe(t, "", false)
	p.toggle = 10 * time.Second
	if p.act(actOff, true, time.Unix(1000, 0)) || len(leg.active) != 0 || p.paused.Load() {
		t.Errorf("voice call: went on, camera states %v, paused %v", leg.active, p.paused.Load())
	}
	if c := find(p.verdict(time.Unix(1000, 0), time.Unix(1030, 0)), "camera toggles"); !strings.Contains(c.What, "our camera is not on") {
		t.Errorf("verdict: %+v", c)
	}
}

// -start-video on a voice call: our camera comes on at its time, and the clip goes into
// the leg's sink, which sends the 11 at the first frame and drops the frames until the
// phone answers (pkg/wa). The leg's first request after it is meowcaller opening our
// video: the clip starts again at its IDR. The phone's states are summed up from the
// first full second after our camera came on.
func TestVideoProbeStartVideo(t *testing.T) {
	p, leg := attachTestProbe(t, "", false)
	var logs bytes.Buffer
	p.log = zerolog.New(&logs)
	p.startVideo = 10 * time.Second
	t0 := time.Unix(1000, 0)
	now, next, n := t0, 0, 0
	tick := func(k int) {
		for range k {
			now = now.Add(p.period)
			next = p.step(next, n)
			n++
		}
	}
	tick(3) // a voice call: our camera is off
	// Before our camera came on: a second's states and a keyframe request count for nothing.
	p.followSwitch(now.Add(-300*time.Millisecond), media.VideoRxStats{States: 1, LastRaw: 1})
	p.gateOpened(now)
	if !p.act(actSwitch, true, now) {
		t.Fatal("-start-video stopped the probe")
	}
	at := now
	tick(4) // into the sink: the leg's 11, then its gated drops
	// The interval our camera came on in: its state may have come before it.
	p.followSwitch(at.Add(500*time.Millisecond), media.VideoRxStats{States: 1, LastRaw: 6})
	p.SetVideoActive(true) // the phone's 4, passed on by the leg
	// meowcaller's keyframe request after the phone's 4, through the leg (wanted, here at
	// a set time): our video opens.
	p.keyframe.Store(true)
	p.gateOpened(at.Add(1200 * time.Millisecond))
	tick(2)
	p.followSwitch(at.Add(1500*time.Millisecond), media.VideoRxStats{States: 2, LastRaw: 4})
	p.followSwitch(at.Add(2500*time.Millisecond), media.VideoRxStats{States: 1, LastRaw: 4})
	p.gateOpened(at.Add(3 * time.Second)) // a later request opens nothing
	tick(2)

	if want := []int{0, 1, 2, 3, 0, 1, 2, 3}; !slices.Equal(leg.sent, want) {
		t.Errorf("sent %v, want %v", leg.sent, want)
	}
	if len(leg.active) != 0 {
		t.Errorf("camera states %v: -start-video sets none", leg.active)
	}
	l := logs.String()
	if strings.Count(l, "-start-video: our camera on in a voice call") != 1 ||
		strings.Count(l, "the phone sent video states after our switch request") != 1 ||
		!strings.Contains(l, `"last_raw":4`) || strings.Count(l, "meowcaller opened our video after our switch request") != 1 {
		t.Errorf("log:\n%s", l)
	}
	p.add(media.VideoRxStats{}, media.VideoTxStats{CameraUpgradeSent: 1, CameraUpgradeAccepted: 1})
	if c := find(p.verdict(t0, now), "our switch to video (state 11)"); c.What != "the leg sent 1, the phone accepted 1, "+
		"declined 0; meowcaller opened our video 1.2 s after our camera came on; the phone's states after it: 3, the first "+
		"second with any ended 1.5 s after it, its last state raw 4 (each state: whatsapp peer video state)" {
		t.Errorf("verdict: %+v", c)
	}

	// The phone never answers: the leg drops everything, and the outbound line fails, as
	// in run's verdict; a declined 11 is INFO.
	p, _ = attachTestProbe(t, "", false)
	p.startVideo = 10 * time.Second
	now, next, n = t0, 0, 0
	p.act(actSwitch, true, now)
	tick(20)
	p.add(media.VideoRxStats{}, media.VideoTxStats{Frames: 20, DroppedGated: 20, CameraUpgradeSent: 1})
	v := p.verdict(t0, now.Add(30*time.Second))
	if c := find(v, "outbound video taken by meowcaller"); c.Info || c.Pass ||
		c.What != "none of 20 frames written: dropped: 20 our camera turning on" {
		t.Errorf("verdict: %+v", c)
	}
	if c := find(v, "our switch to video (state 11)"); c.What != "the leg sent 1, the phone accepted 0, declined 0; "+
		"meowcaller never opened our video (no 4 or 1 from the phone); no video state from the phone after it" {
		t.Errorf("verdict: %+v", c)
	}
	p.add(media.VideoRxStats{}, media.VideoTxStats{CameraUpgradeDeclined: 1})
	if c := find(p.verdict(t0, now.Add(30*time.Second)), "outbound video taken by meowcaller"); !c.Info ||
		!strings.Contains(c.What, "a voice call for us") {
		t.Errorf("declined: %+v", c)
	}

	// On a video call our camera is on already: no switch, and with -camera-toggle
	// nothing after it either.
	p, leg = attachTestProbe(t, "", true)
	p.startVideo, p.toggle = 10*time.Second, 20*time.Second
	p.control(context.Background(), closed(), controlSteps(time.Millisecond, time.Millisecond, time.Minute))
	if len(leg.active) != 0 || !p.cam.switchAt.IsZero() || p.switching.Load() {
		t.Errorf("video call: camera states %v, camera %+v", leg.active, p.cam)
	}
	if c := find(p.verdict(t0, t0.Add(30*time.Second)), "our switch to video (state 11)"); c.What !=
		"not sent: the call is already video: no switch request (state 11) sent" {
		t.Errorf("verdict: %+v", c)
	}
}

// -start-video with -camera-toggle: our camera on, then off once toggle later through
// the sink (the leg's 6), and nothing more; after it the clip stops. control runs the
// steps at their times after the media start.
func TestVideoProbeStartVideoAndToggle(t *testing.T) {
	p, leg := attachTestProbe(t, "", false)
	p.startVideo, p.toggle = 20*time.Millisecond, 30*time.Millisecond
	ready := make(chan struct{})
	done := make(chan time.Duration)
	var onAt time.Duration
	go func() {
		<-time.After(10 * time.Millisecond)
		close(ready)
	}()
	start := time.Now()
	go func() {
		p.control(context.Background(), ready, controlSteps(p.startVideo, p.toggle, time.Minute))
		done <- time.Since(start)
	}()
	took := <-done
	if p.mu.Lock(); !p.cam.switchAt.IsZero() {
		onAt = p.cam.switchAt.Sub(start)
	}
	p.mu.Unlock()
	if want := []bool{false}; !slices.Equal(leg.active, want) {
		t.Errorf("camera states %v, want %v", leg.active, want)
	}
	if onAt < 30*time.Millisecond || took < 60*time.Millisecond {
		t.Errorf("our camera on %s and off %s after the start, want ≥ 30 ms and ≥ 60 ms (ready, then 20 + 30 ms)", onAt, took)
	}
	if !p.paused.Load() || !p.on.Load() || p.cam.offs != 1 || p.cam.ons != 0 {
		t.Errorf("paused %v, on %v, camera %+v", p.paused.Load(), p.on.Load(), p.cam)
	}
	if next := p.step(3, 0); next != 0 || len(leg.sent) != 0 {
		t.Errorf("sent %v after the off", leg.sent)
	}
	p.add(media.VideoRxStats{}, media.VideoTxStats{CameraOff: 1, CameraUpgradeSent: 1, CameraUpgradeAccepted: 1})
	v := p.verdict(start, time.Now())
	if c := find(v, "camera toggles"); c.What != "30ms after our camera came on: 1 off; the leg announced our camera off 1 times (6)" {
		t.Errorf("verdict: %+v", c)
	}

	// The call ending first stops it, also when a step is due at the same time (select
	// would pick either).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, at := range []time.Duration{time.Hour, 0} {
		for range 50 {
			p, leg = attachTestProbe(t, "", true)
			p.control(ctx, closed(), []controlStep{{at, actOff}})
			if len(leg.active) != 0 {
				t.Fatalf("after the end (step at %s): camera states %v", at, leg.active)
			}
		}
	}
}

// controlCtx ends at the deadline, when the call ends, on Ctrl+C and with its parent.
func TestControlCtx(t *testing.T) {
	far := time.Now().Add(time.Hour)
	bg := context.Background()
	stop, interrupt := context.WithCancel(bg)
	done := make(chan struct{})
	parent, cancelParent := context.WithCancel(bg)
	for name, c := range map[string]struct {
		end      func()
		stop     context.Context
		done     chan struct{}
		parent   context.Context
		deadline time.Time
	}{
		"deadline":  {func() {}, bg, nil, bg, time.Now().Add(10 * time.Millisecond)},
		"call ends": {func() { close(done) }, bg, done, bg, far},
		"Ctrl+C":    {interrupt, stop, nil, bg, far},
		"parent":    {cancelParent, bg, nil, parent, far},
	} {
		ctx, cancel := controlCtx(c.parent, c.stop, c.done, c.deadline)
		c.end()
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Errorf("%s: the context did not end", name)
		}
		cancel()
	}
	ctx, cancel := controlCtx(bg, bg, nil, far)
	if ctx.Err() != nil {
		t.Error("ended early")
	}
	cancel()
}

func closed() <-chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}
