package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The built-in clip (scripts/make-test-video.sh): 2 s at 15 fps, an IDR every 15 frames,
// each with its SPS and PPS; media.KeyFrame agrees with meowcaller's rtp.AUHasIDR.
func TestTestVideoClip(t *testing.T) {
	aus := media.SplitAccessUnits(testVideo)
	if len(aus) != 2*testVideoFPS {
		t.Fatalf("%d access units, want %d", len(aus), 2*testVideoFPS)
	}
	n := 0
	for i, au := range aus {
		types := media.NALTypes(au)
		want := []byte{1} // a slice
		if i%testVideoFPS == 0 {
			want = []byte{7, 8, 5} // SPS, PPS, IDR
		}
		if !bytes.HasPrefix(au, []byte{0, 0, 0, 1}) || !slices.Equal(types, want) {
			t.Errorf("access unit %d: NAL types %v, want %v after a 4-byte start code", i, types, want)
		}
		if media.KeyFrame(au) != rtp.AUHasIDR(au) {
			t.Errorf("access unit %d: KeyFrame %v, meowcaller says %v", i, media.KeyFrame(au), rtp.AUHasIDR(au))
		}
		n += len(types)
	}
	if all := len(media.NALTypes(testVideo)); n != all {
		t.Errorf("%d NAL units in the access units, %d in the clip", n, all)
	}
}

func newTestProbe(t *testing.T, play string) *videoProbe {
	t.Helper()
	dir := t.TempDir()
	read := func(name string) ([]byte, error) { return os.ReadFile(filepath.Join(dir, name)) }
	p, err := newVideoProbe(filepath.Join(dir, "rx.h264"), play, testVideoFPS, read, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.close() })
	return p
}

func TestNewVideoProbePlay(t *testing.T) {
	if p := newTestProbe(t, ""); len(p.clip) != 2*testVideoFPS || p.period != time.Second/testVideoFPS {
		t.Errorf("built-in clip: %d frames every %s", len(p.clip), p.period)
	}
	if p := newTestProbe(t, "none"); p.clip != nil {
		t.Errorf("none: %d frames", len(p.clip))
	}
	dir := t.TempDir()
	aus := media.SplitAccessUnits(testVideo)
	for name, data := range map[string][]byte{
		"empty.h264":   nil,
		"no-idr.h264":  bytes.Join(aus[1:15], nil),
		"missing.h264": nil, // not written
	} {
		if name != "missing.h264" {
			if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := newVideoProbe(filepath.Join(dir, "rx.h264"), filepath.Join(dir, name), 15, os.ReadFile, zerolog.Nop()); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := newVideoProbe(filepath.Join(dir, "rx.h264"), "none", 0, os.ReadFile, zerolog.Nop()); err == nil {
		t.Error("frame rate 0: no error")
	}
}

// fakeProbeLeg is the leg the probe is wired to: it records what is written into its
// VideoIn (clip indexes, found by content, and RTP times) and the camera states.
type fakeProbeLeg struct {
	clip    [][]byte
	rx      media.VideoSink // SendVideoTo's
	request func()          // VideoIn's requestKeyframe
	sent    []int
	rtp     []uint32
	active  []bool
}

func (f *fakeProbeLeg) SendVideoTo(sink media.VideoSink) { f.rx = sink }

func (f *fakeProbeLeg) VideoIn(requestKeyframe func()) media.VideoSink {
	f.request = requestKeyframe
	return f
}

func (f *fakeProbeLeg) WriteVideo(fr media.VideoFrame) {
	for i, c := range f.clip {
		if &c[0] == &fr.AU[0] {
			f.sent = append(f.sent, i)
		}
	}
	f.rtp = append(f.rtp, fr.RTPTime)
}

func (f *fakeProbeLeg) SetVideoActive(on bool) { f.active = append(f.active, on) }

// attachTestProbe is newTestProbe attached to a fake leg; video: a video call.
func attachTestProbe(t *testing.T, play string, video bool) (*videoProbe, *fakeProbeLeg) {
	t.Helper()
	p := newTestProbe(t, play)
	leg := &fakeProbeLeg{clip: p.clip}
	p.attach(leg, video)
	if leg.rx != p || leg.request == nil {
		t.Fatal("attach did not wire the probe")
	}
	return p, leg
}

// The clip goes into the leg's VideoIn once our camera is on: in a voice call from the
// peer's first camera-on, then whatever the peer's camera does. The clip starts again at
// its IDR on the leg's request and after a pause; RTP time is the tick's, at 15 fps.
func TestVideoProbeStep(t *testing.T) {
	p, leg := attachTestProbe(t, "", false)
	next, n := 5, 0
	tick := func() { next = p.step(next, n); n++ }

	tick() // a voice call: our camera is off
	p.SetVideoActive(false)
	tick()
	p.SetVideoActive(true) // the peer's switch to video
	tick()
	tick()
	leg.request() // from the IDR again
	tick()
	for range len(p.clip) - 1 {
		tick()
	}
	tick()                  // wraps around
	p.SetVideoActive(false) // the peer's camera off: ours stays on
	tick()

	want := []int{0, 1, 0}
	for i := 1; i < len(p.clip); i++ {
		want = append(want, i)
	}
	want = append(want, 0, 1)
	if !slices.Equal(leg.sent, want) {
		t.Errorf("sent %v, want %v", leg.sent, want)
	}
	for i, r := range leg.rtp {
		if want := uint32(6000 * (i + 2)); r != want {
			t.Fatalf("frame %d: RTP time %d, want %d", i, r, want)
		}
	}

	p, leg = attachTestProbe(t, "", true) // a video call: on from the start
	p.step(0, 0)
	if !slices.Equal(leg.sent, []int{0}) {
		t.Errorf("video call: sent %v", leg.sent)
	}
}

func TestVideoVerdict(t *testing.T) {
	answered := time.Unix(1000, 0)
	at := func(s float64) time.Time { return answered.Add(time.Duration(s * float64(time.Second))) }
	// The leg's stats of frames every 1/15 s from from to to, an IDR every second.
	feed := func(p *videoProbe, lv *legVideo, from, to float64) {
		for i := 0; at(from + float64(i)/15).Before(at(to)); i++ {
			lv.frame(at(from+float64(i)/15), 2000, i%15 == 0)
		}
		p.add(lv.take(), media.VideoTxStats{})
	}
	// What the leg took of a clip at 15 fps from from to to.
	sendAll := func(p *videoProbe, from, to float64) {
		n := int((to - from) * 15)
		p.tx = media.VideoTxStats{Frames: n, Taken: n, IDRs: n / 15}
	}

	p := newTestProbe(t, "")
	feed(p, newLegVideo(), 0.8, 30)
	sendAll(p, 0.5, 30)
	if v := p.verdict(answered, at(30)); !v.OK() {
		t.Errorf("good video call fails: %+v", v)
	}

	p = newTestProbe(t, "")
	sendAll(p, 0.5, 30)
	v := p.verdict(answered, at(30))
	if v.OK() || find(v, "inbound video frames").Pass || find(v, "inbound keyframe").Pass {
		t.Errorf("no inbound video passes: %+v", v)
	}

	p = newTestProbe(t, "")
	lv := newLegVideo()
	feed(p, lv, 0.8, 10)
	feed(p, lv, 14, 30) // a 4 s stall
	sendAll(p, 0.5, 30)
	if c := find(p.verdict(answered, at(30)), "inbound video kept arriving"); c.Pass || c.Info {
		t.Errorf("4 s stall passes: %+v", c)
	}

	p = newTestProbe(t, "")
	feed(p, newLegVideo(), 0.8, 20) // stops 10 s before the end
	sendAll(p, 0.5, 30)
	if c := find(p.verdict(answered, at(30)), "inbound video kept arriving"); c.Pass || c.Info {
		t.Errorf("video that stopped passes: %+v", c)
	}

	// A switch to video at 12 s: the start is measured from it.
	p = newTestProbe(t, "")
	lv = newLegVideo()
	lv.s.VideoOn, lv.s.Upgrades = at(12), 1
	feed(p, lv, 13, 30)
	sendAll(p, 12.5, 30)
	if v := p.verdict(answered, at(30)); !v.OK() || !strings.Contains(find(v, "video").What, "switched to video 12.0 s") {
		t.Errorf("switched call fails: %+v", v)
	}

	p = newTestProbe(t, "")
	feed(p, newLegVideo(), 0.8, 30)
	p.tx = media.VideoTxStats{Frames: 30, Errors: 30}
	if c := find(p.verdict(answered, at(30)), "outbound video taken by meowcaller"); c.Pass {
		t.Errorf("no outbound video passes: %+v", c)
	}

	p = newTestProbe(t, "")
	feed(p, newLegVideo(), 0.8, 30)
	p.tx = media.VideoTxStats{Frames: 445, Taken: 200, DroppedWaitIDR: 245} // 45 %
	if c := find(p.verdict(answered, at(30)), "outbound video taken by meowcaller"); c.Pass {
		t.Errorf("slow outbound video passes: %+v", c)
	}

	p = newTestProbe(t, "")
	feed(p, newLegVideo(), 0.8, 30)
	p.tx = media.VideoTxStats{Frames: 445, Taken: 445, KeyframeRequests: 3, MaxKeyframeWait: 600 * time.Millisecond}
	if c := find(p.verdict(answered, at(30)), "keyframe requests from WhatsApp"); c.Pass {
		t.Errorf("a 0.6 s wait for an IDR passes: %+v", c)
	}

	p = newTestProbe(t, "none")
	feed(p, newLegVideo(), 0.8, 30)
	if v := p.verdict(answered, at(30)); !v.OK() || !find(v, "outbound video").Info {
		t.Errorf("-play-video none: %+v", v)
	}
}

func TestWATestVideoUsage(t *testing.T) {
	for _, args := range [][]string{
		{"-from", "+491731234567", "-record-video", "x.h264"},
		{"-from", "+491731234567", "-play-video", "none"},
		{"-dial", "+491731234567", "-video-fps", "30"},
		{"-from", "+491731234567", "-video", "-video-fps", "0"},
		{"-from", "+491731234567", "-video", "-play-video", "/nonexistent.h264"},
		{"-from", "+491731234567", "-request-keyframe", "5s"},
		{"-from", "+491731234567", "-video", "-request-keyframe", "-1s"},
	} {
		if code := runWATest(args); code != 2 {
			t.Errorf("wa-test %q exited %d, want 2", args, code)
		}
	}
}

// fakeRequester counts RequestKeyframe calls.
type fakeRequester struct{ n int }

func (f *fakeRequester) RequestKeyframe() { f.n++ }

// What S0 reads from the frames the leg hands over: the RTP clock, orientation changes
// and how the phone answers our keyframe requests (block 1b, 1d).
func TestVideoProbeFrames(t *testing.T) {
	aus := media.SplitAccessUnits(testVideo) // IDRs with SPS+PPS at 0 and 15
	bare := aus[15][bytes.LastIndex(aus[15], []byte{0, 0, 0, 1}):]
	var logs bytes.Buffer
	p := newTestProbe(t, "none")
	p.log = zerolog.New(&logs)
	p.requestEvery = 5 * time.Second
	at := time.Unix(1000, 0)
	rtpAt := uint32(0xffff0000) // wraps
	lv := newLegVideo()
	frame := func(au []byte, orientation int) {
		lv.frame(at, len(au), media.KeyFrame(au))
		p.WriteVideo(media.VideoFrame{AU: au, RTPTime: rtpAt, At: at, Orientation: orientation})
		at, rtpAt = at.Add(time.Second/15), rtpAt+6000
	}
	req := &fakeRequester{}
	frame(aus[0], -1)
	frame(aus[1], 1)
	p.requestKeyframe(req, at)
	p.requestKeyframe(req, at.Add(10*time.Millisecond)) // still the first one pending
	frame(aus[2], 1)
	frame(aus[15], 1)   // answers it, with SPS+PPS, 1/15 s after the first request
	rtpAt += 90000 * 10 // a sender restart
	frame(aus[1], 0)
	p.requestKeyframe(req, at)
	frame(bare, 0) // answers it at once, without SPS+PPS
	frame(aus[1], 0)
	lv.s.KeyframeRequests = req.n // the leg counts what it passed on
	p.add(lv.take(), media.VideoTxStats{})

	o := p.ours
	if req.n != 3 || o.answered != 2 || o.withParams != 1 || !o.pending.IsZero() {
		t.Errorf("keyframe requests: %d calls, %+v", req.n, o)
	}
	if want := time.Second / 15; o.worst != want {
		t.Errorf("worst answer %s, want %s", o.worst, want)
	}
	if r := p.rec; r.frames != 7 || r.rtpTicks != 5*6000 || r.rtpJumps != 1 {
		t.Errorf("recorded %+v", r)
	}
	if n := strings.Count(logs.String(), "orientation changed"); n != 2 { // -1 → 1 → 0
		t.Errorf("%d orientation lines:\n%s", n, logs.String())
	}
	v := p.verdict(time.Unix(1000, 0), at)
	if c := find(v, "our keyframe requests"); !c.Info || !strings.Contains(c.What, "3 sent every 5s, 2 answered") ||
		!strings.Contains(c.What, "1 of them with SPS+PPS") {
		t.Errorf("verdict: %+v", c)
	}
	if c := find(v, "inbound RTP clock"); !strings.Contains(c.What, "0.3 s of RTP time over 0.4 s of arrivals, 1 jumps") {
		t.Errorf("verdict: %+v", c)
	}
	if c := find(v, "video recording"); !strings.Contains(c.What, "(7 frames") {
		t.Errorf("verdict: %+v", c)
	}
}
