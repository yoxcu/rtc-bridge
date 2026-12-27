package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/rotate"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

// legVideo counts frames as wa.Leg does and hands out its VideoStats (take), for the
// verdict tests.
type legVideo struct{ s media.VideoRxStats }

func newLegVideo() *legVideo {
	return &legVideo{s: media.VideoRxStats{Orientation: -1, RTPOrientation: -1, StanzaOrientation: -1, LastRaw: -1}}
}

func (l *legVideo) frame(at time.Time, n int, key bool) {
	s := &l.s
	if s.First.IsZero() {
		s.First = at
	} else {
		s.MaxGap = max(s.MaxGap, at.Sub(s.Last))
	}
	if key {
		if s.FirstKey.IsZero() {
			s.FirstKey = at
		}
		s.KeyFrames++
	}
	s.Last = at
	s.Frames++
	s.Bytes += n
}

// take is the leg's VideoStats: the counters since the previous take; the times, the
// last values, VideoCall and Upgrades are kept.
func (l *legVideo) take() media.VideoRxStats {
	s := l.s
	l.s = s.Kept()
	return s
}

// has reports whether v has a line called name.
func has(v probe.Verdict, name string) bool {
	return slices.ContainsFunc(v, func(c probe.Check) bool { return c.Name == name })
}

// The shared checks of the peer's video, from the leg's per-second stats.
func TestVideoChecks(t *testing.T) {
	answered := time.Unix(1000, 0)
	at := func(s float64) time.Time { return answered.Add(time.Duration(s * float64(time.Second))) }
	// call feeds frames every 1/15 s over [from, to) (an IDR every 4 s if keys) in
	// one take per second; change, if not nil, acts on the leg before each take.
	call := func(lv *legVideo, from, to float64, keys bool, change func(sec int, lv *legVideo)) videoRx {
		var r videoRx
		f := 0
		for sec := 1; sec <= 30; sec++ {
			for ; at(from + float64(f)/15).Before(at(min(to, float64(sec)))); f++ {
				lv.frame(at(from+float64(f)/15), 2000, keys && f%60 == 0)
			}
			if change != nil {
				change(sec, lv)
			}
			r.add(lv.take())
		}
		return r
	}

	r := call(newLegVideo(), 0.8, 30, true, nil)
	mustPass(t, r.checks(answered, at(30)))
	if c := find(r.checks(answered, at(30)), "inbound video started"); !strings.Contains(c.What, "0.8 s after the video was on") {
		t.Errorf("%+v", c)
	}

	// A switch at 12 s: started counts from it, so frames from 13 s pass and from 18 s fail.
	for _, c := range []struct {
		from float64
		pass bool
	}{{13, true}, {18, false}} {
		lv := newLegVideo()
		lv.s.VideoOn, lv.s.Upgrades = at(12), 1
		v := call(lv, c.from, 30, true, nil).checks(answered, at(30))
		if find(v, "inbound video started").Pass != c.pass || !strings.Contains(find(v, "video").What, "switched to video 12.0 s") {
			t.Errorf("switch at 12 s, frames from %.0f s: %+v", c.from, v)
		}
	}
	// A video call whose peer turned the camera off with a 6 and back on with a switch
	// (D17): still video from the start, with the switch counted.
	lv0 := newLegVideo()
	lv0.s.VideoCall, lv0.s.VideoOn = true, at(0.3)
	r0 := call(lv0, 0.8, 30, true, func(sec int, lv *legVideo) {
		if sec == 10 {
			lv.s.Upgrades = 1
		}
	})
	if c := find(r0.checks(answered, at(30)), "video"); c.What != "video from the start (accepted switches: 1)" {
		t.Errorf("video call with a switch after a 6: %+v", c)
	}
	// A video call whose media started before the callee's accept (-dial): from the accept.
	lv := newLegVideo()
	lv.s.VideoOn = at(-3)
	if c := find(call(lv, 1, 30, true, nil).checks(answered, at(30)), "inbound video started"); !c.Pass {
		t.Errorf("media before the accept: %+v", c)
	}

	// A 4 s pause fails, unless the peer turned its camera off: then it is INFO.
	stall := func(cameraOff bool) probe.Check {
		lv := newLegVideo()
		var r videoRx
		feed := func(from, to float64) {
			for x := from; x < to; x += 1.0 / 15 {
				lv.frame(at(x), 2000, x == from)
			}
			s := lv.take()
			if cameraOff && to == 10 {
				s.States, s.LastRaw, s.CameraOff = 1, 0, true
			}
			r.add(s)
		}
		feed(0.8, 10)
		feed(14, 30)
		return find(r.checks(answered, at(30)), "inbound video kept arriving")
	}
	if c := stall(false); c.Pass || c.Info {
		t.Errorf("4 s stall passes: %+v", c)
	}
	if c := stall(true); !c.Info || !strings.Contains(c.What, "camera off") {
		t.Errorf("4 s pause with the camera off: %+v", c)
	}

	v := call(newLegVideo(), 0.8, 30, false, nil).checks(answered, at(30))
	if c := find(v, "inbound keyframe"); c.Pass {
		t.Errorf("no key frame passes: %+v", c)
	}

	v = new(videoRx).checks(answered, at(30))
	if c := find(v, "inbound video frames"); c.Pass || has(v, "inbound video started") {
		t.Errorf("no frames: %+v", v)
	}

	// Orientation: the raw values per second, each value they changed to.
	r = call(newLegVideo(), 0.8, 30, true, func(sec int, lv *legVideo) {
		lv.s.RTPOrientation = []int{-1, 1, 1, 0}[min(sec/8, 3)]
		if sec == 5 {
			lv.s.States, lv.s.LastRaw, lv.s.StanzaOrientation = 1, 1, 1
		}
	})
	v = r.checks(answered, at(30))
	if c := find(v, "orientation"); !strings.Contains(c.What, "per packet [1 0], in stanzas [1]") {
		t.Errorf("%+v", c)
	}
	if c := find(v, "peer video state"); !strings.Contains(c.What, "1 stanzas, the last raw 1 with orientation 1") {
		t.Errorf("%+v", c)
	}
}

// simulateVideoRun is simulateRun with the peer's camera from second 7 on: 15 frames a
// second, an IDR every 4 s; cam sets second i's camera track stats.
func simulateVideoRun(cam func(i int, waFrames int) lk.VideoStats) *runStats {
	return simulateRotatedRun(func(i, waFrames int) (lk.VideoStats, rotate.Stats) { return cam(i, waFrames), rotate.Stats{} })
}

// simulateRotatedRun is simulateVideoRun whose cam also sets the rotate stage's stats.
func simulateRotatedRun(cam func(i int, waFrames int) (lk.VideoStats, rotate.Stats)) *runStats {
	lv := newLegVideo()
	f := 0
	return simulateRunWith(31, 6, func(i int, s *bridge.Stats) {
		if i >= 7 {
			for range 15 {
				lv.frame(at(float64(i-1)+float64(f%15)/15), 2000, f%60 == 0)
				f++
			}
		}
		s.FarVideo = lv.take()
		s.Matrix.LK.OurCamera, s.Matrix.Rotate = cam(i, s.FarVideo.Frames)
	})
}

func TestRunVerdictVideo(t *testing.T) {
	all := func(i, frames int) lk.VideoStats {
		return lk.VideoStats{Published: true, Bound: true, Frames: frames, Subscribed: i >= 8}
	}
	st := simulateVideoRun(all)
	v := st.verdict(answeredCall(), "x", t0, incoming)
	mustPass(t, v)
	for _, name := range []string{"inbound video frames", "inbound video started", "video reached LiveKit", "camera subscribed"} {
		if c := find(v, name); !c.Pass {
			t.Errorf("%s: %+v", name, c)
		}
	}
	if c := find(v, "video reached LiveKit"); !strings.Contains(c.What, "written 1 s after") || !strings.Contains(c.What, "100 %") {
		t.Errorf("%+v", c)
	}

	// The rotate stage's drops are named apart from the camera's: they lower the share
	// as well, but point at the stage (an ffmpeg failure here: 2 s lost).
	rot := simulateRotatedRun(func(i, frames int) (lk.VideoStats, rotate.Stats) {
		s := all(i, frames)
		if i == 15 || i == 16 {
			s.Frames = 0
			return s, rotate.Stats{Dropped: frames, Failed: true}
		}
		return s, rotate.Stats{Frames: frames, Failed: i > 16}
	})
	if c := find(rot.verdict(answeredCall(), "x", t0, incoming), "video reached LiveKit"); !c.Pass ||
		!strings.Contains(c.What, "0 dropped by the camera, 30 by the rotate stage") {
		t.Errorf("rotate drops: %+v", c)
	}
	if c := confirmText(answeredCall(), incoming, st.hasVideo()); !strings.Contains(c, "caller's camera") {
		t.Error(c)
	}

	for name, cam := range map[string]func(i, frames int) lk.VideoStats{
		"two thirds written": func(i, frames int) lk.VideoStats {
			s := all(i, frames)
			s.Frames, s.DroppedOverflow = frames*2/3, frames/3
			return s
		},
		"first write 8 s late": func(i, frames int) lk.VideoStats {
			s := all(i, frames)
			if i < 14 {
				s.Frames, s.DroppedKey = 0, frames
			}
			return s
		},
	} {
		if c := find(simulateVideoRun(cam).verdict(answeredCall(), "x", t0, incoming), "video reached LiveKit"); c.Pass {
			t.Errorf("%s passes: %+v", name, c)
		}
	}

	// Frames dropped while the camera-off latch holds do not count against it.
	off := simulateVideoRun(func(i, frames int) lk.VideoStats {
		s := all(i, frames)
		if i >= 15 && i < 20 {
			s.Frames, s.DroppedOff = 0, frames
		}
		return s
	})
	if c := find(off.verdict(answeredCall(), "x", t0, incoming), "video reached LiveKit"); !c.Pass || !strings.Contains(c.What, "75 not counted") {
		t.Errorf("camera off: %+v", c)
	}

	nobody := simulateVideoRun(func(i, frames int) lk.VideoStats {
		s := all(i, frames)
		s.Subscribed = false
		return s
	})
	if c := find(nobody.verdict(answeredCall(), "x", t0, incoming), "camera subscribed"); c.Pass {
		t.Errorf("nobody watched: %+v", c)
	}
}

// A voice call has no video lines; a video call without frames fails without the
// camera lines.
func TestRunVerdictVideoAbsent(t *testing.T) {
	st := simulateRun(31, 6)
	v := st.verdict(answeredCall(), "x", t0, incoming)
	if has(v, "video") || has(v, "video reached LiveKit") || st.hasVideo() {
		t.Errorf("voice call has video lines: %+v", v)
	}
	if strings.Contains(confirmText(answeredCall(), incoming, false), "camera") {
		t.Error("voice call: confirm text asks about the camera")
	}
	st = simulateRunWith(31, 6, func(i int, s *bridge.Stats) { s.FarVideo.VideoOn = at(5.5) })
	v = st.verdict(answeredCall(), "x", t0, incoming)
	if c := find(v, "inbound video frames"); c.Pass || v.OK() || has(v, "video reached LiveKit") {
		t.Errorf("video call without frames: %+v", v)
	}
}

func TestTurned(t *testing.T) {
	var c []int
	for _, v := range []int{-1, 1, 1, 0, 3, 3} {
		c = turned(c, v)
	}
	if !slices.Equal(c, []int{1, 0, 3}) {
		t.Errorf("changes %v", c)
	}
	for i := range 2 * maxOrientationChanges {
		c = turned(c, i%2)
	}
	if len(c) != maxOrientationChanges || !strings.Contains(orientations(c), "more not kept") {
		t.Errorf("%d changes kept: %s", len(c), orientations(c))
	}
}

// ourCall is an answered call in which the Matrix camera sends 20 frames a second from
// second from on, the VP8 stage passes them, and WhatsApp takes them from second taken on
// (dropped before the answer, at 5.3 s); edit changes second i's stats, if not nil.
func ourCall(from, taken int, edit func(i int, s *bridge.Stats)) *runStats {
	return simulateRunWith(31, 6, func(i int, s *bridge.Stats) {
		if i < from {
			return
		}
		s.Matrix.LK.RemoteCameras = lk.CameraStats{Frames: 20, KeyFrames: 1, W: 640, H: 360}
		s.Matrix.Transcode = transcode.Stats{Frames: 20, Starts: 1}
		s.FarVideoTx = media.VideoTxStats{Frames: 20, DroppedBeforeAnswer: 20}
		if i >= taken {
			s.FarVideoTx = media.VideoTxStats{Frames: 20, Taken: 20, IDRs: 1, KeyframeRequests: 1,
				MaxKeyframeWait: 60 * time.Millisecond}
		}
		if edit != nil {
			edit(i, s)
		}
	})
}

// run's checks of our video toward WhatsApp (m7-plan §5): only with Matrix camera frames;
// taken ≥ 90 %, started ≤ 5 s after the camera and the answer, keyframes ≤ 0.4 s, no late
// IDR, no stage failure; a voice call that sent nothing is no failure.
func TestRunVerdictOurVideo(t *testing.T) {
	v := ourCall(3, 6, func(i int, s *bridge.Stats) {
		if i == 10 {
			s.Matrix.CameraSwitches = 1
		}
	}).verdict(answeredCall(), "x", t0, incoming)
	mustPass(t, v)
	for name, want := range map[string]string{
		takenName:                         "520 of the 520 frames that could go out (100 %, need ≥ 90 %), 26 IDRs; dropped: 60 before the answer",
		"outbound video started":          "0.7 s after",
		"keyframe requests from WhatsApp": "the longest wait for one 0.06 s",
		"VP8 stage":                       "580 frames, 29 processes",
		"Matrix camera":                   "580 frames, 0 dropped, 0 PLIs, 1 switches, 640x360",
	} {
		if c := find(v, name); !strings.Contains(c.What, want) {
			t.Errorf("%s: %q does not contain %q", name, c.What, want)
		}
	}
	if has(simulateRun(31, 6).verdict(answeredCall(), "x", t0, incoming), "VP8 stage") {
		t.Error("our video judged without a Matrix camera")
	}

	for name, tc := range map[string]struct {
		taken int
		edit  func(i int, s *bridge.Stats)
		check string
	}{
		"slow start": {taken: 12, check: "outbound video started"},
		"waits for IDRs": {taken: 6, check: takenName, edit: func(i int, s *bridge.Stats) {
			s.FarVideoTx.Taken, s.FarVideoTx.DroppedWaitIDR = 15, 5
		}},
		"slow keyframe": {taken: 6, check: "keyframe requests from WhatsApp", edit: func(i int, s *bridge.Stats) {
			s.FarVideoTx.MaxKeyframeWait = 600 * time.Millisecond
		}},
		"late IDR": {taken: 6, check: "VP8 stage", edit: func(i int, s *bridge.Stats) { s.Matrix.Transcode.IDRLate = 1 }},
		"stage failed": {taken: 6, check: "VP8 stage", edit: func(i int, s *bridge.Stats) {
			s.Matrix.Transcode.Failed = i > 20
		}},
	} {
		if c := find(ourCall(3, tc.taken, tc.edit).verdict(answeredCall(), "x", t0, incoming), tc.check); c.Pass || c.Info {
			t.Errorf("%s passes: %+v", name, c)
		}
	}

	voice := ourCall(3, 99, func(i int, s *bridge.Stats) {
		if i >= 6 {
			s.FarVideoTx = media.VideoTxStats{Frames: 20, DroppedVoice: 20}
		}
	})
	v = voice.verdict(answeredCall(), "x", t0, incoming)
	mustPass(t, v)
	if c := find(v, takenName); !c.Info || !strings.Contains(c.What, "a voice call") {
		t.Errorf("voice call: %+v", c)
	}
	if has(v, "outbound video started") {
		t.Error("a start without a frame taken")
	}

	// The contact declined our switch to video (D31): no failure either. Never answered:
	// a failure, our camera went nowhere.
	for _, declined := range []int{1, 0} {
		v = ourCall(3, 99, func(i int, s *bridge.Stats) {
			if i >= 6 {
				s.FarVideoTx = media.VideoTxStats{Frames: 20, DroppedGated: 20, CameraUpgradeSent: 1, CameraUpgradeDeclined: declined}
			}
		}).verdict(answeredCall(), "x", t0, incoming)
		if c := find(v, takenName); c.Info != (declined == 1) || c.Pass {
			t.Errorf("our 11, %d declined: %+v", declined, c)
		}
	}
}
