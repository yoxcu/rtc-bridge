package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
	"github.com/yoxcu/rtc-bridge/pkg/rotate"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

// The video verdict (m6-plan §7, m7-plan §5): one set of checks of the peer's WhatsApp
// video, for run (an answered call with video) and wa-test -video, both from the leg's
// interval stats (media.VideoRxStats); run adds what reached our LiveKit camera track.
// Likewise one set of checks of what the leg sent (media.VideoTxStats), run's Matrix
// camera or wa-test's clip; run adds the Matrix camera and the VP8 stage.

// Video thresholds: frames must start within maxVideoStart of the video being on, and
// never pause for longer than maxVideoGap (a phone in low light drops to ~7 fps, so a
// longer pause means a stall). Our camera track must write its first frame within
// maxCameraStart of WhatsApp's first (one IDR interval, ~4 s, if the stream starts
// with P frames), and then at least minVideoWritten of what WhatsApp sent.
const (
	maxVideoStart   = 5 * time.Second
	maxVideoGap     = 2 * time.Second
	maxCameraStart  = 5 * time.Second
	minVideoWritten = 0.9
)

// Our video toward WhatsApp (m7-plan §5): meowcaller must take minVideoSent of the frames
// that could go out, the first within maxVideoStart of the video being on, and a
// keyframe request must get its IDR within maxKeyframeWait (the VP8 stage's minIDRGap
// plus one frame).
const (
	minVideoSent    = 0.9
	maxKeyframeWait = 400 * time.Millisecond
)

// maxOrientationChanges bounds the orientation lists the verdict prints.
const maxOrientationChanges = 16

// videoRx folds a video source's interval stats into what the video checks judge.
type videoRx struct {
	// kept is the latest interval: its times, last values and Upgrades are the call's
	// (the source keeps them across takes).
	kept                                   media.VideoRxStats
	frames, bytes, keyFrames, states, reqs int // summed; reqs = keyframe requests passed on to WhatsApp
	maxGap                                 time.Duration
	cameraOff                              bool  // a camera-off stanza came at some point
	rtpTurned, stTurned                    []int // per-packet and stanza orientation, each value it changed to
}

func (r *videoRx) add(s media.VideoRxStats) {
	r.kept = s
	r.frames += s.Frames
	r.bytes += s.Bytes
	r.keyFrames += s.KeyFrames
	r.states += s.States
	r.reqs += s.KeyframeRequests
	r.maxGap = max(r.maxGap, s.MaxGap)
	r.cameraOff = r.cameraOff || s.CameraOff
	r.rtpTurned = turned(r.rtpTurned, s.RTPOrientation)
	r.stTurned = turned(r.stTurned, s.StanzaOrientation)
}

// on is when the peer's video of a call answered at answered could start: the answer,
// or a later accepted switch to video (the source's VideoOn, which for a video call is
// its media start, around the answer).
func (r videoRx) on(answered time.Time) time.Time {
	if r.kept.VideoOn.After(answered) {
		return r.kept.VideoOn
	}
	return answered
}

// checks judges the peer's video of a call answered at answered and over at end.
func (r videoRx) checks(answered, end time.Time) probe.Verdict {
	k, on := r.kept, r.on(answered)
	// The source knows whether the call was a video call from its offer: a video call
	// whose peer turned the camera off with a 6 comes back with an accepted switch too.
	var kind string
	switch {
	case k.VideoCall:
		kind = "video from the start"
	case !k.VideoOn.IsZero():
		kind = fmt.Sprintf("switched to video %.1f s after answering", on.Sub(answered).Seconds())
	default:
		kind = "a voice call, no switch to video accepted"
	}
	v := probe.Verdict{{Info: true, Name: "video", What: fmt.Sprintf("%s (accepted switches: %d)", kind, k.Upgrades)}}

	if r.frames == 0 {
		v = append(v, probe.Check{Name: "inbound video frames", What: "none (was the camera on? see docs/video-probe.md)"})
	} else {
		span := end.Sub(k.First)
		kept := probe.Check{Pass: r.maxGap <= maxVideoGap && end.Sub(k.Last) <= maxVideoGap, Name: "inbound video kept arriving",
			What: fmt.Sprintf("longest pause %.1f s, last frame %.1f s before the end (need ≤ %.0f s)",
				r.maxGap.Seconds(), end.Sub(k.Last).Seconds(), maxVideoGap.Seconds())}
		if r.cameraOff {
			kept.Info = true // the camera went off: a pause is what it should do
			kept.What += "; the peer turned the camera off at least once"
		}
		v = append(v,
			probe.Check{Pass: true, Name: "inbound video frames",
				What: fmt.Sprintf("%d frames, %.1f fps, %.0f kbit/s over %.1f s", r.frames,
					float64(r.frames)/span.Seconds(), float64(r.bytes)*8/1000/span.Seconds(), span.Seconds())},
			startCheck("inbound video started", k.First.Sub(on)),
			kept)
	}
	if r.keyFrames == 0 {
		v = append(v, probe.Check{Name: "inbound keyframe", What: "no IDR frame: nothing can decode the video"})
	} else {
		v = append(v, probe.Check{Pass: true, Name: "inbound keyframe",
			What: fmt.Sprintf("%d IDR frames, the first %.1f s after the first frame", r.keyFrames, k.FirstKey.Sub(k.First).Seconds())})
	}
	state := "none"
	if r.states > 0 {
		state = fmt.Sprintf("%d stanzas, the last raw %d with orientation %d", r.states, k.LastRaw, k.StanzaOrientation)
	}
	return append(v, probe.Check{Info: true, Name: "peer video state", What: state},
		probe.Check{Info: true, Name: "orientation",
			What: fmt.Sprintf("per packet %s, in stanzas %s (each value it changed to, per second; the log has the changes)",
				orientations(r.rtpTurned), orientations(r.stTurned))})
}

// camStats folds our camera track's interval stats (lk.VideoStats) and the rotate
// stage's in front of it (rotate.Stats), with WhatsApp's frames of the same intervals,
// into run's camera checks.
type camStats struct {
	firstWrite time.Time // the end of the first interval in which a frame was written
	// In the intervals after that one: frames written, WhatsApp's frames, the writer's
	// drops while a camera-off latched and for any other reason, and the rotate stage's
	// (a switch's tail, an overflow and its wait for a key frame, a failure's gap).
	written, received, off, dropped, rotDropped int
	requests, mutes                             int // keyframe requests from LiveKit; mutes of an unmuted camera
	subscribed                                  bool
}

// add folds in one interval ending at now, in which WhatsApp sent waFrames.
func (c *camStats) add(now time.Time, waFrames int, l lk.VideoStats, rot rotate.Stats) {
	c.requests += l.KeyframeRequests
	c.mutes += l.Mutes
	c.subscribed = c.subscribed || l.Subscribed
	if c.firstWrite.IsZero() {
		if l.Frames > 0 {
			c.firstWrite = now
		}
		return // the first write's interval has the frames before its key frame
	}
	c.written += l.Frames
	c.received += waFrames
	c.off += l.DroppedOff
	c.dropped += l.Dropped() - l.DroppedOff
	c.rotDropped += rot.Dropped
}

// checks judges the camera track of a call whose WhatsApp video is rx.
func (c camStats) checks(rx videoRx) probe.Verdict {
	reached := probe.Check{Name: "video reached LiveKit", What: "no frame written to the camera track (see the log's camera lines)"}
	if !c.firstWrite.IsZero() {
		d := max(0, c.firstWrite.Sub(rx.kept.First))
		pct := 1.0
		if want := c.received - c.off; want > 0 {
			pct = min(1, float64(c.written)/float64(want))
		}
		reached = probe.Check{Pass: d <= maxCameraStart && pct >= minVideoWritten, Name: reached.Name,
			What: fmt.Sprintf("first frame written %.0f s after WhatsApp's first (need ≤ %.0f s), then %.0f %% of WhatsApp's "+
				"frames (need ≥ %.0f %%; %d not counted while the camera was off, %d dropped by the camera, %d by the "+
				"rotate stage)", d.Seconds(), maxCameraStart.Seconds(), 100*pct, 100*minVideoWritten, c.off, c.dropped,
				c.rotDropped)}
	}
	who := "yes"
	if !c.subscribed {
		who = "no: nobody watched the contact's camera"
	}
	return probe.Verdict{reached,
		{Pass: c.subscribed, Name: "camera subscribed", What: who},
		{Info: true, Name: "camera mutes", What: fmt.Sprintf("%d (idle, or the peer's camera off)", c.mutes)},
		{Info: true, Name: "keyframe requests", What: fmt.Sprintf("%d from LiveKit, %d passed on to WhatsApp", c.requests, rx.reqs)}}
}

// turned appends v to a list of orientation changes if it differs from the last one
// (the start counts as -1), up to maxOrientationChanges.
func turned(changes []int, v int) []int {
	last := -1
	if len(changes) > 0 {
		last = changes[len(changes)-1]
	}
	if v == last || len(changes) == maxOrientationChanges {
		return changes
	}
	return append(changes, v)
}

// orientations prints a list of orientation changes, "none" if empty.
func orientations(changes []int) string {
	if len(changes) == 0 {
		return "none"
	}
	s := fmt.Sprint(changes)
	if len(changes) == maxOrientationChanges {
		s += " (more not kept)"
	}
	return s
}

func startCheck(name string, d time.Duration) probe.Check {
	d = max(0, d)
	return probe.Check{Pass: d <= maxVideoStart, Name: name,
		What: fmt.Sprintf("%.1f s after the video was on (need ≤ %.0f s)", d.Seconds(), maxVideoStart.Seconds())}
}

// takenName is takenCheck's: what wa-test's own cases of it are called too.
const takenName = "outbound video taken by meowcaller"

// takenCheck judges how much of the video written to a WhatsApp leg (tx) meowcaller took.
// Frames that could go out: the leg handed them, or dropped them only because WhatsApp
// waited for an IDR or its queue was full, or meowcaller dropped them (m7-plan §5). Its other drops are the call's
// state: before the answer, our camera off or turning on, a voice call; a voice call
// in which none could go out is no failure: one that takes no video (D21's voice), or
// whose switch to video the contact declined (m7-plan D31).
func takenCheck(tx media.VideoTxStats) probe.Check {
	could := tx.Taken + tx.Errors + tx.DroppedWaitIDR + tx.DroppedQueue + tx.DroppedSender
	switch {
	case could == 0 && (tx.DroppedVoice > 0 || tx.CameraUpgradeDeclined > 0):
		return probe.Check{Info: true, Name: takenName,
			What: fmt.Sprintf("none of %d frames written: a voice call for us; %s", tx.Frames, txDrops(tx))}
	case could == 0:
		return probe.Check{Name: takenName, What: fmt.Sprintf("none of %d frames written: %s", tx.Frames, txDrops(tx))}
	}
	pct := float64(tx.Taken) / float64(could)
	return probe.Check{Pass: pct >= minVideoSent, Name: takenName,
		What: fmt.Sprintf("%d of the %d frames that could go out (%.0f %%, need ≥ %.0f %%), %d IDRs; %s",
			tx.Taken, could, 100*pct, 100*minVideoSent, tx.IDRs, txDrops(tx))}
}

// keyframeCheck judges how soon the keyframe requests of WhatsApp and of the leg itself
// got their IDR.
func keyframeCheck(tx media.VideoTxStats) probe.Check {
	return probe.Check{Pass: tx.MaxKeyframeWait <= maxKeyframeWait, Name: "keyframe requests from WhatsApp",
		What: fmt.Sprintf("%d; the leg asked for an IDR %d times itself; the longest wait for one %.2f s (need ≤ %.1f s)",
			tx.KeyframeRequests, tx.OwnRequests, tx.MaxKeyframeWait.Seconds(), maxKeyframeWait.Seconds())}
}

// txDrops names the leg's drops and failed sends, those that are not 0.
func txDrops(tx media.VideoTxStats) string {
	var s []string
	for _, d := range []struct {
		n    int
		what string
	}{
		{tx.DroppedBeforeAnswer, "before the answer"}, {tx.DroppedOff, "our camera off"},
		{tx.DroppedGated, "our camera turning on"}, {tx.DroppedVoice, "in a voice call"},
		{tx.DroppedWaitIDR, "waiting for an IDR"}, {tx.DroppedQueue, "queue full"},
		{tx.DroppedSender, "by meowcaller (congestion, a pause)"}, {tx.Errors, "refused by meowcaller"},
	} {
		if d.n > 0 {
			s = append(s, fmt.Sprintf("%d %s", d.n, d.what))
		}
	}
	if len(s) == 0 {
		return "none dropped"
	}
	return "dropped: " + strings.Join(s, ", ")
}

// toWAVideo folds run's Matrix camera toward WhatsApp (m7-plan §5): what pkg/lk received of
// the forwarded camera, the VP8 stage's output and what the WhatsApp leg sent of it.
type toWAVideo struct {
	mx       lk.CameraStats
	switches int
	vp8      transcode.Stats
	tx       media.VideoTxStats
	// The ends of the first interval with a frame of the Matrix camera, and with a frame
	// meowcaller took.
	forwarded, taken time.Time
}

// add folds in one interval ending at now.
func (o *toWAVideo) add(now time.Time, s bridge.Stats) {
	o.mx.Add(s.Matrix.LK.RemoteCameras)
	o.switches += s.Matrix.CameraSwitches
	o.vp8.Add(s.Matrix.Transcode)
	o.tx.Add(s.FarVideoTx)
	if o.forwarded.IsZero() && s.Matrix.LK.RemoteCameras.Frames > 0 {
		o.forwarded = now
	}
	if o.taken.IsZero() && s.FarVideoTx.Taken > 0 {
		o.taken = now
	}
}

// sent reports whether the Matrix camera sent frames: what call over's fields need too.
func (o toWAVideo) sent() bool { return o.mx.Frames > 0 }

// checks judges our video of a call answered (or accepted by the callee) at answered:
// the leg's checks, how soon it started after the camera was forwarded and the call
// answered, and the VP8 stage's IDRs on request (D25's runtime check).
func (o toWAVideo) checks(answered time.Time) probe.Verdict {
	v := probe.Verdict{takenCheck(o.tx)}
	if !o.taken.IsZero() {
		v = append(v, startCheck("outbound video started", o.taken.Sub(later(o.forwarded, answered))))
	}
	stage := probe.Check{Pass: o.vp8.IDRLate == 0, Name: "VP8 stage",
		What: fmt.Sprintf("%d frames, %d processes, %d dropped; %d IDRs on request, %d deferred, %d late (need 0)",
			o.vp8.Frames, o.vp8.Starts, o.vp8.Dropped, o.vp8.IDRs, o.vp8.IDRDeferred, o.vp8.IDRLate)}
	if o.vp8.Failed {
		stage = probe.Check{Name: stage.Name, What: "ffmpeg failed: no picture for the rest of the call (the log has its Error)"}
	}
	return append(v, keyframeCheck(o.tx), stage,
		probe.Check{Info: true, Name: "Matrix camera", What: fmt.Sprintf("%d frames, %d dropped, %d PLIs, %d switches, %dx%d",
			o.mx.Frames, o.mx.Dropped, o.mx.PLIs, o.switches, o.mx.W, o.mx.H)})
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
