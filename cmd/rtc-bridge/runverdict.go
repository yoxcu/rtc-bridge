package main

import (
	"fmt"
	"time"

	"github.com/purpshell/meowcaller"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

// quickReject is how soon a reject points to a device that rejects by itself. The ring
// and join thresholds (M3, M4) are pkg/probe's MaxRingDelay and MaxAnswerDelay.
const quickReject = time.Second

// callKind is what a verdict says differently per direction.
type callKind struct {
	milestone string // of the title
	peer      string // the WhatsApp side's line, also its log field
	trigger   string // what started the call: the timings count from it
	doc       string // the test script
	outbound  bool
}

var (
	incoming = callKind{milestone: "M3", peer: "caller", trigger: "the offer", doc: "docs/m3.md"}
	outgoing = callKind{milestone: "M4", peer: "callee", trigger: "the command", doc: "docs/m4.md", outbound: true}
)

// title heads the verdict block.
func (k callKind) title(out bridge.Outcome) string {
	return fmt.Sprintf("%s call result (%s)", k.milestone, out.Result)
}

// runStats folds one call's per-second stats (bridge.CallOptions.OnStats) into the
// M1 and M2 accumulators and the video ones (m6-plan §7, m7-plan §5). The last interval, taken
// after the teardown, is folded like the others (not with lkStats.finish): it marks
// every track ended, which spares a track whose sender left (the usual end) the gap
// before that leave reached us, at the cost of not judging a stall right before the end.
type runStats struct {
	wa    probe.CallStats
	mx    lkStats
	video videoRx   // the WhatsApp leg's video
	cam   camStats  // our LiveKit camera track (WhatsApp → Matrix)
	toWA  toWAVideo // the Matrix camera toward WhatsApp
}

func (s *runStats) add(now time.Time, st bridge.Stats) {
	s.wa.Add(now, st.FarRx, st.FarTx)
	s.mx.add(now, st.Matrix.LK, st.Matrix.Membership)
	s.video.add(st.FarVideo)
	s.cam.add(now, st.FarVideo.Frames, st.Matrix.LK.OurCamera, st.Matrix.Rotate)
	s.toWA.add(now, st)
}

// hasVideo reports whether the call had video to judge: frames from WhatsApp, or the
// peer's video was on (a video call, or an accepted switch) and none came (m6-plan R2).
func (s *runStats) hasVideo() bool { return s.video.frames > 0 || !s.video.kept.VideoOn.IsZero() }

// verdict judges one call (m3-plan §6, m4-plan §2.5). started is when the trigger
// (offer or command) reached us. An answered call (also one interrupted after the
// answer, which for an outgoing call is the callee's accept) gets the M1 checks for the
// WhatsApp leg, the M2 checks for the Matrix leg, and a check that Matrix audio reached
// WhatsApp: the M1 "outbound audio taken" counts silent pulls too. A call with video
// (hasVideo) then gets the video checks, and with frames those of our camera track; a
// call in which the Matrix camera sent frames those of our video toward WhatsApp.
func (s *runStats) verdict(out bridge.Outcome, peer string, started time.Time, k callKind) probe.Verdict {
	answered := !out.Answered.IsZero()
	v := probe.Verdict{
		{Info: true, Name: k.peer, What: peer},
		{Info: true, Name: "result", What: string(out.Result)},
		{Info: true, Name: "end reason", What: orDefault(out.Reason, "(empty)")},
	}
	switch {
	case answered && k.outbound:
		v = append(v, probe.Check{Info: true, Name: "duration", What: fmt.Sprintf("%.1f s answered, %.1f s after %s",
			out.Ended.Sub(out.Answered).Seconds(), out.Answered.Sub(started).Seconds(), k.trigger)})
	case answered:
		v = append(v, probe.Check{Info: true, Name: "duration", What: fmt.Sprintf("%.1f s answered, after %.1f s of ringing",
			out.Ended.Sub(out.Answered).Seconds(), out.Answered.Sub(started).Seconds())})
	default:
		v = append(v, probe.Check{Info: true, Name: "duration", What: fmt.Sprintf("%.1f s from %s to the end",
			out.Ended.Sub(started).Seconds(), k.trigger)})
	}
	v = append(v, probe.RingCheck(out.Rang, out.RingErr, out.FirstJoin, started, k.trigger))
	switch {
	case k.outbound && !out.Dialed.IsZero():
		v = append(v, probe.JoinCheck("dialled after the first joiner", out.Dialed.Sub(out.FirstJoin)), waRang(out))
	case answered:
		v = append(v, probe.JoinCheck("answered after the first joiner", out.Answered.Sub(out.FirstJoin)))
	}

	switch {
	case answered:
		s.wa.Answered, s.wa.Engine, s.wa.ReadyEvent = out.Answered, "meowcaller", "OnReady"
		if !out.Ready.IsZero() {
			s.wa.MarkReady(out.Ready)
		}
		v = append(v, s.wa.Verdict(out.Ended)...)
		taken, silent := s.wa.Outbound()
		pulls := taken / meowcaller.FrameSamples
		audio := pulls - silent // pulls the Matrix call's mixer had audio for
		v = append(v, probe.Check{Pass: audio > 0, Name: "Matrix audio reached WhatsApp",
			What: fmt.Sprintf("%d of %d frames meowcaller pulled had audio (%.1f s)", audio, pulls,
				media.Duration(audio*meowcaller.FrameSamples).Seconds())})
		s.mx.start = out.Joining
		if !out.Bound.IsZero() {
			s.mx.markBound(out.Bound)
		}
		v = append(v, s.mx.verdict(out.Ended, nil)...)
		if s.hasVideo() {
			v = append(v, s.video.checks(out.Answered, out.Ended)...)
		}
		if s.video.frames > 0 {
			v = append(v, s.cam.checks(s.video)...)
		}
		if s.toWA.sent() {
			v = append(v, s.toWA.checks(out.Answered)...)
		}
	case out.Result == bridge.Declined && !k.outbound:
		c := probe.Check{Pass: out.Err == nil, Name: "WhatsApp call rejected", What: "reject sent"}
		if out.Err != nil {
			c.What = out.Err.Error()
		}
		v = append(v, c)
	case out.Result == bridge.Failed:
		v = append(v, probe.Check{Name: "call set up", What: out.Reason})
	}
	return v
}

// waRang says how long a dialled call rang on WhatsApp: until the accept, or until
// the end. A quick reject is no human: a linked WhatsApp Web/Desktop rejects ~0.5 s
// after the offer (meowcaller #25), and a phone busy with a call may too. wa-test -dial
// uses it too, with the reason as RunOutbound reports it.
func waRang(out bridge.Outcome) probe.Check {
	c := probe.Check{Info: true, Name: "WhatsApp rang"}
	if !out.Answered.IsZero() {
		c.What = fmt.Sprintf("%.1f s until the accept", out.Answered.Sub(out.Dialed).Seconds())
		return c
	}
	d := out.Ended.Sub(out.Dialed)
	c.What = fmt.Sprintf("%.1f s until the end", d.Seconds())
	if out.Reason == "whatsapp: "+bridge.CalleeRejected && d < quickReject {
		c.What += "; a reject this quick is a device, not a person: a linked WhatsApp Web/Desktop " +
			"(meowcaller #25) or the phone busy with a call (docs/m4.md)"
	}
	return c
}

// confirmText says what the machine checks cannot see; video = the call had video
// (hasVideo).
func confirmText(out bridge.Outcome, k callKind, video bool) string {
	if !out.Answered.IsZero() {
		text := "Still confirm by ear: the " + k.peer + " and the Element user heard each other clearly, " +
			"without echo or robot voice."
		if video {
			text += " And by eye: Element showed the " + k.peer + "'s camera (upright or sideways?), and the avatar " +
				"while their camera was off."
		}
		return text
	}
	return "Still note what the " + k.peer + "'s phone and Element showed (" + k.doc + ")."
}
