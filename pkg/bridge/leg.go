// Package bridge glues two call legs together and runs the call state machine.
package bridge

import "github.com/yoxcu/rtc-bridge/pkg/media"

// Leg is one side of a bridged call (design §3). Constructors differ per network; the
// glue only sees this. Each leg pulls what it sends from its peer's AudioOut at its own
// pace, so there is one buffer per direction (design §2).
type Leg interface {
	Play(src media.Source)  // what this leg sends to its far side, pulled at the leg's own pace; nil = silence
	AudioOut() media.Source // audio received from its far side (already mixed); exactly one puller
	Hangup(reason string)
	Done() <-chan struct{} // closed exactly once, after which EndReason is final
	EndReason() string
}

// Video is optional plumbing next to Leg (m6-plan V1, D19): a leg that receives video
// is a VideoSource, one that can send it a VideoTarget, and Connect wires a source to
// a target. wa.Leg, sigleg's legs and matrixCall are both: WhatsApp → Matrix since M6,
// Matrix → WhatsApp since M7, Signal both ways since SG6.

// VideoSource is a leg that receives video from its far side (wa.Leg: the contact's
// camera; matrixCall: the forwarded Matrix camera).
type VideoSource interface {
	SendVideoTo(sink media.VideoSink) // where this leg's received video goes; nil = drop
	RequestKeyframe()                 // the far side wants an IDR soon; never blocks
}

// VideoTarget is a leg that can send video to its far side.
type VideoTarget interface {
	// VideoIn is where video for the far side is written; the leg calls
	// requestKeyframe when its far side needs an IDR, possibly from inside the sink's
	// WriteVideo on the writer's goroutine: it must not block or take a lock the writer
	// holds while it writes.
	VideoIn(requestKeyframe func()) media.VideoSink
}

// Pausable is a FarLeg that can stop sending media while the call goes on (wa.Leg). A
// Signal leg is none: Signal's clients call a call reconnecting when ICE loses its
// connection, not when no media comes, so its pause would have to stop ICE too.
type Pausable interface {
	// PauseMedia stops (true) or resumes (false) all we send, audio and video, as an
	// outage on our side would. It never blocks.
	PauseMedia(paused bool)
}

// Connect glues two legs: each plays the other's AudioOut, and video goes from a VideoSource
// to a VideoTarget in either direction. The far leg's people are shown once the call is
// answered (connectPeople): an incoming call is connected before that.
func Connect(a, b Leg) {
	a.Play(b.AudioOut())
	b.Play(a.AudioOut())
	connectVideo(a, b)
	connectVideo(b, a)
}

// connectVideo sends from's video to to, if from is a VideoSource and to a VideoTarget.
func connectVideo(from, to any) {
	src, ok := from.(VideoSource)
	if !ok {
		return
	}
	if dst, ok := to.(VideoTarget); ok {
		src.SendVideoTo(dst.VideoIn(src.RequestKeyframe))
	}
}

// Disconnect is Connect's inverse: neither leg plays the other's audio any more, and
// neither leg's video goes anywhere. The tiles of people end with their leg's Hangup.
func Disconnect(a, b Leg) {
	for _, l := range []Leg{a, b} {
		l.Play(nil)
		if src, ok := l.(VideoSource); ok {
			src.SendVideoTo(nil)
		}
	}
}
