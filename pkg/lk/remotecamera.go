package lk

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Remote cameras (m7-plan D23, D25, D36): pkg/lk reports every remote camera publication
// of an identity we hear (OnCamera, Options.Hears) and receives the ones it is told to
// (SubscribeCamera), as whole VP8 frames.
// Which camera is forwarded is the caller's policy, as audio's is OnAudio's.

// cameraQuality is the layer a subscribed camera is received at (D23, your answer to
// question 5): 640×360 at ≤ 20 fps from a webcam of ≥ 960 px, the whole capture from a
// smaller one; SetCameraLow lowers it to LOW. A quality, not dimensions: a dimension hint,
// once sent, overrides the quality for the publication's life ([lk] §2.1).
const cameraQuality = livekit.VideoQuality_MEDIUM

// CameraEventKind is what happened to a remote camera publication.
type CameraEventKind int

const (
	CameraPublished   CameraEventKind = iota // a new camera, muted or not (CameraEvent.Muted)
	CameraMuted                              // its publisher turned it off
	CameraUnmuted                            // and on again
	CameraUnpublished                        // gone, also when its participant left
)

func (k CameraEventKind) String() string {
	return [...]string{"published", "muted", "unmuted", "unpublished"}[k]
}

// CameraEvent is one change of a remote camera publication.
type CameraEvent struct {
	Kind          CameraEventKind
	SID, Identity string  // the identity only for masked logs
	Codec         string  // the track's mime type, e.g. video/VP8 (published only)
	Layers        []Layer // the simulcast layers its TrackInfo lists (published only)
	// Muted is the camera's state at its publication (published only): one event, so a
	// camera published muted never looks unmuted in between.
	Muted bool
}

// Layer is one simulcast layer of a camera, lowest first.
type Layer struct{ Width, Height, Bitrate int }

// CameraStats are the subscribed cameras' receive counters since the previous Take,
// over all their readers.
type CameraStats = media.VP8RxStats

// remoteCamera is a remote camera publication the room reported.
type remoteCamera struct {
	// Guarded by Room.mu.
	pub          remotePublication
	owner        any // the participant whose leave unpublishes it
	muted        bool
	subscribed   bool      // SubscribeCamera ran: kept subscribed, paused or not
	subscribedAt time.Time // the last subscribe, for the first key frame's delay

	lowMu sync.Mutex // held while the quality is sent, so the last one sent is low's
	low   bool       // SetCameraLow: LOW, not cameraQuality

	outMu   sync.Mutex
	out     func(media.VideoFrame) // where its frames go; nil while paused
	wantKey atomic.Bool            // CameraKeyframe: a PLI with the reader's next packet
}

// setOut points the camera's frames at out (nil: drop them).
func (c *remoteCamera) setOut(out func(media.VideoFrame)) {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	c.out = out
}

// paused reports whether the camera's frames are dropped (PauseCamera).
func (c *remoteCamera) paused() bool {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	return c.out == nil
}

// deliver hands f to out and reports whether it did (not while paused). One frame at a
// time: a new reader (D35) can start while the old one still releases its last packets.
func (c *remoteCamera) deliver(f media.VideoFrame) bool {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	if c.out == nil {
		return false
	}
	c.out(f)
	return true
}

// sendQuality sends the camera's layer; c.lowMu must be held.
func (c *remoteCamera) sendQuality(pub remotePublication) error {
	if c.low {
		return pub.SetVideoQuality(livekit.VideoQuality_LOW)
	}
	return pub.SetVideoQuality(cameraQuality)
}

// SubscribeCamera receives the camera sid at cameraQuality (or LOW, SetCameraLow) from now on and hands its
// frames to out on the track's reader goroutine, one at a time; out must neither block
// nor call the Room, but for CameraKeyframe (the VP8 stage's needKey). It sends the quality before the subscribe (the SFU keeps settings
// for the subscription it is about to make, so the first key frame is already that
// layer) and resumes a paused camera. The subscription is kept until the camera is
// gone, also across an SDK restart that skips OnRestarting (D35); one that runs it
// reports the camera unpublished and published again (cameraPublished). Unknown or
// gone cameras are ignored: their CameraUnpublished event comes or came. Not on an SDK
// callback goroutine.
func (r *Room) SubscribeCamera(sid string, out func(media.VideoFrame)) {
	r.mu.Lock()
	c := r.cams[sid]
	if c == nil || r.closed {
		r.mu.Unlock()
		return
	}
	c.subscribed = true
	pub := c.pub
	r.mu.Unlock()
	c.setOut(out)
	if !pub.IsEnabled() {
		pub.SetEnabled(true)
	}
	if err := r.assert(pub); err != nil {
		r.o.Log.Warn().Err(err).Str("track_sid", sid).Msg("subscribe to camera track failed")
	}
}

// SetCameraLow receives the camera sid at LOW, or at cameraQuality again, until the camera
// is gone; before SubscribeCamera, from its first frame on. The SFU sends the old layer
// until the new one's key frame, which it asks for itself. Not on an SDK callback
// goroutine.
func (r *Room) SetCameraLow(sid string, low bool) {
	r.mu.Lock()
	c := r.cams[sid]
	if c == nil || r.closed {
		r.mu.Unlock()
		return
	}
	pub, subscribed := c.pub, c.subscribed
	r.mu.Unlock()
	c.lowMu.Lock()
	defer c.lowMu.Unlock()
	if c.low == low {
		return
	}
	c.low = low
	if !subscribed {
		return // SubscribeCamera sends it
	}
	if err := c.sendQuality(pub); err != nil {
		r.o.Log.Warn().Err(err).Str("track_sid", sid).Msg("camera layer not set")
	}
}

// PauseCamera stops handing the camera's frames on and asks the SFU to stop sending
// them, without ending the subscription (D23: an unsubscribe would renegotiate and send
// blank frames). A frame that comes meanwhile is a gap, so SubscribeCamera resumes it at
// a key frame: the SFU's, or one a PLI asks for.
func (r *Room) PauseCamera(sid string) {
	r.mu.Lock()
	c := r.cams[sid]
	if c == nil || !c.subscribed {
		r.mu.Unlock()
		return
	}
	pub := c.pub
	r.mu.Unlock()
	c.setOut(nil)
	pub.SetEnabled(false)
}

// CameraKeyframe asks for a key frame of the camera sid (the VP8 stage starts, or lost
// frames). The camera's reader sends the PLI with its next packet that is not part of
// a key frame, under the assembler's rules (D25). Never blocks.
func (r *Room) CameraKeyframe(sid string) {
	r.mu.Lock()
	c := r.cams[sid]
	r.mu.Unlock()
	if c != nil {
		c.wantKey.Store(true)
	}
}

// cameraPublished records a camera publication (OnTrackPublished) and reports it, unless
// we do not hear its identity: then none of its later events finds the camera. The
// same SID again is an SDK restart that ran OnRestarting, which disconnected every
// participant first; their OnParticipantDisconnected runs on goroutines of its own and
// may come after this. The old camera goes here as it would have gone there, so either
// way the camera is reported unpublished and published again, unsubscribed.
func (r *Room) cameraPublished(pub remotePublication, owner any, ev CameraEvent) {
	if !r.hears(pub.Identity()) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	if r.cams == nil {
		r.cams = map[string]*remoteCamera{}
	}
	if r.cams[ev.SID] != nil {
		r.emit(CameraEvent{Kind: CameraUnpublished, SID: ev.SID, Identity: ev.Identity})
	}
	r.cams[ev.SID] = &remoteCamera{pub: pub, owner: owner, muted: ev.Muted}
	r.emit(ev)
}

// cameraMuted reports a known camera's mute or unmute.
func (r *Room) cameraMuted(sid, identity string, muted bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.cams[sid]
	if c == nil || c.muted == muted {
		return
	}
	c.muted = muted
	ev := CameraEvent{Kind: CameraUnmuted, SID: sid, Identity: identity}
	if muted {
		ev.Kind = CameraMuted
	}
	r.emit(ev)
}

// camerasGone forgets and reports the cameras gone selects: OnTrackUnpublished's, and
// those of a participant that left (the SDK unpublishes them without that event).
func (r *Room) camerasGone(identity string, gone func(sid string, c *remoteCamera) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for sid, c := range r.cams {
		if gone(sid, c) {
			delete(r.cams, sid)
			r.emit(CameraEvent{Kind: CameraUnpublished, SID: sid, Identity: identity})
		}
	}
}

// emit passes ev to OnCamera, with r.mu held so the events of one camera keep their
// order across the SDK's goroutines.
func (r *Room) emit(ev CameraEvent) {
	if r.o.OnCamera != nil {
		r.o.OnCamera(ev)
	}
}

// cameraEvent is a camera publication's CameraPublished event.
func cameraEvent(pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) CameraEvent {
	ev := CameraEvent{Kind: CameraPublished, SID: pub.SID(), Identity: rp.Identity(), Codec: pub.MimeType(),
		Muted: pub.IsMuted()}
	if ti := pub.TrackInfo(); ti != nil {
		layers := ti.Layers
		if len(ti.Codecs) > 0 && len(ti.Codecs[0].Layers) > 0 {
			layers = ti.Codecs[0].Layers // the per-codec list; the top one is its legacy copy
		}
		for _, l := range layers {
			ev.Layers = append(ev.Layers, Layer{Width: int(l.Width), Height: int(l.Height), Bitrate: int(l.Bitrate)})
		}
	}
	return ev
}

// cameraTrack is the part of *webrtc.TrackRemote a camera reader uses.
type cameraTrack interface {
	packetSource
	Codec() webrtc.RTPCodecParameters
	SSRC() webrtc.SSRC
}

// cameraReader is the reader of t, a subscribed camera track: VP8 into its assembler,
// which asks for key frames on w with t's SSRC, or nil for a track the room does not
// read. w is the track's own receiver transport: a PLI there works with one
// PeerConnection or two, unlike RemoteParticipant.WritePLI ([lk] §5).
func (r *Room) cameraReader(rt RemoteTrack, t cameraTrack, w rtcpWriter, log zerolog.Logger) *reader {
	r.mu.Lock()
	c := r.cams[rt.TrackSID]
	var since time.Time
	if c != nil {
		since = c.subscribedAt
	}
	r.mu.Unlock()
	switch codec := t.Codec().MimeType; {
	case c == nil:
		return nil
	case !strings.EqualFold(codec, webrtc.MimeTypeVP8):
		log.Warn().Str("codec", codec).Msg("ignoring camera track with a codec we cannot read")
		return nil
	}
	return newCameraReader(rt, t, newAssembler(c, since, pliOn(w, uint32(t.SSRC())), log))
}

// newAssembler is a camera reader's assembler: whole frames to cam, PLIs through pli.
func newAssembler(cam *remoteCamera, since time.Time, pli func() error, log zerolog.Logger) *media.VP8Assembler {
	a := media.NewVP8Assembler()
	a.Deliver, a.Paused, a.WantKey = cam.deliver, cam.paused, &cam.wantKey
	a.PLI, a.Since, a.Log, a.Name = pli, since, log, "remote camera"
	return a
}

// rtcpWriter is the part of a receiver's transport a PLI needs.
type rtcpWriter interface {
	WriteRTCP(pkts []rtcp.Packet) (int, error)
}

// pliOn is a PLI for the track ssrc on w. The SFU acts only on its downtrack's SSRC, so
// each reader asks with its own: a new subscription (D35) has a new one.
func pliOn(w rtcpWriter, ssrc uint32) func() error {
	return func() error {
		_, err := w.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{SenderSSRC: ssrc, MediaSSRC: ssrc}})
		return err
	}
}
