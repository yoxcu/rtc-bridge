package lk

import (
	"slices"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// camRoom is a Room with fake remote publications, recording OnCamera's events.
func camRoom(pubs ...remotePublication) (*Room, *[]CameraEvent) {
	var events []CameraEvent
	r := &Room{o: Options{Log: zerolog.Nop(), OnCamera: func(ev CameraEvent) { events = append(events, ev) }},
		remote: &fakeRemote{pubs: pubs, conn: true}}
	return r, &events
}

func kinds(events []CameraEvent) []string {
	var s []string
	for _, ev := range events {
		s = append(s, ev.Kind.String()+" "+ev.SID)
	}
	return s
}

// Every camera publication is reported once, with its codec (non-VP8 cameras too, for
// the caller's refusal) and its mute state, then its mute changes, and its end by
// unpublish or by its participant's leave. The same SID published again (an SDK restart
// that ran OnRestarting) before the old session's leave is reported unpublished and
// published again, as it is when the leave comes first, and the late leave takes nothing.
func TestCameraEvents(t *testing.T) {
	a := &fakeRemotePub{sid: "TR_A", kind: lksdk.TrackKindVideo}
	b := &fakeRemotePub{sid: "TR_B", kind: lksdk.TrackKindVideo}
	r, events := camRoom(a, b)
	alice, bob := new(int), new(int) // two participants
	r.cameraPublished(a, alice, CameraEvent{Kind: CameraPublished, SID: "TR_A", Codec: "video/VP8", Muted: true})
	r.cameraPublished(b, bob, CameraEvent{Kind: CameraPublished, SID: "TR_B", Codec: "video/H264"})
	r.cameraMuted("TR_A", "", true) // no change
	r.cameraMuted("TR_A", "", false)
	r.cameraMuted("TR_X", "", true) // not a camera
	r.camerasGone("", func(sid string, _ *remoteCamera) bool { return sid == "TR_B" })
	r.camerasGone("", func(_ string, c *remoteCamera) bool { return c.owner == bob }) // gone already
	// The restart: alice's new participant publishes again before the old one's leave runs.
	alice2 := new(int)
	r.cameraPublished(a, alice2, CameraEvent{Kind: CameraPublished, SID: "TR_A"})
	r.camerasGone("", func(_ string, c *remoteCamera) bool { return c.owner == alice }) // the restart's, late
	r.camerasGone("", func(_ string, c *remoteCamera) bool { return c.owner == alice2 })
	want := []string{"published TR_A", "published TR_B", "unmuted TR_A", "unpublished TR_B",
		"unpublished TR_A", "published TR_A", "unpublished TR_A"}
	if got := kinds(*events); !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	if e := *events; e[0].Codec != "video/VP8" || e[1].Codec != "video/H264" || e[2].Codec != "" ||
		!e[0].Muted || e[1].Muted || e[5].Muted {
		t.Fatalf("codecs and mutes %+v", e)
	}
}

// SubscribeCamera sends the quality before the subscribe (D23); PauseCamera disables
// without unsubscribing and stops the frames; a resume enables first.
func TestSubscribeCamera(t *testing.T) {
	a := &fakeRemotePub{sid: "TR_A", kind: lksdk.TrackKindVideo}
	b := &fakeRemotePub{sid: "TR_B", kind: lksdk.TrackKindVideo}
	r, _ := camRoom(a, b)
	r.cameraPublished(a, nil, CameraEvent{Kind: CameraPublished, SID: "TR_A"})
	r.cameraPublished(b, nil, CameraEvent{Kind: CameraPublished, SID: "TR_B"})
	out := func(media.VideoFrame) {}

	r.SubscribeCamera("TR_A", out)
	if got := a.calls(); !slices.Equal(got, []string{"quality MEDIUM", "subscribe"}) {
		t.Fatalf("subscribe: %q", got)
	}
	r.PauseCamera("TR_A")
	if got := a.calls()[2:]; !slices.Equal(got, []string{"disable"}) || r.cams["TR_A"].out != nil {
		t.Fatalf("pause: %q", got)
	}
	r.SubscribeCamera("TR_B", out)
	r.SubscribeCamera("TR_A", out)
	if got := a.calls()[3:]; !slices.Equal(got, []string{"enable", "quality MEDIUM", "subscribe"}) {
		t.Fatalf("resume: %q", got)
	}
	r.PauseCamera("TR_X")
	r.SubscribeCamera("TR_X", out) // unknown: ignored

	// The same SID again after a restart that ran OnRestarting: a new camera, which
	// only a new SubscribeCamera subscribes.
	r.cameraPublished(a, nil, CameraEvent{Kind: CameraPublished, SID: "TR_A"})
	if r.wanted(a) {
		t.Fatal("a camera published again is still subscribed")
	}
}

// SetCameraLow before the subscribe makes the first frame LOW's; later it sends the quality
// alone, only on a change, and a re-assert and a resume keep it. A camera published again
// starts at MEDIUM.
func TestSetCameraLow(t *testing.T) {
	a := &fakeRemotePub{sid: "TR_A", kind: lksdk.TrackKindVideo}
	r, _ := camRoom(a)
	r.cameraPublished(a, nil, CameraEvent{Kind: CameraPublished, SID: "TR_A"})
	n := 0
	want := func(what string, calls ...string) {
		t.Helper()
		got := a.calls()[n:]
		n += len(got)
		if !slices.Equal(got, calls) {
			t.Fatalf("%s: %q, want %q", what, got, calls)
		}
	}
	out := func(media.VideoFrame) {}
	r.SetCameraLow("TR_A", true)
	want("before the subscribe")
	r.SubscribeCamera("TR_A", out)
	want("subscribe", "quality LOW", "subscribe")
	r.SetCameraLow("TR_A", true)
	want("no change")
	r.callbacks().OnReconnected()
	r.wg.Wait()
	want("re-assert", "quality LOW", "subscribe")
	r.SetCameraLow("TR_A", false)
	want("up", "quality MEDIUM")
	r.SetCameraLow("TR_A", true)
	want("down", "quality LOW")
	r.PauseCamera("TR_A")
	r.SubscribeCamera("TR_A", out)
	want("resume", "disable", "enable", "quality LOW", "subscribe")
	r.SetCameraLow("TR_X", true) // unknown: ignored

	r.cameraPublished(a, nil, CameraEvent{Kind: CameraPublished, SID: "TR_A"})
	r.SubscribeCamera("TR_A", out)
	want("published again", "quality MEDIUM", "subscribe")
}

// OnReconnected subscribes the cameras of SubscribeCamera again with their settings
// first, a paused one too (its settings say disabled), and no other camera; so does a
// camera reader's EOF while connected.
func TestReassertCameras(t *testing.T) {
	sub := &fakeRemotePub{sid: "TR_S", kind: lksdk.TrackKindVideo}
	paused := &fakeRemotePub{sid: "TR_P", kind: lksdk.TrackKindVideo}
	other := &fakeRemotePub{sid: "TR_O", kind: lksdk.TrackKindVideo}
	r, _ := camRoom(sub, paused, other)
	for _, p := range []*fakeRemotePub{sub, paused, other} {
		r.cameraPublished(p, nil, CameraEvent{Kind: CameraPublished, SID: p.sid})
	}
	r.SubscribeCamera("TR_S", func(media.VideoFrame) {})
	r.SubscribeCamera("TR_P", func(media.VideoFrame) {})
	r.PauseCamera("TR_P")
	n := len(paused.calls())

	r.callbacks().OnReconnected()
	r.wg.Wait()
	if got := sub.calls()[2:]; !slices.Equal(got, []string{"quality MEDIUM", "subscribe"}) {
		t.Fatalf("re-assert: %q", got)
	}
	if got := paused.calls()[n:]; !slices.Equal(got, []string{"quality MEDIUM", "subscribe"}) || paused.IsEnabled() {
		t.Fatalf("re-assert of the paused camera: %q", got)
	}
	if got := other.calls(); len(got) != 0 {
		t.Fatalf("a camera nobody subscribed: %q", got)
	}

	rd := newCameraReader(RemoteTrack{TrackSID: "TR_S"}, newFakeSource(nil), newAssembler(r.cams["TR_S"], r.cams["TR_S"].subscribedAt,
		func() error { return nil }, zerolog.Nop()))
	if !r.add(rd) {
		t.Fatal("add refused")
	}
	r.ended(rd, sub, rd.run(), zerolog.Nop())
	if got := sub.calls()[4:]; !slices.Equal(got, []string{"quality MEDIUM", "subscribe"}) {
		t.Fatalf("after EOF: %q", got)
	}
}

// fakeRTCP records the media SSRCs of the PLIs written on it.
type fakeRTCP struct{ plis []uint32 }

func (f *fakeRTCP) WriteRTCP(pkts []rtcp.Packet) (int, error) {
	for _, p := range pkts {
		if pli, ok := p.(*rtcp.PictureLossIndication); ok && pli.SenderSSRC == pli.MediaSSRC {
			f.plis = append(f.plis, pli.MediaSSRC)
		}
	}
	return 0, nil
}

// fakeCameraTrack is a camera TrackRemote with its scripted packets.
type fakeCameraTrack struct {
	*fakeSource
	codec string
	ssrc  webrtc.SSRC
}

func (f *fakeCameraTrack) Codec() webrtc.RTPCodecParameters {
	return webrtc.RTPCodecParameters{RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: f.codec}}
}

func (f *fakeCameraTrack) SSRC() webrtc.SSRC { return f.ssrc }

// A new subscription of a subscribed camera (an SDK restart, D35) is a new reader: it
// stops the old one, starts with a new Reorder and assembler (the new sequence base;
// dropping until a key frame), asks for that key frame with its own track's SSRC, and
// hands its frames to the same out. A camera track that is not VP8 gets no reader.
func TestCameraNewReader(t *testing.T) {
	pub := &fakeRemotePub{sid: "TR_S", kind: lksdk.TrackKindVideo}
	r, _ := camRoom(pub)
	r.cameraPublished(pub, nil, CameraEvent{Kind: CameraPublished, SID: "TR_S"})
	var frames []media.VideoFrame
	r.SubscribeCamera("TR_S", func(f media.VideoFrame) { frames = append(frames, f) })
	rt := RemoteTrack{Identity: "@a:hs:DEV", TrackSID: "TR_S"}
	var w fakeRTCP // the transport both subscriptions share (one PeerConnection)
	if r.cameraReader(rt, &fakeCameraTrack{newFakeSource(nil), "video/H264", 3}, &w, zerolog.Nop()) != nil {
		t.Fatal("a reader for an H.264 camera track")
	}

	s := &vp8Stream{t: t}
	s.frame(0, 0, vp8test.Frame(true, 640, 360, 2000, 1), 2)
	s.frame(50*time.Millisecond, 4500, vp8test.Frame(false, 0, 0, 500, 2), 1)
	old := r.cameraReader(rt, &fakeCameraTrack{newFakeSource(s.q), "video/VP8", 1}, &w, zerolog.Nop())
	if !r.add(old) || old.run() != nil {
		t.Fatal("the old reader")
	}

	s = &vp8Stream{t: t, seq: 30000} // the SFU's new downtrack: its stream goes on with a P frame
	s.frame(0, 900000, vp8test.Frame(false, 0, 0, 500, 3), 1)
	s.frame(30*time.Millisecond, 904500, vp8test.Frame(true, 640, 360, 2000, 4), 2)
	cur := r.cameraReader(rt, &fakeCameraTrack{newFakeSource(s.q), "video/VP8", 2}, &w, zerolog.Nop())
	if !r.add(cur) || !old.wasStopped() {
		t.Fatal("the new reader did not replace the old one")
	}
	if err := cur.run(); err != nil {
		t.Fatal(err)
	}
	if got := describe(frames); got != "k640x360@0 p@4500 k640x360@904500" {
		t.Fatalf("frames %q", got)
	}
	if !slices.Equal(w.plis, []uint32{2}) {
		t.Fatalf("PLIs for the SSRCs %v, want one for the new track's, 2", w.plis)
	}
}
