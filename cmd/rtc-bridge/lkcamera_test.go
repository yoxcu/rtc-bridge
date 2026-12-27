package main

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// fakeCameraRoom records lkCamera's calls.
type fakeCameraRoom struct {
	calls []string
	out   func(media.VideoFrame)
}

func (f *fakeCameraRoom) SubscribeCamera(sid string, out func(media.VideoFrame)) {
	f.calls, f.out = append(f.calls, "subscribe "+sid), out
}

func (f *fakeCameraRoom) CameraKeyframe(sid string) { f.calls = append(f.calls, "keyframe "+sid) }

// lk-test receives the first VP8 camera, skips others, keeps it through a mute and takes
// the next one when it is unpublished.
func TestLKCameraPicks(t *testing.T) {
	c, err := newLKCamera("", zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	room := &fakeCameraRoom{}
	c.room = room
	now := time.Unix(1000, 0)
	for _, ev := range []lk.CameraEvent{
		{Kind: lk.CameraPublished, SID: "TR_H", Codec: "video/H264"},
		{Kind: lk.CameraPublished, SID: "TR_A", Codec: "video/VP8"},
		{Kind: lk.CameraPublished, SID: "TR_B", Codec: "video/vp8", Muted: true},
		{Kind: lk.CameraMuted, SID: "TR_A"},
	} {
		c.event(ev)
	}
	c.events(now)
	c.event(lk.CameraEvent{Kind: lk.CameraUnpublished, SID: "TR_A"})
	c.events(now)
	c.event(lk.CameraEvent{Kind: lk.CameraUnpublished, SID: "TR_H"})
	c.events(now)
	if want := []string{"subscribe TR_A", "subscribe TR_B"}; !slices.Equal(room.calls, want) || c.mutes != 1 ||
		!c.muted["TR_B"] {
		t.Fatalf("calls %q, mutes %d, muted %v; want %q, 1 and TR_B", room.calls, c.mutes, c.muted, want)
	}
	ls := []lk.Layer{{Width: 320, Height: 180, Bitrate: 160000}, {Width: 640, Height: 360, Bitrate: 450000}}
	if got := layers(ls); got != "320x180@160k 640x360@450k" {
		t.Fatalf("layers %q", got)
	}
}

// Every cameraAskEvery after forwarding, while unmuted, lk-test asks for a key frame and
// times the key frame that answers, as the browser's PLI latency only if pkg/lk sent a
// PLI since the request; a request still open at the next one is unanswered, and a
// mute voids it (the unmute's key frame is no answer). After an unmute it waits
// cameraAskQuiet (the SFU's PLI throttle).
func TestLKCameraAsks(t *testing.T) {
	c, _ := newLKCamera("", zerolog.Nop())
	room := &fakeCameraRoom{}
	c.room = room
	t0 := time.Unix(1000, 0)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	c.event(lk.CameraEvent{Kind: lk.CameraPublished, SID: "TR_A", Codec: "video/VP8"})
	c.events(t0)
	keyframes := func() int {
		return len(slices.DeleteFunc(slices.Clone(room.calls), func(s string) bool { return !strings.HasPrefix(s, "keyframe") }))
	}
	room.out(media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 10, 0), At: at(200)})
	for s := 1; s <= 4; s++ {
		c.second(at(1000*s), lk.CameraStats{Frames: 20})
	}
	if keyframes() != 0 {
		t.Fatalf("asked before %v: %q", cameraAskEvery, room.calls)
	}
	c.second(at(5000), lk.CameraStats{Frames: 20}) // request 1
	room.out(media.VideoFrame{Codec: media.VP8, At: at(5050), AU: []byte{1}})
	room.out(media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 10, 0), At: at(5120)})
	c.second(at(6000), lk.CameraStats{Frames: 20, PLIs: 1}) // answered after a PLI
	c.second(at(10000), lk.CameraStats{Frames: 20})         // request 2, never answered
	c.second(at(15000), lk.CameraStats{Frames: 20})         // request 3
	room.out(media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 10, 0), At: at(15010)})
	c.second(at(16000), lk.CameraStats{Frames: 20}) // answered with no PLI: on its way
	c.second(at(20000), lk.CameraStats{Frames: 20}) // request 4, voided by the mute
	c.event(lk.CameraEvent{Kind: lk.CameraMuted, SID: "TR_A"})
	c.events(at(20500))
	c.second(at(25000), lk.CameraStats{})
	c.event(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "TR_A"})
	c.events(at(50000))
	room.out(media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 320, 180, 10, 0), At: at(50100)})
	c.second(at(51000), lk.CameraStats{Frames: 20, KeyFrames: 1, W: 320, H: 180}) // inside cameraAskQuiet
	if keyframes() != 4 {
		t.Fatalf("asked %v after the unmute: %q", time.Second, room.calls)
	}
	c.second(at(52000), lk.CameraStats{}) // request 5
	if keyframes() != 5 || c.answered != 1 || c.maxAnswer != 120*time.Millisecond || c.early != 1 || c.unanswered != 1 {
		t.Fatalf("calls %q, answered %d (longest %v), early %d, unanswered %d", room.calls, c.answered, c.maxAnswer,
			c.early, c.unanswered)
	}
	v := c.verdict()
	if !v.OK() || !strings.Contains(v[0].What, "220 (1 key frames, sizes 640x360 320x180)") || c.total.W != 320 {
		t.Fatalf("verdict %+v, size %dx%d", v, c.total.W, c.total.H)
	}
	if empty, _ := newLKCamera("", zerolog.Nop()); empty.verdict().OK() {
		t.Fatal("a run without a camera passes")
	}
}

// The recording is an IVF file with the first frame's size, the frame count and arrival
// pts in ms.
func TestLKCameraIVF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cam.ivf")
	c, err := newLKCamera(path, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	c.room = &fakeCameraRoom{}
	t0 := time.Unix(1000, 0)
	c.frame(media.VideoFrame{Codec: media.VP8, AU: vp8test.Frame(true, 640, 360, 13, 7), At: t0})
	c.frame(media.VideoFrame{Codec: media.VP8, AU: []byte{1}, At: t0.Add(52 * time.Millisecond)})
	c.close()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	le16, le32 := binary.LittleEndian.Uint16, binary.LittleEndian.Uint32
	if len(b) != 32+12+13+12+1 || string(b[:4]) != "DKIF" || string(b[8:12]) != "VP80" || le16(b[12:]) != 640 ||
		le16(b[14:]) != 360 || le32(b[16:]) != 1000 || le32(b[24:]) != 2 {
		t.Fatalf("header % x", b[:min(32, len(b))])
	}
	if le32(b[32:]) != 13 || binary.LittleEndian.Uint64(b[36:]) != 0 || le32(b[57:]) != 1 || binary.LittleEndian.Uint64(b[61:]) != 52 {
		t.Fatalf("frames % x", b[32:])
	}
}
