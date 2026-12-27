//go:build e2e

package e2evideo

import (
	"bytes"
	"fmt"
	"os/exec"
	"sync"
	"testing"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

var h264Clips = struct {
	sync.Mutex
	m map[string][][]byte
}{m: map[string][][]byte{}}

// H264Clip encodes ffmpeg's lavfi source to a clip shaped as MainClip's: 120 access units at
// FPS, IDRs with SPS and PPS at 0 and 60. Each source is encoded once per test binary.
func H264Clip(t testing.TB, source string) [][]byte {
	t.Helper()
	h264Clips.Lock()
	defer h264Clips.Unlock()
	if c, ok := h264Clips.m[source]; ok {
		return c
	}
	out, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", source, "-frames:v", "120",
		"-c:v", "libx264", "-threads", "1", "-profile:v", "main", "-pix_fmt", "yuv420p", "-preset", "veryfast", "-bf", "0", "-g", "60",
		"-keyint_min", "60", "-sc_threshold", "0", "-b:v", "600k", "-maxrate", "600k", "-bufsize", "600k",
		"-x264-params", "repeat-headers=1", "-f", "h264", "pipe:1").Output()
	if err != nil {
		t.Fatalf("encoding %q: %v", source, err)
	}
	c := media.SplitAccessUnits(out)
	if len(c) != 120 || !media.KeyFrame(c[0]) || media.KeyFrame(c[59]) || !media.KeyFrame(c[60]) {
		t.Fatalf("clip of %q: %d access units", source, len(c))
	}
	h264Clips.m[source] = c
	return c
}

// ColourClip is an H264Clip of 320x240 in person n's (1 to 7) colour, which has red, green
// and blue by n's bits, with a black half: the bottom one, or if sideways the right one, so
// that a clockwise quarter turn brings the colour to the top.
func ColourClip(t testing.TB, n int, sideways bool) [][]byte {
	t.Helper()
	black := "x=0:y=ih/2:w=iw:h=ih/2"
	if sideways {
		black = "x=iw/2:y=0:w=iw/2:h=ih"
	}
	level := func(bit int) int { return 0xe0 * (n >> bit & 1) }
	return H264Clip(t, fmt.Sprintf("color=c=0x%02x%02x%02x:s=320x240:r=%d,drawbox=%s:color=black:t=fill",
		level(0), level(1), level(2), FPS, black))
}

// Shows reads the last picture of units, a tile's from a key frame on: whose colour (0: no
// ColourClip's) its top half has over a black bottom half, and its size.
func Shows(t testing.TB, units []Unit, path string) (n, w, h int) {
	t.Helper()
	_, w, h = Probe(t, units, path)
	out, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", "h264", "-i", path,
		"-vf", "scale=2:2:flags=area", "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1").Output()
	if err != nil || len(out) < 12 {
		t.Fatalf("decoding %s: %d bytes, %v", path, len(out), err)
	}
	p := out[len(out)-12:]
	if !bytes.Equal(mask(p[0:3]), mask(p[3:6])) || !bytes.Equal(mask(p[6:12]), make([]byte, 6)) {
		return 0, w, h
	}
	for bit, on := range mask(p[0:3]) {
		n |= int(on) << bit
	}
	return n, w, h
}

func mask(rgb []byte) []byte {
	out := make([]byte, len(rgb))
	for i, v := range rgb {
		if v > 0x70 {
			out[i] = 1
		}
	}
	return out
}
