package rotate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The tests with the real ffmpeg (m6-plan §14.8): skipped without ffmpeg, the codec's
// encoder or its transpose filter (the standalone image's build stage has none of them).

// encoder is ffmpeg's encoder for codec, format its name for the frames in a file.
func encoder(codec media.VideoCodec) string { return [...]string{"libx264", "libvpx"}[codec] }
func format(codec media.VideoCodec) string  { return [...]string{"h264", "ivf"}[codec] }

// realFFmpeg skips the test unless ffmpeg can run codec's command line.
func realFFmpeg(t *testing.T, codec media.VideoCodec) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg")
	}
	for what, args := range map[string][]string{" " + encoder(codec) + " ": {"-encoders"}, " transpose ": {"-filters"}} {
		out, err := exec.Command("ffmpeg", append([]string{"-hide_banner"}, args...)...).Output()
		if err != nil || !bytes.Contains(out, []byte(what)) {
			t.Skipf("ffmpeg without%s", what)
		}
	}
}

// timedSink records each frame with its arrival.
type timedSink struct {
	sink
	at []time.Time
}

func (k *timedSink) WriteVideo(f media.VideoFrame) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.frames = append(k.frames, f)
	k.at = append(k.at, time.Now())
}

// rotateClip runs aus through a stage with the real ffmpeg, with orientation o, every
// 15 ms (faster than WhatsApp's 67 ms, slower than one frame through ffmpeg; VP8, which is
// slower to encode, every 30 ms), and returns what came out, its latencies (WriteVideo → the sink) and the stage's stats.
func rotateClip(t *testing.T, codec media.VideoCodec, aus [][]byte, o int) ([]media.VideoFrame, []time.Duration, Stats) {
	t.Helper()
	out := &timedSink{}
	var logs logBuf
	s := New(out, nil, zerolog.New(&logs))
	defer s.Close()
	sent := map[uint32]time.Time{}
	every := 15 * time.Millisecond
	if codec == media.VP8 {
		every *= 2
	}
	for i, au := range aus {
		rtp := uint32(6000 * (i + 1))
		sent[rtp] = time.Now()
		s.WriteVideo(media.VideoFrame{Codec: codec, AU: au, RTPTime: rtp, At: time.Now(), Orientation: o})
		time.Sleep(every)
	}
	waitFor(t, "every frame out of ffmpeg", func() bool { return len(out.got()) == len(aus) })
	st := s.Take()
	if st.Failed || st.Dropped != 0 {
		t.Fatalf("stats %+v; logs:\n%s", st, logs.String())
	}
	out.mu.Lock()
	defer out.mu.Unlock()
	var lat []time.Duration
	for i, f := range out.frames {
		if want := uint32(6000 * (i + 1)); f.RTPTime != want || f.Codec != codec || f.Orientation != 0 {
			t.Fatalf("output %d: %s, RTP time %d orientation %d, want %s, %d and 0", i, f.Codec, f.RTPTime, f.Orientation,
				codec, want)
		}
		lat = append(lat, out.at[i].Sub(sent[f.RTPTime]))
	}
	return slices.Clone(out.frames), lat, st
}

func mainClip(t *testing.T) [][]byte {
	t.Helper()
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) != 120 {
		t.Fatalf("the Main clip has %d access units", len(aus))
	}
	return aus
}

// save writes frames, all of one codec, as a file for ffmpeg's demuxer format(codec).
func save(t *testing.T, frames []media.VideoFrame) string {
	t.Helper()
	var raw []byte
	if frames[0].Codec == media.VP8 {
		w, h, _ := frames[0].Size()
		raw = media.IVFHeader(w, h, vp8Rate)
	}
	for i, f := range frames {
		if f.Codec == media.VP8 {
			raw = media.AppendIVF(raw, uint64(i), f.AU)
		} else {
			raw = append(raw, f.AU...)
		}
	}
	path := filepath.Join(t.TempDir(), "rotated."+format(frames[0].Codec))
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// The Main clip turned clockwise: 120 in, 120 out with the input's times, Constrained
// Baseline 212x320 that decodes without an error, an IDR with SPS+PPS at the input's
// IDRs (0, 60) and at least every 15 frames, ≤ 20 ms per frame (median).
func TestRealMainClip(t *testing.T) {
	realFFmpeg(t, media.H264)
	frames, lat, st := rotateClip(t, media.H264, mainClip(t), 1)
	if st.Starts != 1 || st.Frames != 120 {
		t.Errorf("stats %+v", st)
	}
	var keys []int
	for i, f := range frames {
		if media.KeyFrame(f.AU) {
			keys = append(keys, i)
			if !media.HasParameterSets(f.AU) {
				t.Errorf("output IDR %d without SPS+PPS: %v", i, media.NALTypes(f.AU))
			}
		}
	}
	if !slices.Contains(keys, 0) || !slices.Contains(keys, 60) {
		t.Errorf("output IDRs at %v, want 0 and 60 among them", keys)
	}
	for i := 1; i < len(keys); i++ {
		if keys[i]-keys[i-1] > gop {
			t.Errorf("output IDRs at %v: more than %d frames apart", keys, gop)
			break
		}
	}
	if last := keys[len(keys)-1]; len(frames)-last > gop {
		t.Errorf("output IDRs at %v", keys)
	}
	path := save(t, frames)
	out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", "v", "-show_entries",
		"stream=profile,width,height", "-of", "json", path).Output()
	if err != nil {
		t.Fatal(err)
	}
	var probe struct {
		Streams []struct {
			Profile       string
			Width, Height int
		}
	}
	if err := json.Unmarshal(out, &probe); err != nil || len(probe.Streams) != 1 {
		t.Fatalf("ffprobe: %s (%v)", out, err)
	}
	if p := probe.Streams[0]; p.Profile != "Constrained Baseline" || p.Width != 212 || p.Height != 320 {
		t.Errorf("ffprobe: %+v, want Constrained Baseline 212x320", p)
	}
	if n, errs := decode(t, media.H264, path); errs != "" || n != 120 {
		t.Errorf("decoded %d frames; errors: %s", n, errs)
	}
	slices.Sort(lat)
	t.Logf("IDRs at %v; latency median %v, max %v", keys, lat[len(lat)/2].Round(100*time.Microsecond),
		lat[len(lat)-1].Round(100*time.Microsecond))
	if med := lat[len(lat)/2]; med > 20*time.Millisecond {
		t.Errorf("median latency %v, want ≤ 20 ms", med)
	}
}

// decode decodes a file of save, stopping at the first error, and returns the frame
// count and ffmpeg's errors ("" for a clean decode).
func decode(t *testing.T, codec media.VideoCodec, path string) (int, string) {
	t.Helper()
	cmd := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-xerror", "-f", format(codec), "-i", path,
		"-fps_mode", "passthrough", "-f", "framemd5", "-")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	n := 0
	for _, l := range strings.Split(stdout.String(), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			n++
		}
	}
	errs := strings.TrimSpace(stderr.String())
	if err != nil && errs == "" {
		errs = err.Error()
	}
	return n, errs
}

// makeClip encodes frames of lavfi source src as the far side sends them (a key frame
// every 60, no B frames; H.264 as WhatsApp's Main with SPS+PPS in front) and returns them.
func makeClip(t *testing.T, codec media.VideoCodec, src, vf string, frames int) [][]byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "clip."+format(codec))
	args := []string{"-nostdin", "-v", "error", "-f", "lavfi", "-i", src}
	if vf != "" {
		args = append(args, "-vf", vf)
	}
	args = append(args, "-frames:v", strconv.Itoa(frames), "-pix_fmt", "yuv420p", "-c:v", encoder(codec), "-g", "60")
	if codec == media.VP8 {
		args = append(args, "-deadline", "realtime", "-lag-in-frames", "0", "-b:v", "1000k")
	} else {
		args = append(args, "-profile:v", "main", "-bf", "0", "-x264-params", "repeat-headers=1")
	}
	if out, err := exec.Command("ffmpeg", append(args, "-f", format(codec), path)...).CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg: %v: %s", err, out)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var aus [][]byte
	if codec == media.VP8 {
		clip, err := media.ParseIVF(data)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range clip.Frames {
			aus = append(aus, f.Data)
		}
	} else {
		aus = media.SplitAccessUnits(data)
	}
	if len(aus) != frames || !(media.VideoFrame{Codec: codec, AU: aus[0]}).Key() {
		t.Fatalf("clip of %s: %d frames", src, len(aus))
	}
	return aus
}

// The direction of each turn, by a marker: a 64x32 picture whose top-left 16x16 block is
// white comes out with the block in the corner a clockwise turn of o quarters puts it
// in, at the turned size.
func TestRealDirections(t *testing.T) { eachCodec(t, testRealDirections) }

func testRealDirections(t *testing.T, codec media.VideoCodec) {
	realFFmpeg(t, codec)
	clip := makeClip(t, codec, "color=c=black:s=64x32:r=15", "drawbox=x=0:y=0:w=16:h=16:color=white:t=fill", 5)
	for _, tc := range []struct {
		o      int
		w, h   int
		corner string
	}{{1, 32, 64, "top-right"}, {2, 64, 32, "bottom-right"}, {3, 32, 64, "bottom-left"}} {
		frames, _, _ := rotateClip(t, codec, clip, tc.o)
		w, h, ok := frames[0].Size()
		if !ok || w != tc.w || h != tc.h {
			t.Errorf("orientation %d (%s): %dx%d, want %dx%d", tc.o, filters[tc.o], w, h, tc.w, tc.h)
			continue
		}
		gray, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", format(codec), "-i",
			save(t, frames[:1]), "-frames:v", "1", "-f", "rawvideo", "-pix_fmt", "gray", "-").Output()
		if err != nil || len(gray) != w*h {
			t.Fatalf("decoding: %d bytes, %v", len(gray), err)
		}
		at := func(x, y int) byte { return gray[y*w+x] } // the middle of each corner's 16x16 block
		corners := map[string]byte{"top-left": at(8, 8), "top-right": at(w-8, 8), "bottom-left": at(8, h-8),
			"bottom-right": at(w-8, h-8)}
		for name, v := range corners {
			if white := v > 128; white != (name == tc.corner) {
				t.Errorf("orientation %d (%s): %s is %d, want the white block in the %s", tc.o, filters[tc.o], name, v,
					tc.corner)
			}
		}
	}
}

// A size change while rotating: 30 frames at 320x212, then 30 at 480x320, turned
// clockwise: the output changes from 212x320 to 320x480 at the second clip's first IDR,
// in a second process.
func TestRealResize(t *testing.T) {
	realFFmpeg(t, media.H264)
	clip := append(mainClip(t)[:30:30], makeClip(t, media.H264, "testsrc2=size=480x320:rate=15", "", 30)...)
	frames, _, st := rotateClip(t, media.H264, clip, 1)
	if st.Starts != 2 {
		t.Errorf("stats %+v, want 2 starts", st)
	}
	for i, f := range frames {
		if !media.KeyFrame(f.AU) {
			continue
		}
		w, h, _ := media.VideoSize(f.AU)
		want := [2]int{212, 320}
		if i >= 30 {
			want = [2]int{320, 480}
		}
		if [2]int{w, h} != want {
			t.Errorf("output IDR %d: %dx%d, want %dx%d", i, w, h, want[0], want[1])
		}
	}
	if !media.KeyFrame(frames[30].AU) {
		t.Errorf("output 30 (the second clip's IDR) is no key frame: %v", media.NALTypes(frames[30].AU))
	}
}

// VP8 turned clockwise, 70 frames of 320x180 and then 10 of 480x320: every frame comes
// out, key frames exactly at the input's (0, 60, 70), at the turned sizes, the last from a
// second process; it decodes without an error, and in time for 30 fps.
func TestRealVP8(t *testing.T) {
	realFFmpeg(t, media.VP8)
	clip := append(makeClip(t, media.VP8, "testsrc2=size=320x180:rate=30", "", 70),
		makeClip(t, media.VP8, "testsrc2=size=480x320:rate=30", "", 10)...)
	frames, lat, st := rotateClip(t, media.VP8, clip, 1)
	if st.Starts != 2 || st.Frames != 80 {
		t.Errorf("stats %+v, want 2 starts and 80 frames", st)
	}
	var keys []string
	for i, f := range frames {
		if w, h, key := f.Size(); key {
			keys = append(keys, fmt.Sprintf("%d:%dx%d", i, w, h))
		}
	}
	if want := []string{"0:180x320", "60:180x320", "70:320x480"}; !slices.Equal(keys, want) {
		t.Errorf("output key frames %q, want %q", keys, want)
	}
	if n, errs := decode(t, media.VP8, save(t, frames)); errs != "" || n != 80 {
		t.Errorf("decoded %d frames; errors: %s", n, errs)
	}
	slices.Sort(lat)
	t.Logf("latency median %v, max %v", lat[len(lat)/2].Round(100*time.Microsecond), lat[len(lat)-1].Round(100*time.Microsecond))
	if med := lat[len(lat)/2]; med > 33*time.Millisecond {
		t.Errorf("median latency %v, want ≤ 33 ms", med)
	}
}
