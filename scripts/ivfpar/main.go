// ivfpar joins frame ranges of VP8 IVF files into one IVF file, with the pts the M7
// VP8 stage writes (docs/research/m7-plan.md D25). scripts/make-test-video.sh vp8 runs
// it; neither image has python, so this is Go (go run).
//
//	go run ./scripts/ivfpar -o out.ivf [-rate 20 | -parity 30 -flags 37,101,222] in.ivf:start:end ...
//
// Without -parity the pts count frames at 1/rate. With -parity R the time base is
// 1/(2R) and frame i gets pts 2i, or 2i+1 if i is in -flags: the parity bit that
// makes D26's -force_key_frames turn exactly that frame into an IDR. Frame 0 is never
// flagged (a flagged first frame makes every later frame an IDR), and 2R stays ≤ 1000
// (AVI replaces a finer time base). Each range must start with a VP8 key frame. The file
// header is the stage's (media.IVFHeader): the first range's size, and frame count 0.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

func main() {
	out := flag.String("o", "", "output IVF file")
	rate := flag.Int("rate", 20, "frame-count pts: frames per second")
	parity := flag.Int("parity", 0, "parity pts at this R (time base 1/2R); 0 = frame-count pts")
	flags := flag.String("flags", "", "with -parity: the frames to flag, comma-separated")
	flag.Parse()
	if err := run(*out, *rate, *parity, *flags, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, "ivfpar:", err)
		os.Exit(1)
	}
}

func run(out string, rate, parity int, flagList string, segs []string) error {
	if out == "" || len(segs) == 0 {
		return errors.New("usage: ivfpar -o out.ivf [-rate N | -parity R -flags a,b] in.ivf:start:end ...")
	}
	flagged := map[int]bool{}
	for _, s := range strings.Split(flagList, ",") {
		if s == "" {
			continue
		}
		i, err := strconv.Atoi(s)
		if err != nil || i <= 0 || parity == 0 {
			return fmt.Errorf("-flags %q: want frame numbers > 0, with -parity", flagList)
		}
		flagged[i] = true
	}
	timeBase := rate
	if parity != 0 {
		if timeBase = 2 * parity; parity < 0 || timeBase > 1000 {
			return fmt.Errorf("-parity %d: want 0 < 2R ≤ 1000", parity)
		}
	}
	var frames [][]byte
	var w, h int
	for _, seg := range segs {
		f, ww, hh, err := segment(seg)
		if err != nil {
			return err
		}
		if frames == nil {
			w, h = ww, hh
		}
		frames = append(frames, f...)
	}
	for i := range flagged {
		if i >= len(frames) {
			return fmt.Errorf("-flags: frame %d, but there are %d frames", i, len(frames))
		}
	}
	b := media.IVFHeader(w, h, timeBase)
	for i, f := range frames {
		pts := uint64(i)
		if parity != 0 {
			pts = 2 * pts
			if flagged[i] {
				pts++
			}
		}
		b = media.AppendIVF(b, pts, f)
	}
	if err := os.WriteFile(out, b, 0o644); err != nil {
		return err
	}
	fmt.Printf("%s: %d frames, time base 1/%d, flagged %v\n", out, len(frames), timeBase, keys(flagged, len(frames)))
	return nil
}

// segment reads frames [start, end) of an IVF file, and the file's size fields.
func segment(seg string) (frames [][]byte, w, h int, err error) {
	parts := strings.Split(seg, ":")
	if len(parts) != 3 {
		return nil, 0, 0, fmt.Errorf("%q: want file:start:end", seg)
	}
	start, err1 := strconv.Atoi(parts[1])
	end, err2 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || start < 0 || end <= start {
		return nil, 0, 0, fmt.Errorf("%q: bad frame range", seg)
	}
	b, err := os.ReadFile(parts[0])
	if err != nil {
		return nil, 0, 0, err
	}
	clip, err := media.ParseIVF(b)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("%s: %w", parts[0], err)
	}
	all := clip.Frames
	if end > len(all) {
		return nil, 0, 0, fmt.Errorf("%q: the file has %d frames", seg, len(all))
	}
	if !all[start].Key() {
		return nil, 0, 0, fmt.Errorf("%q: frame %d is not a VP8 key frame", seg, start)
	}
	for _, f := range all[start:end] {
		frames = append(frames, f.Data)
	}
	return frames, clip.W, clip.H, nil
}

func keys(m map[int]bool, n int) []int {
	var k []int
	for i := range n {
		if m[i] {
			k = append(k, i)
		}
	}
	return k
}
