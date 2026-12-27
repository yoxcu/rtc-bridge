package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The M7 phone clips (scripts/make-test-video.sh m7 and edges; docs/m7.md block 1a): their frame
// counts, an IDR with its SPS and PPS only where a clip or segment starts, no SEI, the
// sizes, and Constrained Baseline level 3.1 (the SPS's first bytes after the start code:
// NAL header, profile_idc 66, constraint_set1, level_idc 31). wa-test loads them with
// -play-video, so newVideoProbe must take them.
func TestM7Clips(t *testing.T) {
	type segment struct{ frames, w, h int }
	for _, c := range []struct {
		name string
		fps  int
		segs []segment
	}{
		{"w360p20.h264", 20, []segment{{80, 640, 360}}},
		{"w480p30.h264", 30, []segment{{120, 640, 480}}},
		{"portrait.h264", 15, []segment{{60, 360, 640}}},
		{"sizes.h264", 15, []segment{{30, 640, 360}, {30, 640, 480}, {30, 360, 640}}},
		{"edges-w.h264", 15, []segment{{60, 640, 360}}},
		{"edges-p.h264", 15, []segment{{60, 360, 640}}},
	} {
		path := filepath.Join("testdata", c.name)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		aus := media.SplitAccessUnits(data)
		i := 0
		for _, s := range c.segs {
			for j := range s.frames {
				if i >= len(aus) {
					t.Fatalf("%s: %d access units, want more", c.name, len(aus))
				}
				au, want := aus[i], []byte{1}
				if j == 0 {
					want = []byte{7, 8, 5}
					if w, h, ok := media.VideoSize(au); !ok || w != s.w || h != s.h {
						t.Errorf("%s frame %d: %dx%d, want %dx%d", c.name, i, w, h, s.w, s.h)
					}
					if len(au) < 8 || au[4]&0x1f != 7 || au[5] != 66 || au[6]&0x40 == 0 || au[7] != 31 {
						t.Errorf("%s frame %d: not Constrained Baseline level 3.1 (SPS % x)", c.name, i, au[4:min(len(au), 8)])
					}
				}
				if types := media.NALTypes(au); !slices.Equal(types, want) {
					t.Errorf("%s frame %d: NAL types %v, want %v", c.name, i, types, want)
				}
				if media.KeyFrame(au) != rtp.AUHasIDR(au) {
					t.Errorf("%s frame %d: KeyFrame and meowcaller disagree", c.name, i)
				}
				i++
			}
		}
		if i != len(aus) {
			t.Errorf("%s: %d access units, want %d", c.name, len(aus), i)
		}
		p, err := newVideoProbe(filepath.Join(t.TempDir(), "rx.h264"), path, c.fps, os.ReadFile, zerolog.Nop())
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		p.close()
	}
}
