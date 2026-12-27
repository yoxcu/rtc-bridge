package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

type ivf struct {
	rate, scale int
	pts         []uint64
	frames      [][]byte
}

func readIVF(t *testing.T, path string) ivf {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f := ivf{rate: int(binary.LittleEndian.Uint32(b[16:])), scale: int(binary.LittleEndian.Uint32(b[20:]))}
	for o := 32; o+12 <= len(b); {
		n := int(binary.LittleEndian.Uint32(b[o:]))
		f.pts = append(f.pts, binary.LittleEndian.Uint64(b[o+4:]))
		f.frames = append(f.frames, b[o+12:o+12+n])
		o += 12 + n
	}
	if n := binary.LittleEndian.Uint32(b[24:]); n != 0 {
		t.Errorf("%s: header says %d frames, want 0 (the stage's)", path, n)
	}
	return f
}

// vp8Size is a VP8 key frame's size (the 14-bit fields after the start code 9d 01 2a).
func vp8Size(f []byte) (w, h int, ok bool) {
	if len(f) < 10 || f[0]&1 != 0 || !bytes.Equal(f[3:6], []byte{0x9d, 0x01, 0x2a}) {
		return 0, 0, false
	}
	return int(binary.LittleEndian.Uint16(f[6:]) & 0x3fff), int(binary.LittleEndian.Uint16(f[8:]) & 0x3fff), true
}

// The committed clips (scripts/make-test-video.sh vp8): the same 300 frames, 320x180 then
// 640x360 from the key frame at 150; frame-count pts at 1/20, and parity pts at 1/60 with
// flags at 37, 101 and 222 (m7-plan S0a, D25).
func TestCommittedClips(t *testing.T) {
	dir := filepath.Join("..", "..", "pkg", "media", "testdata")
	ec := readIVF(t, filepath.Join(dir, "ec-vp8-640x360.ivf"))
	par := readIVF(t, filepath.Join(dir, "vp8-parity.ivf"))
	if len(ec.frames) != 300 || !slices.EqualFunc(ec.frames, par.frames, bytes.Equal) {
		t.Fatalf("%d and %d frames, or different frames", len(ec.frames), len(par.frames))
	}
	var keys []int
	for i, f := range ec.frames {
		w, h, ok := vp8Size(f)
		if !ok {
			continue
		}
		keys = append(keys, i)
		want := [2]int{320, 180}
		if i >= 150 {
			want = [2]int{640, 360}
		}
		if [2]int{w, h} != want {
			t.Errorf("key frame %d: %dx%d, want %v", i, w, h, want)
		}
	}
	if !slices.Equal(keys, []int{0, 150}) {
		t.Errorf("key frames %v, want [0 150]", keys)
	}
	if ec.rate != 20 || ec.scale != 1 || par.rate != 60 || par.scale != 1 {
		t.Errorf("time bases %d/%d and %d/%d, want 20/1 and 60/1", ec.rate, ec.scale, par.rate, par.scale)
	}
	for i := range ec.pts {
		want := uint64(2 * i)
		if i == 37 || i == 101 || i == 222 {
			want++
		}
		if ec.pts[i] != uint64(i) || par.pts[i] != want {
			t.Fatalf("frame %d: pts %d and %d, want %d and %d", i, ec.pts[i], par.pts[i], i, want)
		}
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join("..", "..", "pkg", "media", "testdata", "ec-vp8-640x360.ivf")
	out := filepath.Join(dir, "out.ivf")
	if err := run(out, 20, 30, "3", []string{src + ":150:160", src + ":0:5"}); err != nil {
		t.Fatal(err)
	}
	f := readIVF(t, out)
	if len(f.frames) != 15 || !slices.Equal(f.pts[:5], []uint64{0, 2, 4, 7, 8}) || f.rate != 60 {
		t.Errorf("%d frames, pts %v, rate %d", len(f.frames), f.pts, f.rate)
	}
	for name, c := range map[string]struct {
		parity int
		flags  string
		seg    string
	}{
		"frame 0 flagged":   {30, "0", ":0:5"},
		"flags without R":   {0, "3", ":0:5"},
		"flag past the end": {30, "5", ":0:5"},
		"2R over 1000":      {501, "", ":0:5"},
		"no key frame":      {0, "", ":1:5"},
		"range past end":    {0, "", ":0:301"},
		"bad range":         {0, "", ":5:5"},
	} {
		if err := run(out, 20, c.parity, c.flags, []string{src + c.seg}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
