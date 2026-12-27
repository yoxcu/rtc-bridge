package media

import (
	"bytes"
	"encoding/hex"
	"os"
	"slices"
	"testing"
)

// The test clips (scripts/make-test-video.sh). Only the WhatsApp-shaped Main one lives
// here: pkg/ is synced into the fork without cmd/, so wa-test's constrained-baseline clip
// is checked in cmd (TestTestVideoClip).
var testClips = []struct {
	path       string
	frames     int
	keyFrameAt []int
}{
	{"testdata/wa-main-320x212.h264", 120, []int{0, 60}},
}

func TestVideoClips(t *testing.T) {
	for _, c := range testClips {
		data, err := os.ReadFile(c.path)
		if err != nil {
			t.Fatal(err)
		}
		aus := SplitAccessUnits(data)
		if len(aus) != c.frames {
			t.Fatalf("%s: %d access units, want %d", c.path, len(aus), c.frames)
		}
		var keys []int
		n := 0
		for i, au := range aus {
			if !bytes.HasPrefix(au, []byte{0, 0, 0, 1}) {
				t.Errorf("%s: access unit %d does not start with a start code", c.path, i)
			}
			types := NALTypes(au)
			n += len(types)
			if !KeyFrame(au) {
				if !slices.Equal(types, []byte{nalSlice}) {
					t.Errorf("%s: access unit %d: NAL types %v, want one slice", c.path, i, types)
				}
				continue
			}
			keys = append(keys, i)
			if !slices.Equal(types, []byte{nalSPS, nalPPS, nalIDR}) {
				t.Errorf("%s: key frame %d: NAL types %v, want SPS, PPS, IDR", c.path, i, types)
			}
		}
		if !slices.Equal(keys, c.keyFrameAt) {
			t.Errorf("%s: key frames at %v, want %v", c.path, keys, c.keyFrameAt)
		}
		if all := len(NALTypes(data)); n != all {
			t.Errorf("%s: %d NAL units in the access units, %d in the clip", c.path, n, all)
		}
	}
}

// nal is a NAL unit with a 3-byte start code.
func nal(b ...byte) []byte { return append([]byte{0, 0, 1}, b...) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func TestNALTypes(t *testing.T) {
	for _, c := range []struct {
		name string
		in   []byte
		want []byte
	}{
		{"3- and 4-byte start codes", cat(nal(0x67, 1), []byte{0}, nal(0x68, 2), nal(0x65, 3)), []byte{7, 8, 5}},
		{"bytes before the first start code", cat([]byte{0x65, 1}, nal(0x41, 2)), []byte{1}},
		{"trailing zeros and empty units", cat(nal(0x41, 2, 0, 0), nal(), []byte{0, 0, 0, 1}), []byte{1}},
		{"no start code", []byte{0x65, 1, 2}, nil},
		{"empty", nil, nil},
	} {
		if got := NALTypes(c.in); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	if !KeyFrame(cat(nal(0x09, 0xf0), nal(0x65, 1))) || KeyFrame(cat(nal(0x67, 1), nal(0x41, 1))) {
		t.Error("KeyFrame disagrees with the NAL types")
	}
	if !HasParameterSets(cat(nal(0x67, 1), nal(0x68, 2), nal(0x65, 3))) || HasParameterSets(cat(nal(0x67, 1), nal(0x65, 3))) ||
		HasParameterSets(cat(nal(0x68, 2), nal(0x65, 3))) {
		t.Error("HasParameterSets disagrees with the NAL types")
	}
}

func TestSplitAccessUnits(t *testing.T) {
	sps, pps, aud := nal(0x67, 1), nal(0x68, 2), nal(0x09, 0xf0)
	idr0, idr1 := nal(0x65, 0x88), nal(0x65, 0x40) // first_mb_in_slice 0, then not 0
	p0, p1 := nal(0x41, 0x9a), nal(0x41, 0x20)
	for _, c := range []struct {
		name string
		in   []byte
		want []int // NAL units per access unit
	}{
		{"parameter sets and one slice per frame", cat(sps, pps, idr0, p0, p0), []int{3, 1, 1}},
		{"two slices per frame", cat(sps, pps, idr0, idr1, p0, p1), []int{4, 2}},
		{"access unit delimiters", cat(aud, sps, pps, idr0, aud, p0), []int{4, 2}},
		{"trailing parameter sets without a slice", cat(idr0, sps, pps), []int{1}},
		{"no slice", cat(sps, pps), nil},
	} {
		var got []int
		for _, au := range SplitAccessUnits(c.in) {
			got = append(got, len(NALTypes(au)))
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: NAL units per access unit %v, want %v", c.name, got, c.want)
		}
	}
}

// au4 is an access unit as SplitAccessUnits and Repair write it: 4-byte start codes.
func au4(nals ...[]byte) []byte {
	var out []byte
	for _, n := range nals {
		out = appendNAL(out, n)
	}
	return out
}

func TestParameterSetsRepair(t *testing.T) {
	sps, pps := []byte{0x67, 1}, []byte{0x68, 2}
	sps2, pps2 := []byte{0x67, 3}, []byte{0x68, 4}
	aud, sei, idr, p := []byte{0x09, 0xf0}, []byte{0x06, 5}, []byte{0x65, 0x88}, []byte{0x41, 0x9a}
	var ps ParameterSets
	step := func(name string, in, want []byte, wantInserted bool) {
		t.Helper()
		orig := bytes.Clone(in)
		got, inserted := ps.Repair(in)
		if !bytes.Equal(got, want) || inserted != wantInserted {
			t.Errorf("%s: % x (inserted %v), want % x (inserted %v)", name, got, inserted, want, wantInserted)
		}
		if !bytes.Equal(in, orig) {
			t.Errorf("%s: the input was written", name)
		}
	}
	step("IDR before any parameter set", au4(idr), au4(idr), false)
	step("parameter sets alone are not enough without both", au4(sps), au4(sps), false)
	step("P frame", au4(p), au4(p), false)
	step("IDR with its own", au4(sps, pps, idr), au4(sps, pps, idr), false)
	step("bare IDR", au4(idr), au4(sps, pps, idr), true)
	step("after an AUD and SEI", au4(aud, sei, idr), au4(aud, sei, sps, pps, idr), true)
	step("P frames are left alone", au4(p), au4(p), false)
	step("new parameter sets", au4(sps2, pps2, idr), au4(sps2, pps2, idr), false)
	step("the newest ones", au4(idr), au4(sps2, pps2, idr), true)
	step("own SPS, no PPS", au4(sps, idr), au4(sps, sps, pps2, idr), true)

	// Stored copies, not aliases of the caller's buffer.
	in := au4(sps2, pps, idr)
	ps.Repair(in)
	clear(in)
	if got, _ := ps.Repair(au4(idr)); !bytes.Equal(got, au4(sps2, pps, idr)) {
		t.Errorf("parameter sets alias the input: % x", got)
	}

	// 3-byte start codes in, 4-byte out when repaired.
	if got, _ := ps.Repair(nal(0x65, 0x88)); !bytes.Equal(got, au4(sps2, pps, idr)) {
		t.Errorf("3-byte start codes: % x", got)
	}
}

func TestParameterSetsRepairClip(t *testing.T) {
	data, err := os.ReadFile(testClips[0].path)
	if err != nil {
		t.Fatal(err)
	}
	aus := SplitAccessUnits(data)
	var ps ParameterSets
	for i, au := range aus {
		// Strip the second IDR's parameter sets, as a phone answering a PLI might.
		if i == 60 {
			nals := nalUnits(au)
			au = au4(nals[len(nals)-1])
		}
		got, inserted := ps.Repair(au)
		if inserted != (i == 60) || !bytes.Equal(got, aus[i]) {
			t.Fatalf("access unit %d: inserted %v, restored %v", i, inserted, bytes.Equal(got, aus[i]))
		}
	}
}

// VideoSize on SPSs x264 wrote (ffmpeg 8.0.1, one frame of testsrc2 at each size, `-f
// h264`, the SPS cut out; 99x67 scaled from 128x96): the Main clip's own, Constrained Baseline, High with its
// chroma_format_idc, 4:2:2 and 4:4:4 cropping units, and an interlaced (field) stream,
// whose height counts in field pairs; and what it cannot read.
func TestVideoSize(t *testing.T) {
	data, err := os.ReadFile(testClips[0].path)
	if err != nil {
		t.Fatal(err)
	}
	aus := SplitAccessUnits(data)
	if w, h, ok := VideoSize(aus[0]); !ok || w != 320 || h != 212 {
		t.Errorf("the Main clip's IDR: %dx%d %v, want 320x212", w, h, ok)
	}
	if _, _, ok := VideoSize(aus[1]); ok {
		t.Error("a P frame has a size")
	}
	for _, tc := range []struct {
		name, sps string
		w, h      int
	}{
		{"main 480x320", "674d4015eca0f05360220000030002000003003c1e2c5b2c", 480, 320},
		{"constrained baseline 212x320", "6742c00cd903829e7f0110000003001000000301e0f142a480", 212, 320},
		{"high 1280x720", "6764001facd9405005bb0110000003001000000301e0f1831960", 1280, 720},
		{"high 4:2:2 642x362", "677a0016bcd940a42fe227c044000003000400000300783c58b658", 642, 362},
		{"high 4:4:4 99x67", "67f4000a919b28e5f1d1dff80860094880000003008000000f078912cb", 99, 67},
		{"interlaced 320x212", "674d4015eca0a1df930110000003001000000301e1f1429960", 320, 212},
	} {
		sps, err := hex.DecodeString(tc.sps)
		if err != nil {
			t.Fatal(err)
		}
		if w, h, ok := VideoSize(au4(sps, []byte{0x68, 0xce, 0x3c, 0x80}, []byte{0x65, 0x88})); !ok || w != tc.w || h != tc.h {
			t.Errorf("%s: %dx%d %v, want %dx%d", tc.name, w, h, ok, tc.w, tc.h)
		}
	}
	for _, au := range [][]byte{nil, au4([]byte{0x67}), au4([]byte{0x67, 0x4d, 0x40, 0x15}), au4([]byte{0x67, 0x4d, 0x40, 0x15, 0, 0, 0, 0})} {
		if w, h, ok := VideoSize(au); ok {
			t.Errorf("% x: %dx%d, want not ok", au, w, h)
		}
	}
}
