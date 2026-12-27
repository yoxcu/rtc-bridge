package lk

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// vp8Stream builds the RTP of a camera track in virtual time: each frame in n packets
// with the payload descriptor the SFU forwards (S on the first, the frame's 15-bit
// PictureID on each; noPID: the minimal one), the marker on the last.
type vp8Stream struct {
	t     *testing.T
	seq   uint16
	pid   uint16 // the next frame's PictureID
	noPID bool
	q     []arrival
}

// frame appends data in n packets from at on, 1 ms apart, skipping the packet indices
// in lose; it returns the packets' raw RTP by index, to deliver late.
func (s *vp8Stream) frame(at time.Duration, ts uint32, data []byte, n int, lose ...int) [][]byte {
	s.t.Helper()
	var pkts [][]byte
	step := (len(data) + n - 1) / n
	for i := range n {
		desc := []byte{0x80, 0x80, 0x80 | byte(s.pid>>8), byte(s.pid)} // X, I, M and the PictureID
		if s.noPID {
			desc = []byte{0x00}
		}
		if i == 0 {
			desc[0] |= 0x10
		}
		part := data[i*step : min((i+1)*step, len(data))]
		p := rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: s.seq, Timestamp: ts, SSRC: 7,
			Marker: i == n-1}, Payload: append(desc, part...)}
		b, err := p.Marshal()
		if err != nil {
			s.t.Fatal(err)
		}
		pkts = append(pkts, b)
		if !slices.Contains(lose, i) {
			s.q = append(s.q, arrival{at: at + time.Duration(i)*time.Millisecond, pkt: b})
		}
		s.seq++
	}
	s.pid = (s.pid + 1) % (1 << 15)
	return pkts
}

// padding appends one packet with an empty payload (the SFU's probes).
func (s *vp8Stream) padding(at time.Duration, ts uint32) {
	p := rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: s.seq, Timestamp: ts, SSRC: 7}}
	b, _ := p.Marshal()
	s.q = append(s.q, arrival{at: at, pkt: b})
	s.seq++
}

func (s *vp8Stream) late(at time.Duration, pkt []byte) { s.q = append(s.q, arrival{at: at, pkt: pkt}) }

// camRun plays q through a camera reader and returns what it handed on, the PLI times
// and the stats; wantKey is set at the given virtual times (CameraKeyframe).
type camRun struct {
	frames []media.VideoFrame
	plis   []time.Duration
	st     CameraStats
	log    string
}

func runCamera(t *testing.T, q []arrival, keyAt ...time.Duration) camRun {
	t.Helper()
	return playCamera(t, q, func(cam *remoteCamera, _ func(media.VideoFrame), at time.Duration) {
		for len(keyAt) > 0 && at >= keyAt[0] {
			cam.wantKey.Store(true)
			keyAt = keyAt[1:]
		}
	})
}

// playCamera is runCamera with each reading of the reader's clock passed to at first,
// which may act on the camera: a CameraKeyframe, a pause (setOut(nil)), a resume
// (setOut(out)).
func playCamera(t *testing.T, q []arrival, at func(cam *remoteCamera, out func(media.VideoFrame), now time.Duration)) camRun {
	t.Helper()
	var res camRun
	src := newFakeSource(q)
	cam := &remoteCamera{}
	out := func(f media.VideoFrame) { res.frames = append(res.frames, f) }
	cam.setOut(out)
	var logBuf bytes.Buffer
	a := newAssembler(cam, src.t0, func() error {
		res.plis = append(res.plis, src.now.Sub(src.t0))
		return nil
	}, zerolog.New(&logBuf))
	rd := newCameraReader(RemoteTrack{TrackSID: "TR_CAM"}, src, a)
	rd.now = func() time.Time {
		at(cam, out, src.now.Sub(src.t0))
		return src.now
	}
	if err := rd.run(); err != nil {
		t.Fatal(err)
	}
	st, ro := a.Take(), rd.reorder.Take()
	st.Filled, st.Dup = ro.Filled, ro.Dup
	res.st, res.log = st, logBuf.String()
	return res
}

// describe renders frames as "k640x360@ts" / "p@ts" for compact comparisons.
func describe(frames []media.VideoFrame) string {
	var s []string
	for _, f := range frames {
		if w, h, key := f.Size(); key {
			s = append(s, fmt.Sprintf("k%dx%d@%d", w, h, f.RTPTime))
		} else {
			s = append(s, fmt.Sprintf("p@%d", f.RTPTime))
		}
	}
	return strings.Join(s, " ")
}

// Whole frames out of reordering, duplicates, padding, a padding packet lost (the SFU
// never retransmits its probes), a frame cut off at a layer switch and the SFU's 8×8
// blank key frames: the data is the frames' own, and none of it needs a PLI.
func TestAssemblerFrames(t *testing.T) {
	s := &vp8Stream{t: t}
	key := vp8test.Frame(true, 320, 180, 3000, 1)
	s.frame(0, 1000, key, 3)
	p1 := vp8test.Frame(false, 0, 0, 900, 2)
	pk := s.frame(50*time.Millisecond, 5500, p1, 2, 0) // its head comes late, after the marker
	s.late(53*time.Millisecond, pk[0])
	s.late(54*time.Millisecond, pk[0]) // and again: a duplicate
	s.padding(60*time.Millisecond, 5500)
	s.frame(100*time.Millisecond, 10000, vp8test.Frame(false, 0, 0, 900, 3), 2, 1) // cut off: no marker…
	s.seq--                                                                        // …and no hole: the switch
	s.frame(110*time.Millisecond, 10001, vp8test.Frame(true, 640, 360, 5000, 4), 4)
	s.seq++ // a padding packet, lost: the next frame's PictureID follows
	s.frame(150*time.Millisecond, 14500, vp8test.Frame(false, 0, 0, 900, 5), 2)
	s.frame(200*time.Millisecond, 19000, vp8test.Frame(true, 8, 8, 30, 6), 1) // a blank
	r := runCamera(t, s.q)

	if got, want := describe(r.frames), "k320x180@1000 p@5500 k640x360@10001 p@14500"; got != want {
		t.Fatalf("frames %q, want %q", got, want)
	}
	if !bytes.Equal(r.frames[0].AU, key) || !bytes.Equal(r.frames[1].AU, p1) {
		t.Fatal("a frame's data differs from what was packetized")
	}
	want := CameraStats{Frames: 4, KeyFrames: 2, Dropped: 2, Lost: 1, Filled: 1, Dup: 1, SizeChanges: 1, W: 640, H: 360}
	if r.st != want || len(r.plis) != 0 {
		t.Fatalf("stats %+v, PLIs %v; want %+v and none", r.st, r.plis, want)
	}
	if !strings.Contains(r.log, `"width":320,"height":180,"after_ms":2`) {
		t.Fatalf("first key frame log: %s", r.log)
	}
}

// A hole given up: its frame and the P frames after it are dropped until a key frame, with
// one PLI at the first P packet after the give-up, but not while a second hole still
// waits for its repair (a PLI would cancel it), then one retry a second later.
func TestAssemblerLossPLI(t *testing.T) {
	s := &vp8Stream{t: t}
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	s.frame(0, 0, vp8test.Frame(true, 640, 360, 2000, 0), 2)
	s.frame(ms(50), 4500, vp8test.Frame(false, 0, 0, 500, 1), 2)
	s.frame(ms(100), 9000, vp8test.Frame(false, 0, 0, 500, 2), 2, 1) // lost for good: given up at 450 ms
	s.frame(ms(150), 13500, vp8test.Frame(false, 0, 0, 500, 3), 2)
	held := s.frame(ms(200), 18000, vp8test.Frame(false, 0, 0, 500, 4), 2, 0) // repaired at 480 ms
	s.late(ms(480), held[0])
	for i := 5; i < 34; i++ { // P frames until 1650 ms
		s.frame(ms(50*i), uint32(4500*i), vp8test.Frame(false, 0, 0, 500, byte(i)), 2)
	}
	s.frame(ms(1700), 4500*34, vp8test.Frame(true, 640, 360, 2000, 34), 2)
	s.frame(ms(1750), 4500*35, vp8test.Frame(false, 0, 0, 500, 35), 2)
	r := runCamera(t, s.q)

	if got, want := describe(r.frames), "k640x360@0 p@4500 k640x360@153000 p@157500"; got != want {
		t.Fatalf("frames %q, want %q", got, want)
	}
	// The hole at 200 ms waits until 480 ms, so the PLI waits too; the frames between
	// are P frames, so the retry goes at the first P packet a second later.
	if len(r.plis) != 2 || r.plis[0] != ms(480) || r.plis[1] < ms(1480) || r.plis[1] > ms(1520) {
		t.Fatalf("PLIs at %v, want 480 ms and one a second later", r.plis)
	}
	if r.st.Lost != 1 || r.st.Filled != 1 || r.st.PLIs != 2 || r.st.Dropped != 32 {
		t.Fatalf("stats %+v", r.st)
	}
}

// A frame lost between frames, in a hole or across a Reorder resync (which reports no
// hole), shows as a gap in the PictureIDs; without PictureIDs any hole is a lost frame.
// Either way the P frames after it are dropped until a key frame, with one PLI.
func TestAssemblerPictureIDs(t *testing.T) {
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	for _, c := range []struct {
		name  string
		noPID bool
		gap   func(s *vp8Stream)
	}{
		{"a frame lost", false, func(s *vp8Stream) { s.frame(ms(75), 6750, vp8test.Frame(false, 0, 0, 500, 9), 2, 0, 1) }},
		{"resync", false, func(s *vp8Stream) { s.seq, s.pid = s.seq+5000, s.pid+400 }},
		{"no PictureIDs, a padding packet lost", true, func(s *vp8Stream) { s.seq++ }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &vp8Stream{t: t, noPID: c.noPID}
			s.frame(0, 0, vp8test.Frame(true, 640, 360, 2000, 0), 2)
			s.frame(ms(50), 4500, vp8test.Frame(false, 0, 0, 500, 1), 2)
			c.gap(s)
			s.frame(ms(100), 9000, vp8test.Frame(false, 0, 0, 500, 2), 2)
			s.frame(ms(150), 13500, vp8test.Frame(false, 0, 0, 500, 3), 2)
			s.frame(ms(200), 18000, vp8test.Frame(true, 640, 360, 2000, 4), 2)
			s.frame(ms(250), 22500, vp8test.Frame(false, 0, 0, 500, 5), 2)
			r := runCamera(t, s.q)
			if got, want := describe(r.frames), "k640x360@0 p@4500 k640x360@18000 p@22500"; got != want {
				t.Fatalf("frames %q, want %q", got, want)
			}
			if r.st.Dropped != 2 || len(r.plis) != 1 {
				t.Fatalf("stats %+v, PLIs %v; want 2 dropped and one PLI", r.st, r.plis)
			}
		})
	}
}

// A hole at packet 3 of a 70-packet key frame, repaired 150 ms later, is repaired, not
// given up (D36: the audio window of 64 would give it up at the 64th packet after it).
func TestAssemblerKeyFrameRepair(t *testing.T) {
	s := &vp8Stream{t: t}
	key := vp8test.Frame(true, 640, 480, 70*1000, 9)
	pkts := s.frame(0, 0, key, 70, 3)
	s.late(150*time.Millisecond, pkts[3])
	s.frame(160*time.Millisecond, 3000, vp8test.Frame(false, 0, 0, 500, 1), 2)
	r := runCamera(t, s.q)
	if got := describe(r.frames); got != "k640x480@0 p@3000" || !bytes.Equal(r.frames[0].AU, key) {
		t.Fatalf("frames %q", got)
	}
	if r.st.Lost != 0 || r.st.Filled != 1 || len(r.plis) != 0 {
		t.Fatalf("stats %+v, PLIs %v", r.st, r.plis)
	}
	if at := r.frames[0].At.Sub(time.Unix(1000, 0)); at != 150*time.Millisecond {
		t.Fatalf("the key frame was handed on at %v, want at its repair", at)
	}
}

// CameraKeyframe asks with the next packet that is not part of a key frame, and a key
// frame ends the wish: a request after it asks at once, not pliRetry after the PLI
// before (the SFU's floor is the only one, D25); one no key frame answers is retried
// after pliRetry.
func TestAssemblerCameraKeyframe(t *testing.T) {
	s := &vp8Stream{t: t}
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	s.frame(0, 0, vp8test.Frame(true, 640, 360, 2000, 0), 2)
	for i := 1; i < 8; i++ {
		s.frame(ms(50*i), uint32(4500*i), vp8test.Frame(false, 0, 0, 500, byte(i)), 2)
	}
	s.frame(ms(400), 4500*8, vp8test.Frame(true, 640, 360, 2000, 8), 2)
	for i := 9; i < 40; i++ {
		s.frame(ms(50*i), uint32(4500*i), vp8test.Frame(false, 0, 0, 500, byte(i)), 2)
	}
	r := runCamera(t, s.q, ms(120), ms(520))
	if !slices.Equal(r.plis, []time.Duration{ms(150), ms(550), ms(1550)}) || len(r.frames) != 40 {
		t.Fatalf("PLIs at %v (want 150 ms, 550 ms and its retry at 1550 ms), %d frames", r.plis, len(r.frames))
	}
}

// A paused camera's frames are a gap: they may come (in flight at the pause, or the SFU
// ignored it under congestion) and the stage never gets them, so after the resume the P
// frames drop until a key frame, which a PLI asks for once resumed, never while paused.
func TestAssemblerPaused(t *testing.T) {
	s := &vp8Stream{t: t}
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	for i := range 12 { // key frames at 0, 200 ms (paused) and 500 ms
		s.frame(ms(50*i), uint32(4500*i), vp8test.Frame(i%10 == 0 || i == 4, 640, 360, 500, byte(i)), 2)
	}
	r := playCamera(t, s.q, func(cam *remoteCamera, out func(media.VideoFrame), at time.Duration) {
		switch {
		case at >= ms(400):
			cam.setOut(out)
		case at >= ms(100):
			cam.setOut(nil)
		}
	})
	if got := describe(r.frames); got != "k640x360@0 p@4500 k640x360@45000 p@49500" {
		t.Errorf("frames %s", got)
	}
	if !slices.Equal(r.plis, []time.Duration{ms(400)}) || r.st.Dropped != 8 {
		t.Errorf("PLIs at %v (want 400 ms, the resume), %d dropped (want 8)", r.plis, r.st.Dropped)
	}
}
