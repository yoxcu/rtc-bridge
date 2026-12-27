package media

import (
	"encoding/binary"
	"testing"

	"github.com/yoxcu/rtc-bridge/pkg/media/vp8test"
)

// The assembler's frame tests are pkg/lk's (vp8_test.go); these are of what a peer of
// pkg/sig can do to it.

// vp8Pkt is one VP8 RTP payload with a 15-bit PictureID, a frame's head if s.
func vp8Pkt(s bool, pid uint16, data []byte) []byte {
	b := []byte{0x80, 0x80}
	if s {
		b[0] |= 0x10
	}
	return append(binary.BigEndian.AppendUint16(b, 0x8000|pid), data...)
}

func testAssembler(plis *int) *VP8Assembler {
	a := NewVP8Assembler()
	a.Deliver = func(VideoFrame) bool { return true }
	a.PLI = func() error { *plis++; return nil }
	return a
}

var vp8Key = vp8test.Frame(true, 640, 360, 10, 0)

// A frame whose marker never comes stops growing: it is dropped once, its memory is
// freed, and a key frame is asked for.
func TestAssemblerFrameLimit(t *testing.T) {
	plis := 0
	a := testAssembler(&plis)
	a.Write(Ordered{RTPPacket: RTPPacket{TS: 1, Payload: vp8Pkt(true, 1, vp8Key)}})
	more := vp8Pkt(false, 1, make([]byte, 1100))
	for range 2 * maxVP8Frame / 1100 {
		a.Write(Ordered{RTPPacket: RTPPacket{TS: 1, Payload: more}})
		if len(a.buf) > maxVP8Frame {
			t.Fatalf("a frame of %d bytes", len(a.buf))
		}
	}
	if st := a.Take(); st.Dropped != 1 || plis == 0 || a.buf != nil {
		t.Errorf("%+v, %d PLIs, %d bytes held", st, plis, cap(a.buf))
	}
	a.Write(Ordered{RTPPacket: RTPPacket{TS: 2, Marker: true, Payload: vp8Pkt(true, 2, vp8Key)}})
	if st := a.Take(); st.Frames != 1 {
		t.Errorf("the next key frame: %+v", st)
	}
}

func TestAssemblerContinues(t *testing.T) {
	plis := 0
	a := testAssembler(&plis)
	if a.Continues(vp8Pkt(true, 0, vp8Key)) {
		t.Error("before the first frame")
	}
	a.Write(Ordered{RTPPacket: RTPPacket{TS: 1, Payload: vp8Pkt(true, 0x7fff, vp8Key)}})
	if a.Continues(vp8Pkt(true, 0, []byte{1})) {
		t.Error("in an open frame")
	}
	a.Write(Ordered{RTPPacket: RTPPacket{TS: 1, Marker: true, Payload: vp8Pkt(false, 0x7fff, []byte{1})}})
	for _, c := range []struct {
		what string
		pl   []byte
		want bool
	}{
		{"the next frame, over the wrap", vp8Pkt(true, 0, []byte{1}), true},
		{"the one after", vp8Pkt(true, 1, []byte{1}), false},
		{"not a head", vp8Pkt(false, 0, []byte{1}), false},
		{"no PictureID", []byte{0x10, 1}, false},
		{"padding", nil, false},
	} {
		if a.Continues(c.pl) != c.want {
			t.Errorf("%s: %v", c.what, !c.want)
		}
	}
}

func TestVP8KeyFrame(t *testing.T) {
	for _, c := range []struct {
		data []byte
		w, h int
		ok   bool
		name string
	}{
		{vp8test.Frame(true, 1280, 720, 20, 0), 1280, 720, true, "key"},
		{append(vp8test.Frame(true, 0, 0, 10, 0)[:6], 0x80, 0x42, 0x68, 0xc1), 640, 360, true, "scale bits ignored"},
		{vp8test.Frame(false, 0, 0, 20, 0), 0, 0, false, "inter"},
		{vp8test.Frame(true, 640, 360, 20, 0)[:9], 0, 0, false, "short"},
		{append([]byte{0x10, 0, 0, 0x9d, 0x01, 0x2b}, 0, 0, 0, 0), 0, 0, false, "no start code"},
	} {
		if w, h, ok := VP8KeyFrame(c.data); w != c.w || h != c.h || ok != c.ok {
			t.Errorf("%s: %d×%d %v, want %d×%d %v", c.name, w, h, ok, c.w, c.h, c.ok)
		}
	}
}
