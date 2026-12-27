package media

import "testing"

func TestOpusPacketTicks48(t *testing.T) {
	for _, c := range []struct {
		name string
		pkt  []byte
		want int
	}{
		{"empty", nil, 0},
		{"SILK NB 10ms", []byte{0 << 3}, 480},
		{"SILK NB 20ms", []byte{1 << 3}, 960},
		{"SILK MB 40ms", []byte{6 << 3}, 1920},
		{"SILK WB 60ms", []byte{11 << 3}, 2880},
		{"SILK WB 20ms (our encoder)", []byte{0x48}, 960},
		{"Hybrid SWB 10ms", []byte{12 << 3}, 480},
		{"Hybrid FB 20ms", []byte{15 << 3}, 960},
		{"CELT NB 2.5ms", []byte{16 << 3}, 120},
		{"CELT WB 5ms", []byte{21 << 3}, 240},
		{"CELT SWB 10ms", []byte{26 << 3}, 480},
		{"CELT FB 20ms", []byte{31 << 3}, 960},
		{"stereo bit ignored", []byte{31<<3 | 4}, 960},
		{"code 1", []byte{0x49}, 1920},
		{"code 2", []byte{0x4a}, 1920},
		{"code 1 2x60ms = 120ms", []byte{11<<3 | 1}, 5760},
		{"code 3 x3", []byte{0x4b, 3}, 2880},
		{"code 3 VBR+padding bits ignored", []byte{0x4b, 0xc2}, 1920},
		{"code 3 48x2.5ms", []byte{16<<3 | 3, 48}, 5760},
		{"code 3 without count byte", []byte{0x4b}, 0},
		{"code 3 zero frames", []byte{0x4b, 0}, 0},
		{"code 3 over 120ms", []byte{11<<3 | 3, 3}, 0},
		{"code 3 63x20ms", []byte{0x4b, 63}, 0},
	} {
		if got := OpusPacketTicks48(c.pkt); got != c.want {
			t.Errorf("%s % x: %d, want %d", c.name, c.pkt, got, c.want)
		}
	}
}

func TestOpusPacketTicks48MatchesLibopus(t *testing.T) {
	for b0 := range 256 {
		for b1 := range 64 {
			p := []byte{byte(b0), byte(b1), 0, 0}
			want := max(opusNbSamples48(p), 0)
			if got := OpusPacketTicks48(p); got != want {
				t.Fatalf("% x: %d, libopus %d", p[:2], got, want)
			}
		}
	}
}
