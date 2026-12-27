package media

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestIVFRoundTrip(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "a.ivf"))
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(100, 0)
	v := NewIVFFile(f)
	in := []VideoFrame{{Codec: VP8, AU: vp8Key, At: t0}, {Codec: VP8, AU: []byte{1, 9}, At: t0.Add(33 * time.Millisecond)}}
	for _, x := range in {
		if err := v.Write(x); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(v.Name())
	if err != nil {
		t.Fatal(err)
	}
	c, err := ParseIVF(b)
	if err != nil || c.W != 640 || c.H != 360 || len(c.Frames) != 2 || v.Frames() != 2 {
		t.Fatalf("%+v, %v", c, err)
	}
	if !c.Frames[0].Key() || c.Frames[1].Key() || c.Frames[1].At.Round(time.Millisecond) != 33*time.Millisecond ||
		!bytes.Equal(c.Frames[1].Data, in[1].AU) {
		t.Errorf("%+v", c.Frames)
	}
	noScale := bytes.Clone(b)
	clear(noScale[20:24])
	for what, bad := range map[string][]byte{"no time base": noScale, "cut off": b[:len(b)-1], "no header": b[:20], "another file": bytes.Repeat([]byte{7}, 64)} {
		if _, err := ParseIVF(bad); err == nil {
			t.Errorf("%s: no error", what)
		}
	}
	if (*IVFFile)(nil).Write(in[0]) != nil || (*IVFFile)(nil).Close() != nil {
		t.Error("a nil file")
	}
}
