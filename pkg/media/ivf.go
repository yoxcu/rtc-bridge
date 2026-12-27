package media

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"time"
)

// IVF is the file format VP8 frames take to ffmpeg's ivf demuxer: a file header, then
// each frame after its size and pts. The VP8 stage feeds ffmpeg with it, lk-test and
// sig-test record a camera in it, sig-test plays it, and scripts/ivfpar writes the
// stage's test clips: one writer and one reader for all.

// IVFFrameCount is the offset of the header's frame count (uint32, little endian).
const IVFFrameCount = 24

// IVFHeader is the file header for VP8 frames of w×h in the time base 1/timeBase, with
// the frame count 0: a stream has no end yet (a file may set it at IVFFrameCount).
func IVFHeader(w, h, timeBase int) []byte {
	hdr := make([]byte, 32)
	copy(hdr, "DKIF")
	binary.LittleEndian.PutUint16(hdr[6:], 32)
	copy(hdr[8:], "VP80")
	binary.LittleEndian.PutUint16(hdr[12:], uint16(w))
	binary.LittleEndian.PutUint16(hdr[14:], uint16(h))
	binary.LittleEndian.PutUint32(hdr[16:], uint32(timeBase))
	binary.LittleEndian.PutUint32(hdr[20:], 1)
	return hdr
}

// AppendIVF appends one IVF frame, data at pts, to dst.
func AppendIVF(dst []byte, pts uint64, data []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)))
	return append(binary.LittleEndian.AppendUint64(dst, pts), data...)
}

// IVFFile records VP8 frames as IVF, in the time base 1/1000 at their arrival, for
// ffprobe and ffmpeg -xerror. The header takes the first frame's size, so the first one
// must be a key frame, as an assembler's is. A nil IVFFile records nothing.
type IVFFile struct {
	f       *os.File
	firstAt time.Time
	frames  int
	failed  bool
}

// NewIVFFile records into f, which its Close closes.
func NewIVFFile(f *os.File) *IVFFile { return &IVFFile{f: f} }

// Name is the file's name, and Frames how many it has.
func (v *IVFFile) Name() string { return v.f.Name() }
func (v *IVFFile) Frames() int  { return v.frames }

// Write records f; it reports the first failure, after which it records nothing.
func (v *IVFFile) Write(f VideoFrame) error {
	if v == nil || v.failed {
		return nil
	}
	var b []byte
	if v.frames == 0 {
		w, h, _ := f.Size()
		v.firstAt, b = f.At, IVFHeader(w, h, 1000)
	}
	b = AppendIVF(b, uint64(f.At.Sub(v.firstAt).Milliseconds()), f.AU)
	if _, err := v.f.Write(b); err != nil {
		v.failed = true
		return err
	}
	v.frames++
	return nil
}

// Close writes the frame count into the header and closes the file.
func (v *IVFFile) Close() error {
	if v == nil {
		return nil
	}
	if v.frames > 0 {
		if _, err := v.f.WriteAt(binary.LittleEndian.AppendUint32(nil, uint32(v.frames)), IVFFrameCount); err != nil {
			v.f.Close()
			return err
		}
	}
	return v.f.Close()
}

// IVFClip is a VP8 IVF file in memory.
type IVFClip struct {
	W, H   int
	Frames []IVFFrame
}

// IVFFrame is one frame: its time in the file and its VP8 data.
type IVFFrame struct {
	At   time.Duration
	Data []byte
}

// Key reports a VP8 key frame: bit 0 of the frame tag clear.
func (f IVFFrame) Key() bool { return len(f.Data) > 0 && f.Data[0]&1 == 0 }

// ParseIVF reads a VP8 IVF file's bytes, which the frames alias.
func ParseIVF(b []byte) (IVFClip, error) {
	if len(b) < 32 || string(b[:4]) != "DKIF" || string(b[8:12]) != "VP80" {
		return IVFClip{}, errors.New("not a VP8 IVF file")
	}
	c := IVFClip{W: int(binary.LittleEndian.Uint16(b[12:])), H: int(binary.LittleEndian.Uint16(b[14:]))}
	rate, scale := binary.LittleEndian.Uint32(b[16:]), binary.LittleEndian.Uint32(b[20:])
	if rate == 0 || scale == 0 {
		return IVFClip{}, errors.New("an IVF file without a time base")
	}
	for o := int(binary.LittleEndian.Uint16(b[6:])); o+12 <= len(b); {
		n := int(binary.LittleEndian.Uint32(b[o:]))
		if n > len(b)-o-12 {
			return IVFClip{}, fmt.Errorf("truncated frame %d", len(c.Frames))
		}
		at := time.Duration(float64(binary.LittleEndian.Uint64(b[o+4:])) * float64(scale) / float64(rate) * float64(time.Second))
		c.Frames = append(c.Frames, IVFFrame{At: at, Data: b[o+12 : o+12+n]})
		o += 12 + n
	}
	return c, nil
}
