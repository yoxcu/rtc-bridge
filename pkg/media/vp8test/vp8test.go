// Package vp8test makes synthetic VP8 frames for the tests of everything that carries VP8:
// their headers are real, their picture is not.
package vp8test

import (
	"bytes"
	"encoding/binary"
)

// Frame is a frame of n bytes: a w×h key frame's header (RFC 6386 §9.1; n at least 10), or
// an inter frame's tag, then fill.
func Frame(key bool, w, h, n int, fill byte) []byte {
	b := bytes.Repeat([]byte{fill}, n)
	if !key {
		b[0] = 0x11 // bit 0: not a key frame
		return b
	}
	copy(b, []byte{0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a})
	binary.LittleEndian.PutUint16(b[6:], uint16(w))
	binary.LittleEndian.PutUint16(b[8:], uint16(h))
	return b
}
