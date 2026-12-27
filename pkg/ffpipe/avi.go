package ffpipe

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// readAVI calls unit with the payload of each video chunk ("00dc") of an AVI stream, in
// order, until r ends (nil at a clean end). ffmpeg's AVI muxer writes one chunk per
// frame, the Annex-B bytes unchanged, and an empty one for a frame the decoder dropped
// (m6-plan §14.4). RIFF and LIST are stepped into (their sizes are unknown on a pipe and
// never read); every other chunk (headers, JUNK, an index) is skipped. Every chunk
// occupies its size plus one pad byte when the size is odd. unit owns its slice.
func readAVI(r io.Reader, unit func(au []byte)) error {
	br := bufio.NewReader(r)
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("avi chunk header: %w", err)
		}
		id, size := string(hdr[:4]), binary.LittleEndian.Uint32(hdr[4:])
		if id == "RIFF" || id == "LIST" {
			if _, err := io.ReadFull(br, hdr[:4]); err != nil { // the list's type ("AVI ", "hdrl", "movi")
				return fmt.Errorf("avi %s: %w", id, err)
			}
			continue
		}
		if size > maxChunk {
			return fmt.Errorf("avi chunk %q of %d bytes", id, size)
		}
		n := int64(size) + int64(size&1)
		if id != "00dc" {
			if _, err := io.CopyN(io.Discard, br, n); err != nil {
				return fmt.Errorf("avi chunk %q: %w", id, err)
			}
			continue
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(br, buf); err != nil {
			return fmt.Errorf("avi video chunk: %w", err)
		}
		unit(buf[:size:size])
	}
}
