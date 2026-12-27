// Package fakeffmpeg is the fake ffmpeg of the offline tests of the ffmpeg stages
// (pkg/ffpipe, pkg/rotate, pkg/transcode; m6-plan §14.8, m7-plan D34): the test binary
// itself, run again with the mode in the environment. A test package calls Main from its
// TestMain and gives a Pipe a Fake's Command.
//
// The fake answers each input frame with an AVI chunk, framed as ffmpeg's muxer frames
// it, after one empty chunk for every time step the input skipped (the muxer pads the
// stream's time line, m7-plan D25). The input is either raw H.264 (rotate's: one access
// unit up to each AUD, answered unchanged, each one step after the previous) or VP8 in
// IVF, each frame at its pts: answered unchanged by "-c:v libvpx" (rotate's), else (the
// transcode stage's) as one slice NAL unit holding "<pts>" and then the frame's bytes; the
// slice is an IDR for the first frame, and for a frame x264 would make one under the
// command's -force_key_frames: an odd pts with "expr:" (the parity bit), a VP8 key frame
// with "source").
//
// Modes: "echo"; "drop=N" (frame N, from 1, gets no chunk, as a frame the decoder
// dropped: its empty one comes only with the next frame's, as the muxer writes it when
// the next packet's time shows the gap); "exit=N" (exits after N frames); "stall" (reads,
// never answers); "deaf" (never reads); "nokeys" (IVF: only the first frame is an IDR,
// as an encoder that ignores -force_key_frames).
package fakeffmpeg

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// env carries the mode to the fake.
const env = "WRB_FAKE_FFMPEG"

// aud is the access unit delimiter rotate writes after each unit.
var aud = []byte{0, 0, 0, 1, 9, 0xf0}

// Main runs the fake when this test binary was started as one, else the tests.
func Main(m *testing.M) {
	if mode, ok := os.LookupEnv(env); ok {
		run(mode, os.Args[1:])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// Fake is a Pipe's command running the fake in Mode; it records each start's arguments.
type Fake struct {
	Mode string
	mu   sync.Mutex
	args [][]string
}

// Command implements ffpipe.Pipe.Command.
func (f *Fake) Command(args []string) (*exec.Cmd, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.args = append(f.args, slices.Clone(args))
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), env+"="+f.Mode)
	return cmd, nil
}

// Starts are the arguments of each start so far.
func (f *Fake) Starts() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.args)
}

// NoChildren checks that this process has no child process left (no zombie), where the
// kernel lists them (/proc/self/task/*/children); elsewhere it only logs.
func NoChildren(t *testing.T) {
	t.Helper()
	kids, ok := Children()
	if !ok {
		t.Log("no /proc/self/task/*/children: child processes not checked")
	}
	if len(kids) > 0 {
		t.Errorf("child processes after Close: %s", strings.Join(kids, " "))
	}
}

// Children are the PIDs of this process's child processes; ok is false where the kernel does
// not list them.
func Children() (pids []string, ok bool) {
	files, _ := filepath.Glob("/proc/self/task/*/children")
	for _, f := range files {
		b, _ := os.ReadFile(f)
		pids = append(pids, strings.Fields(string(b))...)
	}
	return pids, len(files) > 0
}

func run(mode string, args []string) {
	name, arg, _ := strings.Cut(mode, "=")
	n, _ := strconv.Atoi(arg)
	if name == "deaf" {
		select {}
	}
	out := os.Stdout
	chunk := func(id string, data []byte) {
		b := binary.LittleEndian.AppendUint32([]byte(id), uint32(len(data)))
		b = append(b, data...)
		if len(data)%2 == 1 {
			b = append(b, 0)
		}
		out.Write(b)
	}
	// A header as ffmpeg's muxer writes one on a pipe: lists of unknown size, chunks to
	// skip, one of them odd-sized.
	out.Write([]byte("RIFF\x00\x00\x00\x00AVI LIST\x00\x00\x00\x00hdrl"))
	chunk("avih", make([]byte, 56))
	chunk("JUNK", []byte("odd!!"))
	out.Write([]byte("LIST\x00\x00\x00\x00movi"))
	frames, next := 0, uint64(0) // frames read; the next chunk's time step
	answer := func(step uint64, unit []byte) {
		frames++
		switch {
		case name == "stall":
		case name == "drop" && frames == n:
		default:
			for ; next < step; next++ {
				chunk("00dc", nil)
			}
			chunk("00dc", unit)
			next = step + 1
		}
		if name == "exit" && frames == n {
			os.Stderr.WriteString("[fake] giving up\n")
			os.Exit(1)
		}
	}
	in := bufio.NewReader(os.Stdin)
	if magic, _ := in.Peek(4); string(magic) == "DKIF" {
		unit := h264Unit(keyRule(name, args))
		if slices.Contains(args, "libvpx") {
			unit = func(_ int, _ uint64, frame []byte) []byte { return frame }
		}
		readIVF(in, unit, answer)
		return
	}
	var buf []byte
	for {
		b := make([]byte, 4096)
		k, err := in.Read(b)
		buf = append(buf, b[:k]...)
		for {
			i := bytes.Index(buf, aud)
			if i < 0 {
				break
			}
			au := bytes.Clone(buf[:i])
			buf = buf[i+len(aud):]
			answer(uint64(frames), au)
		}
		if err != nil {
			return
		}
	}
}

// keyRule is which IVF frames after the first become IDRs, by the command's
// -force_key_frames.
func keyRule(mode string, args []string) func(pts uint64, frame []byte) bool {
	force := ""
	if i := slices.Index(args, "-force_key_frames"); i >= 0 && i+1 < len(args) {
		force = args[i+1]
	}
	switch {
	case mode == "nokeys":
	case strings.HasPrefix(force, "expr:"):
		return func(pts uint64, _ []byte) bool { return pts%2 == 1 }
	case force == "source":
		return func(_ uint64, frame []byte) bool { return len(frame) > 0 && frame[0]&1 == 0 }
	}
	return func(uint64, []byte) bool { return false }
}

// h264Unit is libx264's answer to frame i, an IDR by key.
func h264Unit(key func(pts uint64, frame []byte) bool) func(i int, pts uint64, frame []byte) []byte {
	return func(i int, pts uint64, frame []byte) []byte {
		nal := byte(0x41)
		if i == 0 || key(pts, frame) {
			nal = 0x65
		}
		return append(fmt.Appendf([]byte{0, 0, 0, 1, nal}, "<%d>", pts), frame...)
	}
}

// readIVF answers each frame of an IVF stream with its unit at its time step (pts − the
// first pts).
func readIVF(in *bufio.Reader, unit func(i int, pts uint64, frame []byte) []byte, answer func(step uint64, unit []byte)) {
	hdr := make([]byte, 32)
	if _, err := io.ReadFull(in, hdr); err != nil {
		return
	}
	var first uint64
	for i := 0; ; i++ {
		var fh [12]byte
		if _, err := io.ReadFull(in, fh[:]); err != nil {
			return
		}
		data := make([]byte, binary.LittleEndian.Uint32(fh[:]))
		if _, err := io.ReadFull(in, data); err != nil {
			return
		}
		pts := binary.LittleEndian.Uint64(fh[4:])
		if i == 0 {
			first = pts
		}
		answer(pts-first, unit(i, pts, data))
	}
}
