package media

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
)

// ReadWAV decodes a 16-bit PCM WAV at SampleRate, downmixing to mono.
func ReadWAV(r io.Reader) ([]float32, error) {
	var riff [12]byte
	if _, err := io.ReadFull(r, riff[:]); err != nil {
		return nil, fmt.Errorf("wav: header: %w", err)
	}
	if string(riff[0:4]) != "RIFF" || string(riff[8:12]) != "WAVE" {
		return nil, errors.New("wav: not a RIFF/WAVE file")
	}
	var channels int
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return nil, fmt.Errorf("wav: no data chunk: %w", err)
		}
		size := int64(binary.LittleEndian.Uint32(hdr[4:]))
		switch string(hdr[0:4]) {
		case "fmt ":
			if size < 16 {
				return nil, errors.New("wav: short fmt chunk")
			}
			var f [16]byte
			if _, err := io.ReadFull(r, f[:]); err != nil {
				return nil, fmt.Errorf("wav: fmt: %w", err)
			}
			format := binary.LittleEndian.Uint16(f[0:])
			channels = int(binary.LittleEndian.Uint16(f[2:]))
			rate := binary.LittleEndian.Uint32(f[4:])
			bits := binary.LittleEndian.Uint16(f[14:])
			// 0xFFFE is WAVE_FORMAT_EXTENSIBLE, which sox writes for >2 channels; we only
			// need to trust bits and rate.
			if (format != 1 && format != 0xFFFE) || bits != 16 || rate != SampleRate || channels < 1 {
				return nil, fmt.Errorf("wav: need 16-bit PCM at %d Hz, got format=%#x bits=%d rate=%d channels=%d "+
					"(convert with: sox in.wav -r %d -b 16 -c 1 out.wav)", SampleRate, format, bits, rate, channels, SampleRate)
			}
			if _, err := io.CopyN(io.Discard, r, size-16+size%2); err != nil {
				return nil, fmt.Errorf("wav: fmt: %w", err)
			}
		case "data":
			if channels == 0 {
				return nil, errors.New("wav: data chunk before fmt chunk")
			}
			// Streams written without a final size (e.g. by a killed recorder) carry 0 or
			// 0xFFFFFFFF here; read to EOF then.
			var src io.Reader = r
			if size != 0 && size != math.MaxUint32 {
				src = io.LimitReader(r, size)
			}
			raw, err := io.ReadAll(src)
			if err != nil {
				return nil, fmt.Errorf("wav: data: %w", err)
			}
			frames := len(raw) / (2 * channels)
			out := make([]float32, frames)
			for i := range out {
				var sum float32
				for c := range channels {
					sum += float32(int16(binary.LittleEndian.Uint16(raw[2*(i*channels+c):]))) / 32768
				}
				out[i] = sum / float32(channels)
			}
			return out, nil
		default:
			if _, err := io.CopyN(io.Discard, r, size+size%2); err != nil {
				return nil, fmt.Errorf("wav: skip %q chunk: %w", hdr[0:4], err)
			}
		}
	}
}

// ReadWAVFile is ReadWAV on a file.
func ReadWAVFile(path string) ([]float32, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ReadWAV(bufio.NewReader(f))
}

// WAVWriter is a Sink that writes 16-bit mono PCM at SampleRate. The header's sizes are
// filled in on Close. Write errors are kept and returned by Close.
type WAVWriter struct {
	mu      sync.Mutex
	f       io.WriteSeeker
	w       *bufio.Writer
	samples int
	err     error
	closed  bool
}

const wavHeaderLen = 44

// NewWAVWriter starts a WAV stream on w.
func NewWAVWriter(w io.WriteSeeker) (*WAVWriter, error) {
	ww := &WAVWriter{f: w, w: bufio.NewWriter(w)}
	if _, err := ww.w.Write(wavHeader(0)); err != nil {
		return nil, err
	}
	return ww, nil
}

// CreateWAV creates (or truncates) path and starts a WAV stream in it.
func CreateWAV(path string) (*WAVWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w, err := NewWAVWriter(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

// WritePCM implements Sink. Samples are clipped to [-1, 1].
func (w *WAVWriter) WritePCM(src []float32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.err != nil {
		return
	}
	var b [2]byte
	for _, s := range src {
		binary.LittleEndian.PutUint16(b[:], uint16(int16(math.Round(float64(max(-1, min(s, 32767.0/32768))*32768)))))
		if _, err := w.w.Write(b[:]); err != nil {
			w.err = err
			return
		}
	}
	w.samples += len(src)
}

// Samples returns how many samples have been written.
func (w *WAVWriter) Samples() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.samples
}

// Close fixes the header and closes the underlying file if it is an io.Closer.
// It is idempotent.
func (w *WAVWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return w.err
	}
	w.closed = true
	if w.err == nil {
		w.err = w.w.Flush()
	}
	if w.err == nil {
		if _, err := w.f.Seek(0, io.SeekStart); err != nil {
			w.err = err
		} else if _, err := w.f.Write(wavHeader(w.samples)); err != nil {
			w.err = err
		}
	}
	if c, ok := w.f.(io.Closer); ok {
		if err := c.Close(); err != nil && w.err == nil {
			w.err = err
		}
	}
	return w.err
}

func wavHeader(samples int) []byte {
	data := uint32(samples * 2)
	h := make([]byte, wavHeaderLen)
	copy(h[0:], "RIFF")
	binary.LittleEndian.PutUint32(h[4:], 36+data)
	copy(h[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(h[16:], 16)
	binary.LittleEndian.PutUint16(h[20:], 1) // PCM
	binary.LittleEndian.PutUint16(h[22:], 1) // mono
	binary.LittleEndian.PutUint32(h[24:], SampleRate)
	binary.LittleEndian.PutUint32(h[28:], SampleRate*2)
	binary.LittleEndian.PutUint16(h[32:], 2)
	binary.LittleEndian.PutUint16(h[34:], 16)
	copy(h[36:], "data")
	binary.LittleEndian.PutUint32(h[40:], data)
	return h
}
