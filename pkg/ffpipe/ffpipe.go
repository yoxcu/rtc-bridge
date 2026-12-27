// Package ffpipe is the ffmpeg process core of the video stages (m7-plan D34), moved out
// of pkg/rotate (M6b): one ffmpeg at a time, fed on stdin by one worker goroutine, its
// AVI output read back frame by frame with each input frame's times, and supervised: a
// write deadline, a watchdog for a live but wedged process, kill and reap, one failure
// per generation. What a frame's bytes are, the command line and what a failure means
// are each stage's own (pkg/rotate, pkg/transcode).
//
// Nothing here blocks the caller (V3): Write is a non-blocking send to the worker, and a
// full queue refuses the frame. The callbacks run on the Pipe's goroutines and never
// under its lock, so a stage may take its own lock in them, as it holds that lock when
// it calls Write or Kill; they must not block.
package ffpipe

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"
)

const (
	// queueLen frames (~0.5 s at 15 fps, as the camera's cameraQueue) wait between Write
	// and the worker; a full queue refuses.
	queueLen = 8
	// Stall is how long ffmpeg may leave a frame unanswered while it gets later ones, or
	// one write to its stdin may take, before the process counts as wedged (normal:
	// ~2 ms).
	Stall = 2 * time.Second
	// stallTick is how often the watchdog looks, and how long the frame that should have
	// brought the answer may itself be unanswered (see stalled).
	stallTick = Stall / 8
	// maxChunk bounds one AVI chunk read from ffmpeg: no access unit at our sizes comes
	// near it, so a bigger size is a broken stream.
	maxChunk = 4 << 20
)

// Spec is one generation's process: its command line and how frames reach it.
type Spec struct {
	Args   []string                         // ffmpeg's arguments
	Header []byte                           // written once, before the first frame; nil for none
	Append func(dst []byte, f Frame) []byte // appends f's bytes as ffmpeg reads them
	// Slots is the number of AVI chunks each frame owns, at least 1. ffmpeg's AVI muxer
	// writes an empty chunk for every time step the input skipped, so a stage whose pts
	// step by n per frame gets n chunks per frame, at most one of them sized (see
	// chunk); 1 for pts one step apart.
	Slots int
}

// Frame is one input frame. Data and PTS are for Spec.Append only; out gets the frame
// back with Data nil.
type Frame struct {
	Data    []byte
	RTPTime uint32
	At      time.Time
	PTS     uint64
}

// Pipe runs a stage's ffmpeg processes, one generation at a time. Generations are the
// stage's numbers: the worker starts a process for each at its first frame, with that
// Write's Spec; a Write of a new generation ends the previous one, and Kill ends the
// current one. An ended generation's process is killed, and its frames still queued or
// inside ffmpeg come back with no output. The stage checks each callback's generation
// against its own current one, under its own lock: a callback can run just after the
// stage moved on.
type Pipe struct {
	// Command makes a process for args: the ffmpeg on PATH (New's); the tests run a
	// fake. Set before the first Write.
	Command func(args []string) (*exec.Cmd, error)

	started func(gen uint64)
	out     func(gen uint64, in Frame, au []byte)
	failed  func(gen uint64, err error)
	log     zerolog.Logger

	queue chan item
	quit  chan struct{}  // closed by Close: the worker exits
	wg    sync.WaitGroup // the worker, and each process's reader and stderr goroutines

	mu      sync.Mutex
	working bool     // the worker runs (from the first Write on)
	gen     uint64   // the newest generation
	over    bool     // gen has ended: Kill, its failure or Close
	closed  bool     // by Close; it ends gen too
	proc    *process // gen's process; nil while none runs
}

// item is one frame for the worker, of generation gen.
type item struct {
	gen  uint64
	spec Spec
	f    Frame
}

// process is one ffmpeg run, for one generation.
type process struct {
	cmd    *exec.Cmd
	in     *os.File // its stdin; written by the worker only
	gen    uint64
	spec   Spec
	killed atomic.Bool // by us (a new generation, Kill, Close, the watchdog): its end is no failure
	fifo   []pending   // under Pipe.mu: the frames written and not answered yet, oldest first
	said   string      // ffmpeg's last stderr line; read once stderr is drained
	// The reader's: the chunks read so far, and whether the current frame's chunks have
	// given its output.
	chunks   int
	answered bool
}

// pending is a frame inside ffmpeg; its output takes its times.
type pending struct {
	in   Frame     // Data nil
	sent time.Time // when it was written, for the watchdog
}

// New returns a Pipe. started gets each generation's process start, before any of its
// output. out gets every frame Write took, once and in order per generation, with the
// access unit ffmpeg made of it, or nil when there is none (ffmpeg dropped the frame, or
// its generation ended first); frames still queued at Close are not handed back. failed
// gets a generation's failure (ffmpeg could not start, exited, broke its output, or
// wedged): at most once per generation, never for an end the Pipe or the stage caused,
// and the generation is over.
func New(started func(gen uint64), out func(gen uint64, in Frame, au []byte), failed func(gen uint64, err error),
	log zerolog.Logger) *Pipe {
	return &Pipe{Command: command, started: started, out: out, failed: failed, log: log,
		queue: make(chan item, queueLen), quit: make(chan struct{})}
}

// command is the ffmpeg on PATH (no config key, D11), looked up at each start.
func command(args []string) (*exec.Cmd, error) {
	path, err := exec.LookPath("ffmpeg")
	if err != nil {
		return nil, err
	}
	return exec.Command(path, args...), nil
}

// Write queues f for generation gen, whose process starts with s at gen's first frame.
// It never blocks; false means f was not taken: the queue is full, or the Pipe closed.
func (p *Pipe) Write(gen uint64, s Spec, f Frame) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	if gen != p.gen {
		p.end()
		p.gen, p.over = gen, false
	}
	if !p.working {
		p.working = true
		p.wg.Add(1)
		go p.work()
	}
	select {
	case p.queue <- item{gen: gen, spec: s, f: f}:
		return true
	default:
		return false
	}
}

// Kill ends the current generation.
func (p *Pipe) Kill() {
	p.mu.Lock()
	p.end()
	p.mu.Unlock()
}

// end ends the current generation, under p.mu: its process is killed (Process.Kill is
// only a signal, so a worker stuck in a write is freed by it).
func (p *Pipe) end() {
	p.over = true
	if p.proc != nil {
		p.proc.kill()
		p.proc = nil
	}
}

// Close stops ffmpeg and returns once the Pipe's goroutines are gone: milliseconds,
// since every process is killed, not asked to finish (its last frames are not wanted).
// Later Writes are refused.
func (p *Pipe) Close() {
	p.mu.Lock()
	first := !p.closed
	if first {
		p.closed = true
		p.end()
	}
	p.mu.Unlock()
	if first {
		close(p.quit)
	}
	p.wg.Wait()
}

// work is the worker: it owns the current process's stdin. An item of a new generation
// starts a new process (the old one was killed when its generation ended); a write
// blocks only the worker, and then the queue fills and Write refuses.
func (p *Pipe) work() {
	defer p.wg.Done()
	tick := time.NewTicker(stallTick)
	defer tick.Stop()
	var proc *process
	var buf []byte
	defer func() {
		if proc != nil {
			proc.in.Close()
		}
	}()
	for {
		select {
		case <-p.quit:
			return
		case <-tick.C:
			if proc != nil && p.stalled(proc, time.Now()) {
				p.fail(proc, fmt.Errorf("ffmpeg answered no frame for %s while frames kept coming", Stall))
			}
		case it := <-p.queue:
			buf = buf[:0]
			if proc == nil || proc.gen != it.gen {
				if proc != nil {
					proc.in.Close()
				}
				if proc = p.start(it); proc == nil {
					continue
				}
				buf = append(buf, proc.spec.Header...)
			}
			if !p.sent(proc, it) {
				continue
			}
			buf = proc.spec.Append(buf, it.f)
			// A broken pipe is ffmpeg gone or going: its reader reports the end, with
			// ffmpeg's own last line, and hands this frame back.
			if err := proc.write(buf); err != nil && !errors.Is(err, syscall.EPIPE) {
				p.fail(proc, fmt.Errorf("writing to ffmpeg: %w", err))
			}
		}
	}
}

// start starts the process for item it's generation, or drops it if that generation is
// over. It returns nil when nothing runs for it.
func (p *Pipe) start(it item) *process {
	if !p.current(it.gen) {
		p.unanswered(it)
		return nil
	}
	proc, err := p.spawn(it.gen, it.spec)
	if err != nil {
		p.unanswered(it)
		p.fail(&process{gen: it.gen}, fmt.Errorf("starting ffmpeg: %w", err))
		return nil
	}
	p.mu.Lock()
	if it.gen != p.gen || p.over { // ended while it started (a few ms)
		p.mu.Unlock()
		p.unanswered(it)
		proc.kill()
		proc.in.Close()
		return nil
	}
	p.proc = proc
	p.mu.Unlock()
	p.started(it.gen)
	return proc
}

func (p *Pipe) current(gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return gen == p.gen && !p.over
}

// unanswered hands back a frame that never reached ffmpeg.
func (p *Pipe) unanswered(it item) {
	it.f.Data = nil
	p.out(it.gen, it.f, nil)
}

// spawn starts ffmpeg with its reader and stderr goroutines. stdin is a pipe of our own
// (exec's StdinPipe hides the *os.File, and the watchdog needs its write deadline).
func (p *Pipe) spawn(gen uint64, spec Spec) (*process, error) {
	cmd, err := p.Command(spec.Args)
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdin = inR
	err = cmd.Start() // on an error exec closes the pipes it made
	inR.Close()       // the child's end
	if err != nil {
		inW.Close()
		return nil, err
	}
	proc := &process{cmd: cmd, in: inW, gen: gen, spec: spec}
	drained := make(chan struct{})
	p.wg.Add(2)
	go p.stderr(proc, stderr, drained)
	go p.read(proc, stdout, drained)
	return proc, nil
}

// sent records item it's frame as written to proc, before the write (its output may
// come at once), or hands it back if proc's generation is over.
func (p *Pipe) sent(proc *process, it item) bool {
	p.mu.Lock()
	if proc.gen != p.gen || p.over {
		p.mu.Unlock()
		p.unanswered(it)
		return false
	}
	in := it.f
	in.Data = nil
	proc.fifo = append(proc.fifo, pending{in: in, sent: time.Now()})
	p.mu.Unlock()
	return true
}

// stalled reports whether proc, still current, is a live but wedged ffmpeg, which
// would otherwise fill the queue and drop every frame for the rest of the call without
// a log line: its oldest unanswered frame has a later one, written more than Stall
// after it, unanswered for a stallTick too (a healthy ffmpeg answers in ~2 ms). Measured
// between writes, not from the oldest write alone: a frame the decoder drops gets its
// empty chunk only when the AVI muxer sees the next frame's time, so the last frames
// before a pause in the video (the camera off, a stall) stay inside ffmpeg for the whole
// pause, and so does a wedge that begins in it until the video resumes; the write
// deadline covers an ffmpeg that stops reading.
func (p *Pipe) stalled(proc *process, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if proc != p.proc || len(proc.fifo) == 0 {
		return false
	}
	for _, f := range proc.fifo[1:] { // oldest first: the first such frame is the one to time
		if f.sent.Sub(proc.fifo[0].sent) > Stall {
			return now.Sub(f.sent) > stallTick
		}
	}
	return false
}

// read is proc's reader: each AVI chunk goes to chunk. It then reaps proc (Wait must
// follow the pipe reads; the bridge runs as PID 1 of its container in the fork, so
// nothing else would reap a zombie); an end we did not cause is a failure.
func (p *Pipe) read(proc *process, stdout io.Reader, drained <-chan struct{}) {
	defer p.wg.Done()
	err := readAVI(stdout, func(au []byte) { p.chunk(proc, au) })
	if err != nil {
		p.fail(proc, fmt.Errorf("reading ffmpeg's output: %w", err))
	}
	<-drained
	werr := proc.cmd.Wait()
	// The failure ends the generation in the same critical section that takes the
	// unanswered frames, so the worker (sent) adds none to the dead process after it.
	p.mu.Lock()
	failed := proc.gen == p.gen && !p.over && !proc.killed.Load()
	if failed {
		p.end()
	}
	rest := proc.fifo // never answered
	proc.fifo = nil
	p.mu.Unlock()
	for _, t := range rest {
		p.out(proc.gen, t.in, nil)
	}
	if failed {
		if werr == nil {
			werr = errors.New("ffmpeg exited")
		}
		if proc.said != "" { // e.g. an ffmpeg without libx264: "Unknown encoder 'libx264'"
			werr = fmt.Errorf("%w: %s", werr, proc.said)
		}
		p.failed(proc.gen, werr)
	}
}

// chunk takes one AVI chunk of proc. Each frame owns Slots chunks in a row: the sized
// one among them is its output, handed at once (the padding after it comes only with
// the next frame); if all are empty, the frame gave none (ffmpeg dropped it).
func (p *Pipe) chunk(proc *process, au []byte) {
	last := proc.chunks%proc.spec.Slots == proc.spec.Slots-1
	proc.chunks++
	if proc.answered || (len(au) == 0 && !last) {
		proc.answered = proc.answered && !last
		return
	}
	proc.answered = !last
	p.mu.Lock()
	if len(proc.fifo) == 0 {
		p.mu.Unlock()
		return // more output than input: nothing to time it by
	}
	t := proc.fifo[0]
	proc.fifo = proc.fifo[1:]
	p.mu.Unlock()
	if len(au) == 0 {
		au = nil
	}
	p.out(proc.gen, t.in, au)
}

// stderr logs ffmpeg's messages at Debug (codec messages: no names or numbers) until
// the process ends, keeps the last one for a failure, then closes drained.
func (p *Pipe) stderr(proc *process, r io.Reader, drained chan<- struct{}) {
	defer p.wg.Done()
	defer close(drained)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		proc.said = sc.Text()
		p.log.Debug().Str("line", proc.said).Msg("ffmpeg")
	}
	io.Copy(io.Discard, r) // a line too long for the scanner: keep draining
}

// fail ends proc's generation if it is still current, and failed gets err; proc is
// killed either way.
func (p *Pipe) fail(proc *process, err error) {
	p.mu.Lock()
	current := proc.gen == p.gen && !p.over && !proc.killed.Load()
	if current {
		p.end()
	}
	p.mu.Unlock()
	proc.kill()
	if current {
		p.failed(proc.gen, err)
	}
}

// write writes one frame's bytes to ffmpeg, bounded by Stall.
func (proc *process) write(b []byte) error {
	if err := proc.in.SetWriteDeadline(time.Now().Add(Stall)); err != nil {
		return err
	}
	_, err := proc.in.Write(b)
	return err
}

// kill kills the process once (SIGKILL); its reader then sees EOF and reaps it.
func (proc *process) kill() {
	if proc.killed.Swap(true) || proc.cmd == nil {
		return
	}
	proc.cmd.Process.Kill() // an error means it has ended already
}
