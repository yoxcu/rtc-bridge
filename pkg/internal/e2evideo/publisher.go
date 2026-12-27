//go:build e2e

package e2evideo

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	pmedia "github.com/pion/webrtc/v4/pkg/media"
	"github.com/pion/webrtc/v4/pkg/media/ivfreader"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Layer is one simulcast layer of a Publisher's camera.
type Layer struct {
	Quality       livekit.VideoQuality
	Width, Height int
	FPS, Kbps     int
}

// CameraLayers are Element Call's simulcast layers of a ≥ 960 px webcam (m7-plan [lk]
// §1.4): q and h at 20 fps, f at 30 fps, at its bitrates.
var CameraLayers = []Layer{
	{livekit.VideoQuality_LOW, 320, 180, 20, 160},
	{livekit.VideoQuality_MEDIUM, 640, 360, 20, 450},
	{livekit.VideoQuality_HIGH, 1280, 720, 30, 1700},
}

// TwoLayers are Element Call's layers of a 640×480 webcam (m7-plan [ec] §2): q, and h at
// the capture's size, rate and the top bitrate; h is MEDIUM, and there is no HIGH.
var TwoLayers = []Layer{
	{livekit.VideoQuality_LOW, 240, 180, 20, 160},
	{livekit.VideoQuality_MEDIUM, 640, 480, 30, 1700},
}

// clipSeconds is the length of a layer's clip, which loops: a key frame every 3 s, and
// one on a PLI.
const clipSeconds = 3

// Publisher is a Matrix user's camera as Element Call publishes it (m7-plan §6.2): an
// SDK room as one more device of the human, publishing a VP8 CAMERA track in simulcast
// layers (CameraLayers, or TwoLayers) from clips ffmpeg encodes from its test source. A
// PLI on a layer restarts that layer's clip at its key frame: one key frame, then P frames
// that decode, as a browser's encoder answers one. Its RTP clock is the wall clock, one
// for all layers, and runs on while it sends nothing, as a browser's does. It can mute,
// unmute, stop sending without a mute (all layers, or one, as a browser under load),
// change the aspect at a key frame (a camera switch), unpublish and leave.
type Publisher struct {
	room   *lksdk.Room
	pub    *lksdk.LocalTrackPublication
	layers []*pubLayer
	muted  atomic.Bool
	paused atomic.Bool
	subs   atomic.Int32 // the SFU's TrackSubscribed for the camera
	t0     time.Time    // the RTP clock's zero
	stop   chan struct{}
	once   sync.Once
	left   sync.Once
	wg     sync.WaitGroup

	mu     sync.Mutex
	writes []PubWrite
}

type pubLayer struct {
	Layer
	track   *lksdk.LocalTrack
	pli     atomic.Bool // a PLI not answered yet
	plis    atomic.Int32
	stopped atomic.Bool // this layer sends nothing (PauseLayer)

	mu   sync.Mutex
	clip [][]byte // the clip, a key frame first
	w, h int      // its size
	next [][]byte // a clip to switch to at the next frame (SetAspect)
	nw   int
	nh   int
}

// PubWrite is one frame a Publisher wrote.
type PubWrite struct {
	Quality       livekit.VideoQuality
	RTP           uint32 // on the publisher's clock: the SFU forwards it with an offset of its own
	At            time.Time
	Key           bool
	Width, Height int
}

// PublishOptions are a Publisher's shape.
type PublishOptions struct {
	Layers []Layer // nil: CameraLayers
	// Muted publishes the camera muted: no frame until SetMuted(false), as a camera that
	// is off when its participant publishes it.
	Muted bool
}

// Publish joins with token (identity and room are the token's) and publishes the camera
// in CameraLayers, unmuted, until the end of the test; see PublishWith.
func Publish(t testing.TB, url, token string, log zerolog.Logger) *Publisher {
	t.Helper()
	return PublishWith(t, url, token, PublishOptions{}, log)
}

// PublishWith joins with token and publishes the camera as o says. It returns once every
// layer flows (unless published muted): the SFU lists a layer from its first packet on,
// and a subscription made before that layer is there starts on another one. It skips the
// test without ffmpeg's libvpx.
func PublishWith(t testing.TB, url, token string, o PublishOptions, log zerolog.Logger) *Publisher {
	t.Helper()
	if o.Layers == nil {
		o.Layers = CameraLayers
	}
	p := &Publisher{stop: make(chan struct{})}
	p.muted.Store(o.Muted)
	var tracks []*lksdk.LocalTrack
	for _, cl := range o.Layers {
		l := &pubLayer{Layer: cl, clip: VP8Clip(t, cl.Width, cl.Height, cl.FPS, cl.Kbps), w: cl.Width, h: cl.Height}
		tr, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			lksdk.WithSimulcast("camera", &livekit.VideoLayer{Quality: cl.Quality, Width: uint32(cl.Width),
				Height: uint32(cl.Height), Bitrate: uint32(1000 * cl.Kbps)}),
			lksdk.WithRTCPHandler(func(pkt rtcp.Packet) {
				switch pkt.(type) {
				case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
					l.pli.Store(true)
					l.plis.Add(1)
				}
			}))
		if err != nil {
			t.Fatal(err)
		}
		l.track = tr
		p.layers = append(p.layers, l)
		tracks = append(tracks, tr)
	}
	p.room = lksdk.NewRoom(&lksdk.RoomCallback{
		OnLocalTrackSubscribed: func(pub *lksdk.LocalTrackPublication, _ *lksdk.LocalParticipant) {
			if pub.Kind() == lksdk.TrackKindVideo {
				p.subs.Add(1)
			}
		}})
	if err := p.room.JoinWithToken(url, token, lksdk.WithAutoSubscribe(false)); err != nil {
		t.Fatalf("publisher: %v", err)
	}
	t.Cleanup(p.Leave)
	pub, err := p.room.LocalParticipant.PublishSimulcastTrack(tracks,
		&lksdk.TrackPublicationOptions{Name: "camera", Source: livekit.TrackSource_CAMERA})
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	p.pub = pub
	if o.Muted {
		pub.SetMuted(true)
	}
	log.Info().Str("track_sid", pub.SID()).Bool("muted", o.Muted).Int("layers", len(o.Layers)).
		Msg("publisher: camera published")
	Wait(t, "the camera's layers bound", 10*time.Second, func() bool {
		return !slices.ContainsFunc(tracks, func(tr *lksdk.LocalTrack) bool { return !tr.IsBound() })
	})
	p.t0 = time.Now()
	for _, l := range p.layers {
		p.wg.Add(1)
		go p.write(l)
	}
	if !o.Muted {
		time.Sleep(time.Second / 2)
	}
	return p
}

// SID is the camera publication's track SID.
func (p *Publisher) SID() string { return p.pub.SID() }

// Identity is the publisher's LiveKit identity.
func (p *Publisher) Identity() string { return p.room.LocalParticipant.Identity() }

// PLIs is how many PLIs or FIRs reached the layer of quality q.
func (p *Publisher) PLIs(q livekit.VideoQuality) int {
	if l := p.layer(q); l != nil {
		return int(l.plis.Load())
	}
	return 0
}

// Subscriptions is how often the SFU told the publisher that its camera was subscribed.
func (p *Publisher) Subscriptions() int { return int(p.subs.Load()) }

func (p *Publisher) layer(q livekit.VideoQuality) *pubLayer {
	for _, l := range p.layers {
		if l.Quality == q {
			return l
		}
	}
	return nil
}

// SetMuted turns the camera off (no frames, the publication muted) or on again, as
// Element Call's camera button does.
func (p *Publisher) SetMuted(muted bool) {
	if muted {
		p.muted.Store(true)
		p.pub.SetMuted(true)
		return
	}
	p.pub.SetMuted(false)
	p.muted.Store(false)
}

// Pause stops every layer's frames without a mute (a browser whose camera stalls, or a
// backgrounded tab), or resumes them where each clip was: with P frames.
func (p *Publisher) Pause(paused bool) { p.paused.Store(paused) }

// PauseLayer stops or resumes one layer's frames, as a browser does with its top layers
// under CPU or bandwidth limits; it resumes at the clip's key frame, as a re-enabled
// encoding starts.
func (p *Publisher) PauseLayer(q livekit.VideoQuality, paused bool) {
	l := p.layer(q)
	if !paused {
		l.pli.Store(true)
	}
	l.stopped.Store(paused)
}

// SetAspect switches every layer to clips of the aspect w:h at its next frame, a key
// frame (another camera, or a phone turned): each layer keeps its height. The track's
// layers (TrackInfo) keep their sizes, as a browser's do.
func (p *Publisher) SetAspect(t testing.TB, w, h int) {
	t.Helper()
	for _, l := range p.layers {
		nw := 2 * ((l.Height*w/h + 1) / 2)
		clip := VP8Clip(t, nw, l.Height, l.FPS, l.Kbps)
		l.mu.Lock()
		l.next, l.nw, l.nh = clip, nw, l.Height
		l.mu.Unlock()
	}
}

// Writes are the frames written so far of the layer of quality q, oldest first.
func (p *Publisher) Writes(q livekit.VideoQuality) []PubWrite {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(p.writes), func(w PubWrite) bool { return w.Quality != q })
}

// FirstWrite is when the publisher wrote its first frame (zero: none yet).
func (p *Publisher) FirstWrite() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.writes) == 0 {
		return time.Time{}
	}
	return p.writes[0].At
}

// Unpublish stops the camera and unpublishes it, as Element Call does when it leaves.
func (p *Publisher) Unpublish(t testing.TB) {
	t.Helper()
	p.halt()
	if err := p.room.LocalParticipant.UnpublishTrack(p.pub.SID()); err != nil {
		t.Fatalf("publisher: unpublish: %v", err)
	}
}

// Leave stops the camera and leaves the room, as a device that hangs up; the test's end
// does it too.
func (p *Publisher) Leave() {
	p.halt()
	p.left.Do(p.room.Disconnect)
}

func (p *Publisher) halt() {
	p.once.Do(func() { close(p.stop) })
	p.wg.Wait()
}

// write paces one layer's clip, looped, and answers its PLIs. Frame n of the layer is
// due n frame steps after t0, with the RTP time n·90000/fps: a tick that comes late takes
// the slot it is in, never one already used.
func (p *Publisher) write(l *pubLayer) {
	defer p.wg.Done()
	step := time.Second / time.Duration(l.FPS)
	tick := time.NewTicker(step)
	defer tick.Stop()
	i, last := 0, -1 // the clip's next frame; the last slot used
	for {
		select {
		case <-p.stop:
			return
		case <-tick.C:
		}
		now := time.Now()
		n := max(int((now.Sub(p.t0)+step/2)/step), last+1)
		last = n
		if p.muted.Load() || p.paused.Load() || l.stopped.Load() {
			continue
		}
		if l.pli.Swap(false) {
			i = 0
		}
		l.mu.Lock()
		if l.next != nil {
			l.clip, l.w, l.h, l.next, i = l.next, l.nw, l.nh, nil, 0
		}
		data, w, h := l.clip[i%len(l.clip)], l.w, l.h
		l.mu.Unlock()
		i++
		rtp := uint32(media.VideoClockRate) + uint32(n*media.VideoClockRate/l.FPS)
		key := data[0]&1 == 0
		p.mu.Lock()
		p.writes = append(p.writes, PubWrite{Quality: l.Quality, RTP: rtp, At: now, Key: key, Width: w, Height: h})
		p.mu.Unlock()
		if err := l.track.WriteSample(pmedia.Sample{Data: data, Duration: step, PacketTimestamp: rtp}, nil); err != nil {
			return
		}
	}
}

// clips are the VP8 clips encoded so far, by VP8Clip's arguments: each is encoded once
// per test binary.
var clips = struct {
	sync.Mutex
	m map[[4]int][][]byte
}{m: map[[4]int][][]byte{}}

// VP8Clip encodes clipSeconds of ffmpeg's test pattern at w×h and fps as VP8 at kbps,
// with one key frame, the first.
func VP8Clip(t testing.TB, w, h, fps, kbps int) [][]byte {
	t.Helper()
	clips.Lock()
	defer clips.Unlock()
	key := [4]int{w, h, fps, kbps}
	if c, ok := clips.m[key]; ok {
		return c
	}
	cmd := exec.Command("ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi",
		"-i", fmt.Sprintf("testsrc2=size=%dx%d:rate=%d", w, h, fps), "-t", fmt.Sprint(clipSeconds),
		"-c:v", "libvpx", "-deadline", "realtime", "-cpu-used", "8", "-b:v", fmt.Sprintf("%dk", kbps),
		"-g", fmt.Sprint(clipSeconds*fps), "-auto-alt-ref", "0", "-f", "ivf", "pipe:1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Skipf("ffmpeg cannot encode VP8 (%v): %s", err, stderr.String())
	}
	r, _, err := ivfreader.NewWith(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	var frames [][]byte
	for {
		f, _, err := r.ParseNextFrame()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, f)
	}
	if len(frames) != clipSeconds*fps || frames[0][0]&1 != 0 {
		t.Fatalf("VP8 clip %dx%d: %d frames", w, h, len(frames))
	}
	clips.m[key] = frames
	return frames
}

// Clips encodes the clips of layers ahead, so that a later Publish needs no ffmpeg.
func Clips(t testing.TB, layers []Layer) {
	t.Helper()
	for _, l := range layers {
		VP8Clip(t, l.Width, l.Height, l.FPS, l.Kbps)
	}
}
