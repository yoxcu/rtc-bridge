//go:build e2e

// Package e2evideo is the video half of the local end-to-end tests (m6-plan §8.2),
// shared by the e2e tests of pkg/lk, pkg/bridge and pkg/portal: Source, a fake WhatsApp
// camera that loops pkg/media's Main test clip and answers keyframe requests the way a
// phone that honours PLI would, and Subscriber, an in-process LiveKit participant in
// Element Call's single-PeerConnection mode that watches a camera track and assembles
// its access units, and (M7) Publisher, a Matrix user's VP8 simulcast camera, and
// Capture, the fake WhatsApp leg's video target, which records what the bridge sends
// toward the phone. For a Signal call (SG6) Source, Subscriber and Capture take VP8 as
// well. Decode checks a recording with the container's ffmpeg. Every file
// carries the e2e build tag, so the package exists only for those tests (and is skipped
// by the offline build, also in the fork).
package e2evideo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const (
	// FPS and RTPStep are the clip's pace as WhatsApp sends it: 15 frames a second, 6000
	// ticks of the 90 kHz clock apart.
	FPS     = 15
	RTPStep = media.VideoClockRate / FPS
	// clipPath is pkg/media's Main clip as seen from a sibling package's directory (go
	// test runs in the package's own directory).
	clipPath = "../media/testdata/wa-main-320x212.h264"
)

// MainClip is pkg/media's WhatsApp-shaped test stream: 120 access units at 15 fps, IDRs
// with SPS+PPS at 0 and 60. Call it from a package next to pkg/media.
func MainClip(t testing.TB) [][]byte {
	t.Helper()
	data, err := os.ReadFile(clipPath)
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) != 120 || !media.KeyFrame(aus[0]) || media.KeyFrame(aus[1]) || !media.KeyFrame(aus[60]) {
		t.Fatalf("clip: %d access units", len(aus))
	}
	return aus
}

// Write is one access unit Source wrote.
type Write struct {
	Index  int    // the clip's access unit
	RTP    uint32 // its RTP time
	At     time.Time
	Key    bool
	Answer bool // the IDR that answered a keyframe request (not the clip's periodic one)
}

// Source is the fake far side's camera: a bridge.VideoSource with the WhatsApp leg's
// video extras (embed it in a fake leg).
// Once started it writes the clip, looped, at 15 fps with RTP time +6000 per frame; its
// RTP clock runs on while it pauses, as a sender's does. A keyframe request is answered
// on the next frame by jumping to the clip's next IDR, but only while it writes: one
// that comes during a pause is counted and forgotten, like a phone whose camera is off.
type Source struct {
	codec media.VideoCodec
	clip  [][]byte
	out   media.VideoSwitch
	want  atomic.Bool // a keyframe request not answered yet
	stop  chan struct{}
	wg    sync.WaitGroup

	mu       sync.Mutex
	started  bool // the loop runs
	writing  bool
	closed   bool
	next     int    // the clip's access unit written next
	rtp      uint32 // the next frame's RTP time
	writes   []Write
	requests []time.Time
	refused  int                // RefuseVideo calls
	deaf     time.Time          // requests before it are counted and forgotten (ResumeP's hold)
	turns    int                // the frames' Orientation (SetOrientation)
	st       media.VideoRxStats // since the previous VideoStats (media.VideoRxStats.Kept)
}

// NewSource is a Source of an H.264 clip that writes nothing until Start.
func NewSource(clip [][]byte) *Source { return NewCodecSource(media.H264, clip) }

// NewCodecSource is NewSource for a clip of codec at FPS (VP8Clip).
func NewCodecSource(codec media.VideoCodec, clip [][]byte) *Source {
	return &Source{codec: codec, clip: clip, stop: make(chan struct{}), rtp: media.VideoClockRate,
		st: media.VideoRxStats{Orientation: -1, RTPOrientation: -1, StanzaOrientation: -1, LastRaw: -1}}
}

// SendVideoTo implements bridge.VideoSource.
func (s *Source) SendVideoTo(sink media.VideoSink) { s.out.Set(sink) }

// RefuseVideo is the WhatsApp leg's: it counts the call (VideoRefusals).
func (s *Source) RefuseVideo() {
	s.mu.Lock()
	s.refused++
	s.mu.Unlock()
}

// VideoRefusals is how often RefuseVideo was called.
func (s *Source) VideoRefusals() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refused
}

// RequestKeyframe implements bridge.VideoSource: it never blocks.
func (s *Source) RequestKeyframe() {
	s.mu.Lock()
	now := time.Now()
	s.requests = append(s.requests, now)
	s.st.KeyframeRequests++
	deaf := now.Before(s.deaf)
	s.mu.Unlock()
	if !deaf {
		s.want.Store(true)
	}
}

// VideoStats is the WhatsApp leg's, with what a fake knows: the frames, the requests,
// the start, the camera-off calls; it sends nothing.
func (s *Source) VideoStats() (media.VideoRxStats, media.VideoTxStats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.st
	s.st = st.Kept()
	return st, media.VideoTxStats{}
}

// Start starts (or resumes) writing from the clip's current position, the first IDR
// on the first start. upgrade counts it as an accepted switch to video; the first start
// sets VideoOn either way, and VideoCall unless it is an upgrade.
func (s *Source) Start(upgrade bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.st.VideoOn.IsZero() {
		s.st.VideoOn, s.st.VideoCall = time.Now(), !upgrade
	}
	if upgrade {
		s.st.Upgrades++
	}
	s.writing = true
	if !s.started {
		s.started = true
		s.wg.Add(1)
		go s.loop()
	}
}

// Pause stops writing; the RTP clock runs on.
func (s *Source) Pause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writing = false
}

// ResumeP resumes writing with a P frame (the next non-IDR of the clip), as a stream
// that pauses without a camera-off and comes back mid-GOP; requests from the pause, and
// those in the hold after it, are forgotten (a phone slow to answer), so P frames flow
// for hold before a request can bring the IDR.
func (s *Source) ResumeP(hold time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.key(s.next) {
		s.next = (s.next + 1) % len(s.clip)
	}
	s.want.Store(false)
	s.deaf = time.Now().Add(hold)
	s.writing = true
}

// SetOrientation sets the Orientation of the frames from the next one on (the clockwise
// quarter turns that show them upright, as wa.Leg reports a phone's): 0 by default.
func (s *Source) SetOrientation(turns int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turns = turns
}

// SetActive passes a camera state stanza on (wa.Leg's SetVideoActive).
func (s *Source) SetActive(on bool) {
	s.mu.Lock()
	s.st.States++
	if on {
		s.st.LastRaw = 1
	} else {
		s.st.LastRaw, s.st.CameraOff = 0, true
	}
	s.mu.Unlock()
	s.out.SetVideoActive(on)
}

// Close stops the loop; nothing is written after it returns.
func (s *Source) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stop)
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *Source) loop() {
	defer s.wg.Done()
	tick := time.NewTicker(time.Second / FPS)
	defer tick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
		}
		if f, ok := s.frame(time.Now()); ok {
			s.out.WriteVideo(f) // never blocks: a VideoSink
		}
	}
}

// key reports whether the clip's access unit i is a key frame.
func (s *Source) key(i int) bool { return media.VideoFrame{Codec: s.codec, AU: s.clip[i]}.Key() }

// frame is the tick's frame, if writing; the RTP clock advances either way.
func (s *Source) frame(now time.Time) (media.VideoFrame, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rtp := s.rtp
	s.rtp += RTPStep
	if !s.writing {
		return media.VideoFrame{}, false
	}
	answer := s.want.Swap(false)
	if answer {
		for !s.key(s.next) {
			s.next = (s.next + 1) % len(s.clip)
		}
	}
	i := s.next
	s.next = (s.next + 1) % len(s.clip)
	au := s.clip[i]
	key := s.key(i)
	s.writes = append(s.writes, Write{Index: i, RTP: rtp, At: now, Key: key, Answer: answer})
	if !s.st.Last.IsZero() {
		s.st.MaxGap = max(s.st.MaxGap, now.Sub(s.st.Last))
	}
	if s.st.First.IsZero() {
		s.st.First = now
	}
	if key && s.st.FirstKey.IsZero() {
		s.st.FirstKey = now
	}
	s.st.Last = now
	s.st.Frames++
	s.st.Bytes += len(au)
	if key {
		s.st.KeyFrames++
	}
	s.st.Orientation = s.turns
	return media.VideoFrame{Codec: s.codec, AU: au, RTPTime: rtp, At: now, Orientation: s.turns}, true
}

// Writes are the frames written so far, oldest first.
func (s *Source) Writes() []Write {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.writes)
}

// RequestsSince are the times of the RequestKeyframe calls at or after t, oldest first.
func (s *Source) RequestsSince(t time.Time) []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(s.requests), func(r time.Time) bool { return r.Before(t) })
}

// LastKey is when the last IDR was written (zero: none yet).
func (s *Source) LastKey() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.writes) - 1; i >= 0; i-- {
		if s.writes[i].Key {
			return s.writes[i].At
		}
	}
	return time.Time{}
}

// WriteOf is the last write of the clip's access unit au at or before t (false: never),
// to time a unit a subscriber got and tell an answer from a periodic IDR.
func (s *Source) WriteOf(au []byte, t time.Time) (Write, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.writes) - 1; i >= 0; i-- {
		if w := s.writes[i]; !w.At.After(t) && bytes.Equal(s.clip[w.Index], au) {
			return w, true
		}
	}
	return Write{}, false
}

// Event is something a Subscriber learnt about a remote track.
type Event struct {
	At       time.Time
	What     string // "published", "subscribed", "muted", "unmuted"
	Identity string
	Kind     lksdk.TrackKind
	Source   livekit.TrackSource
	Muted    bool // the publication's state at the event
}

func (e Event) String() string {
	return fmt.Sprintf("%s %s %s %s muted=%v", e.At.Format("15:04:05.000"), e.What, e.Kind, e.Source, e.Muted)
}

// Unit is one access unit a Subscriber assembled.
type Unit struct {
	Codec media.VideoCodec // zero = H.264
	Data  []byte
	RTP   uint32    // its RTP time as the SFU forwards it
	At    time.Time // when its last packet arrived
}

// Key reports a key frame, and Size its picture's size (0x0 without one).
func (u Unit) Key() bool { return u.frame().Key() }

func (u Unit) Size() (w, h int) {
	w, h, _ = u.frame().Size()
	return w, h
}

func (u Unit) frame() media.VideoFrame { return media.VideoFrame{Codec: u.Codec, AU: u.Data} }

// Subscriber is a viewer in Element Call's mode: one PeerConnection, where the SFU
// filters codecs. It subscribes to video tracks only, watches the first one (the only
// camera in these tests) and records every event. Not to audio: in this mode the SFU
// can send a new downtrack's RTP before the offer that declares it, and pion then probes
// the undeclared stream while the receiver it starts for the offer reads the same SRTP
// stream (a data race in pion v4.2.19, seen under -race with lk-test's microphone). Our
// own Room never takes that path: it keeps two PeerConnections and subscribes only
// after the SFU published the track.
type Subscriber struct {
	room *lksdk.Room
	log  zerolog.Logger

	mu           sync.Mutex
	ev           []Event
	tr           *webrtc.TrackRemote
	pub          *lksdk.RemoteTrackPublication
	rp           *lksdk.RemoteParticipant
	subscribedAt time.Time
	units        []Unit
}

// Join connects a Subscriber with token (identity and room are the token's); it
// disconnects at the end of the test.
func Join(t testing.TB, url, token string, log zerolog.Logger) *Subscriber {
	t.Helper()
	return JoinWatching(t, url, token, "", log)
}

// JoinWatching is Join for a viewer that subscribes only to the video of the participant
// identity ("": anyone's), as a call where the human publishes a camera of their own
// (m7-plan E7).
func JoinWatching(t testing.TB, url, token, identity string, log zerolog.Logger) *Subscriber {
	t.Helper()
	s := &Subscriber{log: log}
	note := func(what string, pub lksdk.TrackPublication, rp lksdk.Participant) {
		e := Event{At: time.Now(), What: what, Identity: rp.Identity(), Kind: pub.Kind(), Source: pub.Source(), Muted: pub.IsMuted()}
		s.mu.Lock()
		s.ev = append(s.ev, e)
		s.mu.Unlock()
		log.Info().Str("what", what).Str("kind", string(e.Kind)).Stringer("source", e.Source).Bool("muted", e.Muted).
			Msg("subscriber: remote track")
	}
	cb := &lksdk.RoomCallback{ParticipantCallback: lksdk.ParticipantCallback{
		OnTrackPublished: func(pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
			note("published", pub, rp)
			if pub.Kind() == lksdk.TrackKindVideo && (identity == "" || rp.Identity() == identity) {
				if err := pub.SetSubscribed(true); err != nil {
					log.Error().Err(err).Msg("subscriber: subscribe to the video track failed")
				}
			}
		},
		OnTrackMuted:   func(pub lksdk.TrackPublication, rp lksdk.Participant) { note("muted", pub, rp) },
		OnTrackUnmuted: func(pub lksdk.TrackPublication, rp lksdk.Participant) { note("unmuted", pub, rp) },
		OnTrackSubscribed: func(tr *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
			note("subscribed", pub, rp)
			s.mu.Lock()
			watch := s.tr == nil
			if watch {
				s.tr, s.pub, s.rp, s.subscribedAt = tr, pub, rp, time.Now()
			}
			s.mu.Unlock()
			if watch && strings.EqualFold(tr.Codec().MimeType, webrtc.MimeTypeVP8) {
				go s.readVP8(tr, pub)
			} else if watch {
				go s.read(tr)
			} else {
				go drain(tr)
			}
		},
	}}
	// Retries: now and then lksdk's single-PeerConnection client fails to apply an answer
	// ("could not set remote description: … stable->SetRemote(answer)->stable") and its
	// connect times out; a new room then connects. Once in about 25 joins of a small room
	// (m7-plan row S10), about every second one of a room with 31 tiles, three in a row once.
	// The bridge joins with two PeerConnections (pkg/lk) and never showed it.
	var err error
	for try := range 10 {
		s.room = lksdk.NewRoom(cb)
		if err = s.room.JoinWithToken(url, token, lksdk.WithSinglePeerConnection(),
			lksdk.WithAutoSubscribe(false), lksdk.WithConnectTimeout(3*time.Second)); err == nil {
			break
		}
		s.room.Disconnect()
		log.Warn().Err(err).Int("try", try+1).Msg("subscriber: connect failed")
	}
	if err != nil {
		t.Fatalf("subscriber: %v", err)
	}
	room := s.room
	t.Cleanup(room.Disconnect)
	return s
}

func drain(tr *webrtc.TrackRemote) {
	for {
		if _, _, err := tr.ReadRTP(); err != nil {
			return
		}
	}
}

// read assembles the camera's RTP into Annex-B access units, timed by their marker
// packet (samplebuilder releases a unit only when the next one starts).
func (s *Subscriber) read(tr *webrtc.TrackRemote) {
	sb := samplebuilder.New(256, &codecs.H264Packet{}, media.VideoClockRate)
	done := map[uint32]time.Time{} // RTP time → its marker packet's arrival
	for {
		p, _, err := tr.ReadRTP()
		if err != nil {
			return
		}
		if p.Marker {
			done[p.Timestamp] = time.Now()
		}
		sb.Push(p)
		for smp := sb.Pop(); smp != nil; smp = sb.Pop() {
			at, ok := done[smp.PacketTimestamp]
			if !ok {
				at = time.Now()
			}
			delete(done, smp.PacketTimestamp)
			s.mu.Lock()
			s.units = append(s.units, Unit{Data: smp.Data, RTP: smp.PacketTimestamp, At: at})
			s.mu.Unlock()
		}
	}
}

// readVP8 assembles the camera's VP8 as pkg/lk's reader does, asking for the key frames it
// needs itself, as a browser does.
func (s *Subscriber) readVP8(tr *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication) {
	reorder := media.NewReorder(media.VP8Latency, media.VP8Window)
	a := media.NewVP8Assembler()
	a.Log, a.Name, a.Since = s.log, "viewer", time.Now()
	a.Repairing = func() bool { _, held := reorder.Deadline(); return held }
	a.PLI = func() error { return sendPLI(pub, tr) }
	a.Deliver = func(f media.VideoFrame) bool {
		s.mu.Lock()
		s.units = append(s.units, Unit{Codec: f.Codec, Data: f.AU, RTP: f.RTPTime, At: f.At})
		s.mu.Unlock()
		return true
	}
	for {
		at, _ := reorder.Deadline() // zero: none, and so no read deadline
		tr.SetReadDeadline(at)
		p, _, err := tr.ReadRTP()
		var out []media.Ordered
		var ne net.Error
		switch {
		case err == nil:
			out = reorder.Push(media.RTPPacket{Seq: p.SequenceNumber, TS: p.Timestamp, Marker: p.Marker, Payload: p.Payload},
				time.Now())
		case errors.As(err, &ne) && ne.Timeout():
			out = reorder.Expire(time.Now())
		default:
			return
		}
		for _, o := range out {
			a.Write(o)
		}
	}
}

// Events are the events so far, oldest first.
func (s *Subscriber) Events() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ev)
}

// VideoEvents are the events of video tracks, oldest first.
func (s *Subscriber) VideoEvents() []Event {
	return slices.DeleteFunc(s.Events(), func(e Event) bool { return e.Kind != lksdk.TrackKindVideo })
}

// Camera is the watched video track, its publisher's identity and when it was
// subscribed (nil before).
func (s *Subscriber) Camera() (tr *webrtc.TrackRemote, identity string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tr == nil {
		return nil, "", time.Time{}
	}
	return s.tr, s.rp.Identity(), s.subscribedAt
}

// Muted is the watched track's mute state now (true before there is one).
func (s *Subscriber) Muted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pub == nil || s.pub.IsMuted()
}

// Units are the access units so far, oldest first.
func (s *Subscriber) Units() []Unit {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.units)
}

// UnitsSince are the access units that arrived at or after t.
func (s *Subscriber) UnitsSince(t time.Time) []Unit {
	return slices.DeleteFunc(s.Units(), func(u Unit) bool { return u.At.Before(t) })
}

// PLI sends a picture loss indication for the watched track, as a decoder that lost
// the picture (or a re-shown tile) does. It goes out on the track's own transport:
// lksdk's RemoteParticipant.WritePLI writes on the subscriber PeerConnection, which a
// single-PeerConnection room does not have, and so drops the PLI without an error.
func (s *Subscriber) PLI(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	pub, tr := s.pub, s.tr
	s.mu.Unlock()
	if err := sendPLI(pub, tr); err != nil {
		t.Fatalf("PLI: %v", err)
	}
}

func sendPLI(pub *lksdk.RemoteTrackPublication, tr *webrtc.TrackRemote) error {
	ssrc := uint32(tr.SSRC())
	_, err := pub.Receiver().Transport().WriteRTCP([]rtcp.Packet{
		&rtcp.PictureLossIndication{SenderSSRC: ssrc, MediaSSRC: ssrc}})
	return err
}

// Tracks lists identity's publications the subscriber knows now, as "kind/source".
func (s *Subscriber) Tracks(identity string) []string {
	rp := s.room.GetParticipantByIdentity(identity)
	if rp == nil {
		return nil
	}
	var out []string
	for _, pub := range rp.TrackPublications() {
		out = append(out, fmt.Sprintf("%s/%s", pub.Kind(), pub.Source()))
	}
	slices.Sort(out)
	return out
}

// writeStream writes units to path as ffmpeg's demuxer format takes them: raw H.264, or
// IVF for VP8, which starts at a key frame.
func writeStream(t testing.TB, units []Unit, path string) (format string) {
	t.Helper()
	format = "h264"
	var raw []byte
	for i, u := range units {
		if u.Codec == media.VP8 {
			if i == 0 {
				w, h := u.Size()
				format, raw = "ivf", media.IVFHeader(w, h, media.VideoClockRate)
			}
			raw = media.AppendIVF(raw, uint64(u.RTP-units[0].RTP), u.Data)
			continue
		}
		raw = append(raw, u.Data...)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return format
}

// Decode writes units as a raw H.264 or a VP8 IVF stream to path and decodes it with ffmpeg,
// stopping at the first error (-xerror). It returns the decoded frame count and
// ffmpeg's error output ("" for a clean decode).
func Decode(t testing.TB, units []Unit, path string) (frames int, errs string) {
	t.Helper()
	format := writeStream(t, units, path)
	// framemd5 prints one line per decoded frame; passthrough keeps ffmpeg from
	// duplicating or dropping frames to a frame rate.
	cmd := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-xerror", "-f", format, "-i", path,
		"-fps_mode", "passthrough", "-f", "framemd5", "-")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	for _, l := range strings.Split(stdout.String(), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			frames++
		}
	}
	errs = strings.TrimSpace(stderr.String())
	if err != nil && errs == "" {
		errs = err.Error()
	}
	return frames, errs
}

// Probe writes units to path as Decode does and returns its first video
// stream's profile and size, as ffprobe reads them.
func Probe(t testing.TB, units []Unit, path string) (profile string, width, height int) {
	t.Helper()
	writeStream(t, units, path)
	out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
		"stream=profile,width,height", "-of", "json", path).Output()
	if err != nil {
		t.Fatalf("ffprobe %s: %v", path, err)
	}
	var probe struct {
		Streams []struct {
			Profile       string
			Width, Height int
		}
	}
	if err := json.Unmarshal(out, &probe); err != nil || len(probe.Streams) == 0 {
		t.Fatalf("ffprobe %s: %s (%v)", path, out, err)
	}
	return probe.Streams[0].Profile, probe.Streams[0].Width, probe.Streams[0].Height
}

// Wait polls cond every 20 ms until it holds, failing the test after timeout.
func Wait(t testing.TB, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !cond(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v: %s", timeout, what)
		}
	}
}
