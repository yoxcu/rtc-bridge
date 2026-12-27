package lk

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// A duplicate-identity kick must be told apart from every other disconnect: the
// caller then abandons the membership the new instance shares instead of leaving it.
func TestDisconnectSuperseded(t *testing.T) {
	for reason, want := range map[lksdk.DisconnectionReason]bool{
		lksdk.DuplicateIdentity: true,
		lksdk.RoomClosed:        false,
		lksdk.Failed:            false,
	} {
		r := &Room{o: Options{Log: zerolog.Nop()}, done: make(chan struct{})}
		r.lk = lksdk.NewRoom(&lksdk.RoomCallback{})
		r.callbacks().OnDisconnectedWithReason(reason)
		select {
		case <-r.Done():
		default:
			t.Fatalf("%s: Done not closed", reason)
		}
		if r.Superseded() != want || r.Reason() == "" {
			t.Errorf("%s: Superseded() = %v, Reason() = %q", reason, r.Superseded(), r.Reason())
		}
	}
}

type fakeRemotePub struct {
	sid      string
	kind     lksdk.TrackKind
	identity string

	mu       sync.Mutex
	muted    bool
	disabled bool
	log      []string // every setter in order: "subscribe", "unsubscribe", "quality MEDIUM", "enable", "disable"
}

func (p *fakeRemotePub) SID() string           { return p.sid }
func (p *fakeRemotePub) Kind() lksdk.TrackKind { return p.kind }
func (p *fakeRemotePub) Identity() string      { return p.identity }

func (p *fakeRemotePub) IsMuted() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.muted
}

func (p *fakeRemotePub) mute(muted bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.muted = muted
}

func (p *fakeRemotePub) SetSubscribed(s bool) error {
	if s {
		p.note("subscribe")
	} else {
		p.note("unsubscribe")
	}
	return nil
}

func (p *fakeRemotePub) SetVideoQuality(q livekit.VideoQuality) error {
	p.note("quality " + q.String())
	return nil
}

func (p *fakeRemotePub) SetEnabled(e bool) {
	p.mu.Lock()
	p.disabled = !e
	p.mu.Unlock()
	if e {
		p.note("enable")
	} else {
		p.note("disable")
	}
}

func (p *fakeRemotePub) IsEnabled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.disabled
}

func (p *fakeRemotePub) note(s string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.log = append(p.log, s)
}

func (p *fakeRemotePub) calls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.log)
}

// fakeRemote lists pubs and here, and reports conn as the SDK room's state.
type fakeRemote struct {
	mu   sync.Mutex // guards what list changes
	pubs []remotePublication
	here []string
	conn bool
}

func (f *fakeRemote) publications() []remotePublication {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pubs
}

func (f *fakeRemote) identities() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.here
}

func (f *fakeRemote) list(here []string, pubs ...remotePublication) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.here, f.pubs = here, pubs
}

func (f *fakeRemote) connected() bool { return f.conn }

// OnReconnected subscribes every audio track the SDK lists again (D35), except those we
// do not read, and nothing once the room is closed.
func TestReassertOnReconnected(t *testing.T) {
	audio := &fakeRemotePub{sid: "TR_A", kind: lksdk.TrackKindAudio}
	ignored := &fakeRemotePub{sid: "TR_I", kind: lksdk.TrackKindAudio}
	video := &fakeRemotePub{sid: "TR_V", kind: lksdk.TrackKindVideo}
	r := &Room{o: Options{Log: zerolog.Nop()}, remote: &fakeRemote{pubs: []remotePublication{audio, ignored, video}, conn: true},
		ignored: map[string]bool{"TR_I": true}}
	r.callbacks().OnReconnected()
	r.wg.Wait()
	if !slices.Equal(audio.calls(), []string{"subscribe"}) || len(ignored.calls()) != 0 || len(video.calls()) != 0 {
		t.Fatalf("SetSubscribed: audio %v, ignored %v, video %v", audio.calls(), ignored.calls(), video.calls())
	}
	r.closed = true
	r.callbacks().OnReconnected()
	r.wg.Wait()
	if len(audio.calls()) != 1 {
		t.Fatalf("SetSubscribed after Close: %v", audio.calls())
	}
}

// An identity Hears refuses (m8b-plan D68) is never subscribed, not when published, not
// after a reconnect, not at a reader's EOF, and none of its camera's events is reported;
// everyone else's are, and without Hears everyone's.
func TestHears(t *testing.T) {
	for _, all := range []bool{false, true} {
		var pubs []remotePublication
		pub := func(sid, identity string, kind lksdk.TrackKind) *fakeRemotePub {
			p := &fakeRemotePub{sid: sid, kind: kind, identity: identity}
			pubs = append(pubs, p)
			return p
		}
		you, ghost := pub("TR_Y", "you", lksdk.TrackKindAudio), pub("TR_G", "ghost", lksdk.TrackKindAudio)
		yourCam, ghostCam := pub("TR_YC", "you", lksdk.TrackKindVideo), pub("TR_GC", "ghost", lksdk.TrackKindVideo)
		r, events := camRoom(pubs...)
		if !all {
			r.o.Hears = func(identity string) bool { return identity == "you" }
		}
		if !r.wanted(you) || r.wanted(ghost) != all {
			t.Errorf("all %v: published: you %v, the ghost %v", all, r.wanted(you), r.wanted(ghost))
		}
		want := []string{"published TR_YC", "published TR_GC", "muted TR_GC", "unpublished TR_GC"}
		if !all {
			want = want[:1]
		}
		for _, cam := range []*fakeRemotePub{yourCam, ghostCam} {
			r.cameraPublished(cam, nil, CameraEvent{Kind: CameraPublished, SID: cam.sid, Identity: cam.identity})
			r.SubscribeCamera(cam.sid, func(media.VideoFrame) {})
		}
		r.callbacks().OnReconnected()
		r.wg.Wait()
		rd, err := newReader(RemoteTrack{TrackSID: "TR_G"}, newFakeSource(nil), media.NewRing(0, 10))
		if err != nil {
			t.Fatal(err)
		}
		r.add(rd)
		r.ended(rd, ghost, rd.run(), zerolog.Nop()) // EOF while listed
		r.cameraMuted("TR_GC", "ghost", true)
		r.camerasGone("ghost", func(sid string, _ *remoteCamera) bool { return sid == "TR_GC" })
		if got := kinds(*events); !slices.Equal(got, want) {
			t.Errorf("all %v: events %v, want %v", all, got, want)
		}
		if len(you.calls()) != 1 || len(yourCam.calls()) == 0 {
			t.Errorf("all %v: you %v, your camera %v", all, you.calls(), yourCam.calls())
		}
		if (len(ghost.calls()) == 2) != all || (len(ghostCam.calls()) > 0) != all {
			t.Errorf("all %v: the ghost %v, its camera %v", all, ghost.calls(), ghostCam.calls())
		}
	}
}

// A reader that ends with EOF while the room is connected and the track still listed lost
// its subscription without an event: it is subscribed again. Not while reconnecting
// (OnReconnected's), not once stopped (unsubscribed, replaced, Close), not for a track
// that is gone or that we do not read, not after a read error.
func TestReaderEOFReasserts(t *testing.T) {
	for _, c := range []struct {
		name                         string
		connected, listed, stop, ign bool
		readErr                      bool
		want                         bool
	}{
		{name: "EOF while connected", connected: true, listed: true, want: true},
		{name: "EOF while reconnecting", listed: true},
		{name: "track gone", connected: true},
		{name: "stopped", connected: true, listed: true, stop: true},
		{name: "ignored", connected: true, listed: true, ign: true},
		{name: "read error", connected: true, listed: true, readErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			pub := &fakeRemotePub{sid: "TR_A", kind: lksdk.TrackKindAudio}
			remote := &fakeRemote{conn: c.connected}
			if c.listed {
				remote.pubs = []remotePublication{pub}
			}
			r := &Room{o: Options{Log: zerolog.Nop()}, remote: remote}
			if c.ign {
				r.ignored = map[string]bool{"TR_A": true}
			}
			rd, err := newReader(RemoteTrack{TrackSID: "TR_A"}, newFakeSource(nil), media.NewRing(0, 10))
			if err != nil {
				t.Fatal(err)
			}
			if !r.add(rd) {
				t.Fatal("add refused")
			}
			if c.stop {
				rd.stop()
			}
			err = rd.run() // EOF at once
			if c.readErr {
				err = errors.New("stream gone")
			}
			r.ended(rd, pub, err, zerolog.Nop())
			if got := len(pub.calls()) == 1; got != c.want || !rd.ended {
				t.Fatalf("SetSubscribed %v (want one: %v), ended %v", pub.calls(), c.want, rd.ended)
			}
		})
	}
}

// One reader per track: a new subscription of it stops the old reader; an unsubscribe
// stops the reader of that subscription only; a closed room takes none.
func TestReaderReplacedAndUnsubscribed(t *testing.T) {
	r := &Room{o: Options{Log: zerolog.Nop()}}
	newRd := func(sid string) *reader {
		rd, err := newReader(RemoteTrack{Identity: "@a:hs:DEV", TrackSID: sid}, newFakeSource(nil), media.NewRing(0, 10))
		if err != nil {
			t.Fatal(err)
		}
		if !r.add(rd) {
			t.Fatal("add refused")
		}
		return rd
	}
	old, other := newRd("TR_A"), newRd("TR_B")
	cur := newRd("TR_A") // the SDK restart's new subscription
	if !old.wasStopped() || other.wasStopped() || cur.wasStopped() {
		t.Fatalf("stopped: old %v, other %v, new %v", old.wasStopped(), other.wasStopped(), cur.wasStopped())
	}
	r.unsubscribed(other.src)
	if !other.wasStopped() || cur.wasStopped() {
		t.Fatalf("after other's unsubscribe: other %v, new %v", other.wasStopped(), cur.wasStopped())
	}
	r.closed = true
	if late, _ := newReader(RemoteTrack{TrackSID: "TR_C"}, newFakeSource(nil), nil); r.add(late) {
		t.Fatal("a closed room took a reader")
	}
}

// A server that refuses the token because the room is gone is ErrNoRoom, told from every
// other refusal. This pins the SDK's error for a 404, which it does not export.
func TestJoinNoRoom(t *testing.T) {
	SetSDKLogger(zerolog.Nop())
	for name, tt := range map[string]struct {
		join, validate int
		noRoom         bool
	}{
		"the room is gone":                    {http.StatusNotFound, http.StatusNotFound, true},
		"created again before the validation": {http.StatusNotFound, http.StatusOK, true},
		"the token is refused":                {http.StatusUnauthorized, http.StatusUnauthorized, false},
		"the server is not available":         {http.StatusServiceUnavailable, http.StatusServiceUnavailable, false},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				status := tt.join
				if strings.HasSuffix(r.URL.Path, "/validate") {
					status = tt.validate
				}
				w.WriteHeader(status)
			}))
			defer srv.Close()
			_, err := Join(t.Context(), Options{URL: "ws" + strings.TrimPrefix(srv.URL, "http"), Token: "token", Log: zerolog.Nop()})
			if err == nil || errors.Is(err, ErrNoRoom) != tt.noRoom {
				t.Errorf("Join = %v, want ErrNoRoom %v", err, tt.noRoom)
			}
		})
	}
}
