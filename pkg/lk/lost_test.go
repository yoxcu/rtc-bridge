package lk

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

const aliceID = "@alice:hs:DEV"

// lifeRun is a room in virtual time whose watchLives runs, with alice in it.
type lifeRun struct {
	*testing.T
	r      *Room
	remote *fakeRemote
}

func lifeTest(t *testing.T, f func(l *lifeRun)) { hearsTest(t, nil, f) }

func hearsTest(t *testing.T, hears func(string) bool, f func(l *lifeRun)) {
	synctest.Test(t, func(t *testing.T) {
		remote := &fakeRemote{conn: true, here: []string{aliceID}}
		l := &lifeRun{T: t, remote: remote, r: &Room{o: Options{Log: zerolog.Nop(), Hears: hears}, remote: remote,
			lives: map[string]*life{}, changed: make(chan struct{}, 1)}}
		time.Sleep(time.Millisecond) // the packets come between the looks
		if err := l.r.spawn("test", t.Context(), nil, l.r.watchLives); err != nil {
			t.Fatal(err)
		}
		f(l)
		for _, stop := range l.r.stops {
			stop()
		}
	})
}

func track(sid string, kind lksdk.TrackKind) *fakeRemotePub {
	return &fakeRemotePub{sid: sid, kind: kind, identity: aliceID}
}

func mic(sid string) *fakeRemotePub { return track(sid, lksdk.TrackKindAudio) }

// sends has the track send a packet every gap for d.
func (l *lifeRun) sends(sid string, gap, d time.Duration) {
	l.r.mu.Lock()
	i := slices.IndexFunc(l.r.readers, func(rd *reader) bool { return rd.rt.TrackSID == sid })
	if i < 0 {
		i = len(l.r.readers)
		l.r.readers = append(l.r.readers, &reader{rt: RemoteTrack{aliceID, sid}})
	}
	rd := l.r.readers[i]
	l.r.mu.Unlock()
	for ; d > 0; d -= gap {
		rd.heard.Store(time.Now().UnixNano())
		time.Sleep(gap)
	}
	synctest.Wait()
}

// is fails unless alice is lost, or not, now and all the time until d later.
func (l *lifeRun) is(lost bool, d time.Duration, when string) {
	l.Helper()
	for end := time.Now().Add(d); ; time.Sleep(lifeEvery / 2) {
		synctest.Wait()
		if got := l.r.Lost(aliceID); got != lost {
			l.Fatalf("%s: lost %v, %v before the end", when, got, time.Until(end))
		}
		if !time.Now().Before(end) {
			return
		}
	}
}

// goesQuiet: the open microphone sent last a moment ago and sends no more. She is lost
// LostAfter later, and not before.
func (l *lifeRun) goesQuiet() {
	l.Helper()
	l.is(false, LostAfter-50*time.Millisecond, "quiet for less than LostAfter")
	time.Sleep(lifeEvery + 50*time.Millisecond)
	l.is(true, time.Minute, "quiet for longer")
}

const ptime = 20 * time.Millisecond

func TestLostAndBack(t *testing.T) {
	lifeTest(t, func(l *lifeRun) {
		l.remote.list([]string{aliceID}, mic("A"))
		l.sends("A", ptime, 5*time.Second)
		l.is(false, 0, "sending")
		if len(l.r.changed) != 0 {
			t.Error("a change while nothing changed")
		}
		l.goesQuiet()
		if len(l.r.changed) != 1 {
			t.Error("the loss woke nobody")
		}
		<-l.r.changed
		l.sends("A", lifeEvery+ptime, 1) // one packet
		l.is(false, 0, "a packet after the loss")
		if len(l.r.changed) != 1 {
			t.Error("the return woke nobody")
		}
		if l.r.Lost("@bob:hs:DEV") {
			t.Error("someone unknown is lost")
		}
	})
}

// What is no loss.
func TestNotLost(t *testing.T) {
	for name, f := range map[string]func(l *lifeRun, a *fakeRemotePub){
		"quiet, with DTX": func(l *lifeRun, _ *fakeRemotePub) { l.sends("A", 400*time.Millisecond, time.Minute) },
		"three of four DTX packets lost": func(l *lifeRun, _ *fakeRemotePub) {
			l.sends("A", 1600*time.Millisecond, time.Minute)
		},
		"stalls of 1.8 s": func(l *lifeRun, _ *fakeRemotePub) {
			for range 10 {
				time.Sleep(1800 * time.Millisecond)
				l.is(false, 0, "the stall")
				l.sends("A", ptime, time.Second)
			}
		},
		"muted, and a slow start after it": func(l *lifeRun, a *fakeRemotePub) {
			a.mute(true)
			l.is(false, 10*time.Second, "muted")
			a.mute(false)
			l.is(false, 1800*time.Millisecond, "unmuted")
			l.sends("A", ptime, time.Second)
		},
		"unpublished, and published again": func(l *lifeRun, _ *fakeRemotePub) {
			l.remote.list([]string{aliceID})
			l.is(false, 10*time.Second, "without a track")
			l.remote.list([]string{aliceID}, mic("B"))
			l.is(false, 1800*time.Millisecond, "the new track")
			l.sends("B", ptime, time.Second)
		},
		"another microphone that never sends": func(l *lifeRun, a *fakeRemotePub) {
			a.mute(true)
			l.remote.list([]string{aliceID}, a, mic("B"))
			l.is(false, 10*time.Second, "another one")
		},
		"the camera goes on": func(l *lifeRun, a *fakeRemotePub) {
			l.remote.list([]string{aliceID}, a, track("V", lksdk.TrackKindVideo))
			l.sends("V", 66*time.Millisecond, 10*time.Second)
		},
		"a muted one with a stalled camera": func(l *lifeRun, a *fakeRemotePub) {
			a.mute(true)
			l.remote.list([]string{aliceID}, a, track("V", lksdk.TrackKindVideo))
			l.sends("V", 66*time.Millisecond, 5*time.Second)
			l.is(false, 10*time.Second, "the camera stalls")
		},
		"a muted one who is gone": func(l *lifeRun, a *fakeRemotePub) {
			a.mute(true)
			time.Sleep(time.Second)
			l.remote.list(nil)
			l.is(false, 10*time.Second, "gone")
		},
	} {
		t.Run(name, func(t *testing.T) {
			lifeTest(t, func(l *lifeRun) {
				a := mic("A")
				l.remote.list([]string{aliceID}, a)
				l.sends("A", ptime, 5*time.Second)
				f(l, a)
				l.is(false, 0, "the end")
				if len(l.r.changed) != 0 {
					t.Error("lost meanwhile")
				}
			})
		})
	}
}

// Someone lost stays so until they are heard or cannot be judged: not while LiveKit forgot
// them, nor when only a new session and its silent microphone came.
func TestLostUntilHeard(t *testing.T) {
	lost := func(t *testing.T, f func(l *lifeRun)) {
		lifeTest(t, func(l *lifeRun) {
			l.remote.list([]string{aliceID}, mic("A"))
			l.sends("A", ptime, 5*time.Second)
			l.goesQuiet()
			l.remote.list(nil)
			l.is(true, 10*time.Second, "LiveKit forgot them")
			f(l)
		})
	}
	t.Run("heard", func(t *testing.T) {
		lost(t, func(l *lifeRun) {
			l.remote.list([]string{aliceID}, mic("B"))
			l.is(true, 10*time.Second, "the new session sends nothing yet")
			l.sends("B", lifeEvery+ptime, 1)
			l.is(false, LostAfter-3*lifeEvery, "heard")
			time.Sleep(3 * lifeEvery)
			l.is(true, 10*time.Second, "and gone again")
		})
	})
	for name, pubs := range map[string][]remotePublication{
		"listens": nil,
		"muted":   {&fakeRemotePub{sid: "B", kind: lksdk.TrackKindAudio, identity: aliceID, muted: true}},
	} {
		t.Run(name, func(t *testing.T) {
			lost(t, func(l *lifeRun) {
				l.remote.list([]string{aliceID}, pubs...)
				l.is(true, LostAfter-2*lifeEvery, "a microphone may come yet")
				time.Sleep(4 * lifeEvery)
				l.is(false, time.Minute, "back without one")
			})
		})
	}
	t.Run("gone before the loss was seen", func(t *testing.T) {
		lifeTest(t, func(l *lifeRun) {
			l.remote.list([]string{aliceID}, mic("A"))
			l.sends("A", ptime, 5*time.Second)
			l.remote.list(nil)
			l.goesQuiet()
		})
	})
}

// Whom the room does not hear it does not judge.
func TestLostHears(t *testing.T) {
	hearsTest(t, func(string) bool { return false }, func(l *lifeRun) {
		l.remote.list([]string{aliceID}, mic("A"))
		l.sends("A", ptime, time.Second)
		l.is(false, 10*time.Second, "not heard")
	})
}

// What the SFU sends in a lost publisher's name is no sign of life.
func TestReaderHeard(t *testing.T) {
	tone := opusPackets(t, 1)[0]
	flush := append([]byte{0xf8, 0xff, 0xfe}, make([]byte, 77)...)
	// livekit's VP8KeyFrame8x8 behind a payload descriptor
	vp8 := []byte{0x90, 0x80, 0x01, 0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a, 0x08, 0x00, 0x08, 0x00, 0x00, 0x47, 0x08}
	for _, tc := range []struct {
		name    string
		payload []byte
		want    bool
	}{
		{"audio", tone, true},
		{"DTX", []byte{0x48}, true},
		{"a client's own silence", []byte{0xf8, 0xff, 0xfe}, true},
		{"padding", nil, false},
		{"the SFU's silence", flush, false},
		{"the SFU's black", vp8, false},
	} {
		src := newFakeSource([]arrival{{at: time.Second, pkt: rtpBytes(t, 1, 0, tc.payload)}})
		rd, err := newReader(RemoteTrack{}, src, media.NewRing(0, 10*media.FrameSamples))
		if err != nil {
			t.Fatal(err)
		}
		rd.now = func() time.Time { return src.now }
		if err := rd.run(); err != nil {
			t.Fatal(err)
		}
		want := int64(0)
		if tc.want {
			want = src.t0.Add(time.Second).UnixNano()
		}
		if got := rd.heard.Load(); got != want {
			t.Errorf("%s: heard at %d, want %d", tc.name, got, want)
		}
	}
}
