package bridge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/rotate"
	"github.com/yoxcu/rtc-bridge/pkg/transcode"
)

const (
	// sfuTimeout bounds the lk-jwt exchange; Matrix requests keep mautrix's own timeout.
	sfuTimeout = 15 * time.Second
	// rejoinWindow is how long after the first join began a join of a LiveKit room that does not
	// exist is tried again (joinLiveKit), rejoinDelay the first pause, which doubles up to
	// rejoinMaxDelay.
	rejoinWindow   = 6 * time.Second
	rejoinDelay    = 200 * time.Millisecond
	rejoinMaxDelay = time.Second
	// leaveTimeout bounds the Matrix requests of a teardown; if they fail, the delayed
	// leave removes us within rtc.DelayedLeave anyway.
	leaveTimeout = 10 * time.Second
)

// MatrixRoom is the call room (standalone: the bot in the configured room; M5: the
// contact's ghost in the portal).
type MatrixRoom interface {
	Notice(ctx context.Context, text string) error
	// JoinCall joins the room's call as our identity; video is fixed for the call: its
	// intent (membership and ring) and whether a camera track is published.
	JoinCall(ctx context.Context, video VideoMode) (MatrixCall, error)
}

// MatrixCall is the room's MatrixRTC call joined by our identity.
type MatrixCall interface {
	Leg
	Self() id.UserID // our user, to tell our own events apart
	// For reports whether user is one the call is for (m8-plan D46): who may answer,
	// decline and keep the call up, and who is rung. Never Self or one of the room's
	// service members at JoinCall (io.element.functional_members, e.g. the bridge bot);
	// with callers set (Matrix.WithCallers), only those.
	For(user id.UserID) bool
	// ConnectMedia joins the media (LiveKit) and publishes what Play sets. JoinCall stops
	// at the membership, so the room can be rung while this takes its seconds. codec is
	// the far side's video (Network.Codec). On an error Hangup undoes what was done.
	ConnectMedia(ctx context.Context, codec media.VideoCodec) error
	// Ring rings the room's other members for lifetime and returns the notification's
	// event ID ("" when there is nobody to ring).
	Ring(ctx context.Context, lifetime time.Duration) (id.EventID, error)
	Present(ctx context.Context) (map[string]rtc.CallMember, error) // the call.member state now (rtc.CallMembers)
	Bound() <-chan struct{}                                         // our track bound: media can flow
	Heard() <-chan struct{}                                         // our track goes to a first listener
	// HungUp reports whether the participant left the media on purpose, and did not come
	// back (rtc.CallMember.Identity, D75), Lost whether they were sending media and nothing
	// comes any more (pkg/lk); Changes wakes when either may have changed.
	HungUp(identity string) bool
	Lost(identity string) bool
	Changes() <-chan struct{}
	Stats() MatrixStats // since the previous call; only the state machine calls it
	// HandOver leaves our membership in the room as it is, no longer kept alive, for the next
	// call of the same user and device, which has the same state key: joined right after, it
	// takes the membership's place and the room never sees us leave. Hangup, still due, then
	// ends only the rest. If that next join fails, the caller has to end the membership.
	HandOver()
}

// MatrixStats are a MatrixCall's counters since the previous Stats.
type MatrixStats struct {
	LK         lk.Stats
	Membership rtc.MembershipStats
	Rings      map[lk.RemoteTrack]media.RingStats // per-participant mixer input rings
	Rotate     rotate.Stats                       // the camera's rotate stage (m6-plan §14); zero without a camera
	Transcode  transcode.Stats                    // the transcoder toward an H.264 far side (m7-plan D22); zero for a VP8 one and under VideoNone
	// CameraSwitches are the hand-overs of the forwarded Matrix camera to another one
	// (D24: it muted, ended or left while another was on); an off between two cameras is
	// none.
	CameraSwitches int
	CameraOn       bool      // a Matrix camera is on now, also one not forwarded for its codec
	FirstSound     time.Time // when the source of the last Play first had more than silence; zero = not yet
	Tiles          TileStats // of the far side's people; zero without any (ShowPeople)
	Hides          int       // how often our own tile hid behind theirs (m8b-plan D70)
}

// Matrix is the MatrixRoom of one client in one unencrypted room (D4); the client's
// UserID and DeviceID are the call identity.
type Matrix struct {
	cli         *mautrix.Client
	room        id.RoomID
	hc          *http.Client
	log         zerolog.Logger
	callers     func(id.UserID) bool // WithCallers; nil = every human
	person      PersonJoin           // WithPeople; nil = no tiles
	personVideo VideoMode            // WithPeople's, of the tiles
	since       time.Time            // WithStart
}

var _ MatrixRoom = (*Matrix)(nil)

// OpenMatrix is room as cli's call room. It sends no request: JoinCall checks the room
// and finds its LiveKit service for each call, so a problem fails that call with the
// error that names the fix. hc is the plain client for lk-jwt (see rtc.GetSFU).
func OpenMatrix(cli *mautrix.Client, room id.RoomID, hc *http.Client, log zerolog.Logger) *Matrix {
	return &Matrix{cli: cli, room: room, hc: hc, log: log}
}

// WithCallers is m with the calls JoinCall joins limited to callers (MatrixCall.For):
// only they are rung and answer (m8-plan D46, a group portal's owner), and only they are
// heard and seen (m8b-plan D68). Without it (nil) a call is for every member who is not
// Self or a service member, and everyone in it is heard. m is not changed.
func (m *Matrix) WithCallers(callers func(id.UserID) bool) *Matrix {
	c := *m
	c.callers = callers
	return &c
}

// WithPeople is m with a tile for each of the far side's people in the calls JoinCall
// joins, as join joins them (m8b-plan D66) with video: unless that is VideoNone, a tile
// shows its person's camera (D73). Our own tile hides behind them (D70). Without it (nil)
// ShowPeople does nothing, and everyone is heard on the call's own track. m is not changed.
func (m *Matrix) WithPeople(join PersonJoin, video VideoMode) *Matrix {
	c := *m
	c.person, c.personVideo = join, video
	return &c
}

// WithStart is m with the calls JoinCall joins counted from since (rtc.Join), also when our
// own tile comes back: they are part of a call that has run since then. Zero: from the join.
// m is not changed.
func (m *Matrix) WithStart(since time.Time) *Matrix {
	c := *m
	c.since = since
	return &c
}

// NewMatrix is OpenMatrix after the same checks JoinCall makes, so a misconfiguration
// of the standalone room fails at startup.
func NewMatrix(ctx context.Context, cli *mautrix.Client, room id.RoomID, hc *http.Client, log zerolog.Logger) (*Matrix, error) {
	info, err := rtc.Prepare(ctx, cli, room, log)
	if err != nil {
		return nil, err
	}
	svc, err := rtc.ServiceURL(ctx, cli)
	if err != nil {
		return nil, err
	}
	log.Info().Str("room_version", info.Version).Str("livekit_service_url", svc).
		Strs("members", userStrings(info.Members)).Msg("room ready")
	return OpenMatrix(cli, room, hc, log), nil
}

// Notice posts an m.notice in the room.
func (m *Matrix) Notice(ctx context.Context, text string) error {
	return SendNotice(ctx, m.cli, m.room, text)
}

// SendNotice posts an m.notice as cli, its body marked sensitive: mautrix logs every
// request body otherwise (at debug, and on failure at error), and a notice names the
// contact (m5-plan §10). Such a name need not be valid UTF-8, which JSON has to be.
func SendNotice(ctx context.Context, cli *mautrix.Client, room id.RoomID, text string) error {
	_, err := cli.MakeFullRequest(ctx, mautrix.FullRequest{Method: http.MethodPut,
		URL:              cli.BuildClientURL("v3", "rooms", room, "send", event.EventMessage.Type, cli.TxnID()),
		RequestJSON:      &event.MessageEventContent{MsgType: event.MsgNotice, Body: strings.ToValidUTF8(text, "\uFFFD")},
		SensitiveContent: true})
	return err
}

// JoinCall checks the room (members, power levels and encryption may have changed
// since the last call), finds its LiveKit service and sends our call.member with its
// delayed leave; ConnectMedia does the rest.
func (m *Matrix) JoinCall(ctx context.Context, video VideoMode) (MatrixCall, error) {
	info, err := rtc.Prepare(ctx, m.cli, m.room, m.log)
	if err != nil {
		return nil, err
	}
	svc, err := rtc.ServiceURL(ctx, m.cli)
	if err != nil {
		return nil, err
	}
	join := func(ctx context.Context) (membership, error) {
		mem, err := rtc.Join(ctx, m.cli, m.room, info, svc, video.intent(), m.since, m.log)
		if err != nil {
			return nil, fmt.Errorf("join the MatrixRTC call: %w", err)
		}
		m.log.Info().Str("state_key", logid.Mask(mem.StateKey())).Stringer("event_id", mem.EventID()).
			Str("intent", string(video.intent())).Msg("call.member sent")
		return mem, nil
	}
	mem, err := join(ctx)
	if err != nil {
		return nil, err
	}
	c := newMatrixCall(m.cli, m.room, info, mem, video, m.log)
	c.own.join = join
	c.hc, c.svc = m.hc, svc
	c.setCallers(m.callers)
	c.person, c.personVideo = m.person, m.personVideo
	return c, nil
}

// ConnectMedia gets a LiveKit token, joins LiveKit and publishes our tracks. Remote
// audio goes through one ring per participant into the call's mixer (AudioOut). Unless
// the call bridges no video, the remote cameras are reported from the join on and the
// forwarded one is subscribed at once (m7-plan D23), behind the VP8 stage built here.
// Call it once, on the call's goroutine.
func (c *matrixCall) ConnectMedia(ctx context.Context, codec media.VideoCodec) error {
	c.codec = codec
	c.buildVP8()
	room, token, join, err := c.joinLiveKit(ctx)
	if err != nil {
		return err
	}
	c.setRoom(room)
	if c.mode != VideoNone {
		c.camerasDone.Add(1)
		go c.cameras()
	}
	began := time.Now()
	if err := c.publish(ctx, room); err != nil {
		return err
	}
	c.log.Info().Int64("token_ms", token.Milliseconds()).Int64("join_ms", join.Milliseconds()).
		Int64("publish_ms", time.Since(began).Milliseconds()).Msg("joined the media")
	go c.watch()
	return nil
}

// joinLiveKit gets a LiveKit token and joins with it. Only lk-jwt creates the room, when it
// hands out the token, and LiveKit removes a room some 20 s after the last one left: a call
// soon after another can get its token for the old room and find it gone (404). That is no
// reason to end the call: a new token creates the room again, so it takes one and joins
// again until rejoinWindow is over. Every other error is final. token and join are how long
// the last try's two steps took.
func (c *matrixCall) joinLiveKit(ctx context.Context) (room *lk.Room, token, join time.Duration, err error) {
	var began time.Time // the first join: a slow token costs no try, a slow join all others
	delay := rejoinDelay
	for try := 1; ; try++ {
		asked := time.Now()
		sctx, cancel := context.WithTimeout(ctx, sfuTimeout)
		sfu, err := rtc.GetSFU(sctx, c.hc, c.cli, c.svc, c.room)
		cancel()
		if err != nil {
			return nil, 0, 0, fmt.Errorf("get a LiveKit token from lk-jwt: %w", err)
		}
		joining := time.Now()
		if began.IsZero() {
			began = joining
		}
		room, err := lk.Join(ctx, c.lkOptions(sfu.URL, sfu.JWT))
		if err == nil {
			if try > 1 {
				c.log.Info().Int("try", try).Float64("after_s", time.Since(began).Seconds()).Msg("joined LiveKit with a new token")
			}
			return room, joining.Sub(asked), time.Since(joining), nil
		}
		if !errors.Is(err, lk.ErrNoRoom) || time.Since(began)+delay > rejoinWindow {
			return nil, 0, 0, err
		}
		c.log.Warn().Err(err).Int("try", try).Msg("LiveKit has no such room: joining again with a new token")
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, 0, 0, ctx.Err()
		}
		delay = min(2*delay, rejoinMaxDelay)
	}
}

// buildVP8 builds the VP8 stage for a far side that takes c.codec, unless the call bridges
// no video; ConnectMedia calls it once, before the join, and Hangup closes it.
func (c *matrixCall) buildVP8() {
	switch {
	case c.mode == VideoNone:
	case c.codec == media.VP8:
		c.setVP8(vp8Pass{out: c.toFar.WriteVideo, needKey: c.cameraKeyframe})
	default:
		c.setVP8(transcode.New(c.toFar.WriteVideo, c.cameraKeyframe, c.cameraFailed,
			c.log.With().Str("mod", "transcode").Logger()))
	}
}

// setRoom makes room the call's LiveKit room, under mu because cameraKeyframe reads it on
// the far leg's goroutines, already during the join. The others that read it are the
// call's own and those ConnectMedia starts after this.
func (c *matrixCall) setRoom(room lkRoom) {
	c.mu.Lock()
	c.lk = room
	c.mu.Unlock()
}

// lkOptions are the call's options for joining LiveKit at url with token. Unless the
// call bridges no video, they report the remote cameras, whose events wait for cameras
// (kick holds one). With callers, only those are heard and seen.
func (c *matrixCall) lkOptions(url, token string) lk.Options {
	o := lk.Options{URL: url, Token: token, Log: c.log.With().Str("mod", "lk").Logger(),
		OnAudio: c.onAudio, OnAudioEnd: c.onAudioEnd}
	if c.mode != VideoNone {
		o.OnCamera = c.onCamera
	}
	if c.callers != nil {
		o.Hears = c.hears
	}
	return o
}

// hears is lk.Options.Hears of a call with callers (m8b-plan D68): whether identity,
// lk-jwt's "@user:hs:DEVICE", is a device of one the call is for. Any other form is
// nobody's: only a client in Element's Matrix 2.0 mode has one, and its membership cannot
// answer our ring either.
func (c *matrixCall) hears(identity string) bool {
	user := id.UserID(identity[:max(strings.LastIndexByte(identity, ':'), 0)])
	if _, _, err := user.Parse(); err != nil {
		c.unreadable.Do(func() {
			c.log.Warn().Str("identity", logid.Mask(identity)).
				Msg("not hearing LiveKit participants whose identity names no Matrix user")
		})
		return false
	}
	return c.For(user)
}

// setVP8 makes s the VP8 stage, and loadVP8 reads it: RequestKeyframe does from the
// leg's goroutines.
func (c *matrixCall) setVP8(s vp8Stage) {
	c.mu.Lock()
	c.vp8 = s
	c.mu.Unlock()
}

func (c *matrixCall) loadVP8() vp8Stage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.vp8
}

// publisher is the part of *lk.Room that publishes our tracks (an interface so the
// camera's failure is testable offline).
type publisher interface {
	Publish(ctx context.Context, name string, src media.Source, clk media.Clock) error
	PublishVideo(name string, codec media.VideoCodec, requestKeyframe func()) (media.VideoSink, error)
}

// publish publishes the microphone and then, for every call that bridges video, the
// camera, muted until the far side's first key frame (m6-plan D15), behind its rotate
// stage (§14: frames that need a turn are re-encoded upright, the others pass through).
// Without the camera the call goes on audio-only: video is optional (V1).
func (c *matrixCall) publish(ctx context.Context, room publisher) error {
	// Detached from ctx: the pacer runs until Hangup closes the room.
	if err := room.Publish(context.WithoutCancel(ctx), "rtc-bridge", &c.tx, media.RealClock{}); err != nil {
		return fmt.Errorf("publish our track: %w", err)
	}
	if c.mode == VideoNone {
		// Not "camera track not published", which is an Error that docs/m6.md greps for.
		c.log.Info().Msg("no camera track: this call bridges no video")
		return nil // c.toMatrix keeps no sink: the far side's frames are dropped
	}
	cam, err := room.PublishVideo("rtc-bridge camera", c.codec, c.askFarSideKey)
	if err != nil {
		c.log.Error().Err(err).Msg("camera track not published") // the call goes on audio-only
		return nil
	}
	// Its requester is the camera's too: the stage asks only for its own needs, and
	// LiveKit's requests reach the far side the same way on both routes.
	c.rot = rotate.New(cam, c.askFarSideKey, c.log.With().Str("mod", "rotate").Logger())
	c.toMatrix.Set(c.rot)
	return nil
}

// membership is the part of *rtc.Membership a call uses, stage the part of
// *rotate.Stage and lkRoom the part of *lk.Room (interfaces so the teardown and the
// cameras are testable offline).
type membership interface {
	EventID() id.EventID
	Leave(ctx context.Context) error
	Abandon(ctx context.Context) error
	Take() rtc.MembershipStats
}

// stage is the part of *rotate.Stage a call uses.
type stage interface {
	media.VideoSink
	Take() rotate.Stats
	Close()
}

type lkRoom interface {
	Bound() <-chan struct{}
	Heard() <-chan struct{}
	HungUp(identity string) bool
	Lost(identity string) bool
	Changes() <-chan struct{}
	Done() <-chan struct{}
	Reason() string
	Superseded() bool
	Take() lk.Stats
	Close()
	SubscribeCamera(sid string, out func(media.VideoFrame))
	SetCameraLow(sid string, low bool)
	PauseCamera(sid string)
	CameraKeyframe(sid string)
}

// matrixCall is Matrix's MatrixCall.
type matrixCall struct {
	cli         *mautrix.Client
	room        id.RoomID
	self        id.UserID
	members     []id.UserID          // whom Ring mentions: the joined members at JoinCall the call is for
	service     []id.UserID          // the service members at JoinCall
	callers     func(id.UserID) bool // the room's callers (Matrix.WithCallers); nil = every human
	person      PersonJoin           // the room's (Matrix.WithPeople); nil = no tiles
	personVideo VideoMode            // with it
	tiles       *tiles               // the far side's people; nil before ShowPeople; the call's goroutine only
	own         *ownTile             // our membership
	hc          *http.Client         // for lk-jwt (ConnectMedia)
	svc         string
	mode        VideoMode // JoinCall's: the ring's intent (the membership's is in own) and the camera
	lk          lkRoom    // nil until ConnectMedia joined LiveKit; set under mu (setRoom)
	rot         stage     // the camera's rotate stage; nil without a camera; the call's goroutine only
	log         zerolog.Logger
	mix         *media.Mixer
	tx          media.Switch      // what our track publishes
	sound       atomic.Int64      // MatrixStats.FirstSound in Unix ns, 0 = not yet
	toMatrix    media.VideoSwitch // VideoIn (WhatsApp → Matrix): to our camera track once it is published
	toFar       media.VideoSwitch // SendVideoTo's sink (Matrix → far side): the VP8 stage's picture and our camera state

	codec media.VideoCodec // ConnectMedia's, for our camera track and the VP8 stage

	kick        chan struct{}  // wakes cameras (camera.go); holds one
	stop        chan struct{}  // closed by Hangup: cameras returns
	camerasDone sync.WaitGroup // cameras, which Hangup waits for before it closes the room

	unreadable sync.Once // hears' warning
	teardown   sync.Once
	left       sync.Once // our own membership: left, or handed over
	done       chan struct{}

	// mu is never held while calling out, so the legs, the stages and pkg/lk may call
	// in at any time (RequestKeyframe runs inside the leg's WriteVideo, onCamera inside
	// pkg/lk's lock).
	mu          sync.Mutex
	rings       map[lk.RemoteTrack][]participant // live, oldest first
	keyframe    func()                           // VideoIn's requester; nil before VideoIn
	vp8         vp8Stage                         // the VP8 stage; nil before ConnectMedia and under VideoNone
	pick        picker                           // the remote cameras (D24)
	failed      bool                             // the VP8 stage failed: nothing is forwarded any more
	off         bool                             // our camera is off for the sink: the forwarded one went, or failed
	sink        bool                             // SendVideoTo set a sink: frames go to the stage
	limit       func() int                       // the sink's SendLimit; nil = it has none (limitedSink)
	fresh       bool                             // a new sink since cameras last ran, which knows no off yet
	localReason string
	reason      string
}

// participant is one remote track's mixer input.
type participant struct {
	ring   *media.Ring
	remove func()
}

var (
	_ MatrixCall   = (*matrixCall)(nil)
	_ VideoTarget  = (*matrixCall)(nil)
	_ VideoSource  = (*matrixCall)(nil)
	_ PeopleTarget = (*matrixCall)(nil)
)

func newMatrixCall(cli *mautrix.Client, room id.RoomID, info *rtc.RoomInfo, mem membership, mode VideoMode,
	log zerolog.Logger) *matrixCall {
	return &matrixCall{cli: cli, room: room, self: cli.UserID, members: info.Members, service: info.Service,
		own: newOwnTile(mem, log), mode: mode, log: log, mix: media.NewMixer(), kick: make(chan struct{}, 1), stop: make(chan struct{}),
		done: make(chan struct{}), rings: map[lk.RemoteTrack][]participant{}}
}

// setCallers limits the call to callers: For, and so the members Ring mentions.
func (c *matrixCall) setCallers(callers func(id.UserID) bool) {
	c.callers = callers
	c.members = slices.DeleteFunc(slices.Clone(c.members), func(u id.UserID) bool { return !c.For(u) })
}

// onAudio is lk.Options.OnAudio: a new ring in the mixer for every track start.
func (c *matrixCall) onAudio(t lk.RemoteTrack) media.Sink {
	r := media.NewRing(media.Samples(media.RingPrefill), media.Samples(media.RingMax))
	p := participant{ring: r, remove: c.mix.Add(r)}
	c.mu.Lock()
	c.rings[t] = append(c.rings[t], p)
	c.mu.Unlock()
	c.log.Info().Str("identity", logid.Mask(t.Identity)).Str("track_sid", t.TrackSID).Msg("remote audio track started")
	return r
}

// onAudioEnd is lk.Options.OnAudioEnd. The same track can start again (SDK restart)
// before the old reader saw EOF, so it removes the oldest ring of that track.
func (c *matrixCall) onAudioEnd(t lk.RemoteTrack) {
	c.mu.Lock()
	ps := c.rings[t]
	if len(ps) == 0 {
		c.mu.Unlock()
		return
	}
	if c.rings[t] = ps[1:]; len(c.rings[t]) == 0 {
		delete(c.rings, t)
	}
	c.mu.Unlock()
	ps[0].remove()
	c.log.Info().Str("identity", logid.Mask(t.Identity)).Str("track_sid", t.TrackSID).Msg("remote audio track ended")
}

// watch closes Done when LiveKit disconnects by itself. It tears nothing down: that
// is Hangup's, which must not run on an SDK goroutine (Close waits for the readers).
func (c *matrixCall) watch() {
	select {
	case <-c.lk.Done():
		c.finish("livekit: " + c.lk.Reason())
	case <-c.done:
	}
}

// Play sets what our track publishes from the next 20 ms frame on; nil = silence.
func (c *matrixCall) Play(src media.Source) {
	c.tx.Set(nil) // the old source can set no sound any more
	c.sound.Store(0)
	if src != nil {
		c.tx.Set(media.OnSound(src, func() { c.sound.Store(time.Now().UnixNano()) }))
	}
}

// ShowPeople gives each of people a tile until Hangup, if the room can join as them
// (Matrix.WithPeople). Call it once, after ConnectMedia, whose codec the tiles take.
func (c *matrixCall) ShowPeople(people People) {
	if c.person == nil {
		return
	}
	c.tiles = showPeople(people, c.person, c.personVideo, c.own, c.codec, c.log.With().Str("mod", "tiles").Logger())
}

// RoomMember tells the tiles, if any, who joined or left the room. On the call's goroutine.
func (c *matrixCall) RoomMember(user id.UserID, joined bool) {
	if c.tiles != nil {
		c.tiles.roomMember(user, joined)
	}
}

// VideoIn is what our camera track publishes: frames written before ConnectMedia
// published it, or when it could not be, are dropped. requestKeyframe replaces the
// previous one; inbound connects before ConnectMedia, outbound after it.
func (c *matrixCall) VideoIn(requestKeyframe func()) media.VideoSink {
	c.mu.Lock()
	c.keyframe = requestKeyframe
	c.mu.Unlock()
	return &c.toMatrix
}

// askFarSideKey is our camera track's requester (SDK goroutines and its writer): it asks
// VideoIn's far side for an IDR, if any (the camera track → WhatsApp direction; the
// other one is RequestKeyframe). It never blocks.
func (c *matrixCall) askFarSideKey() {
	c.mu.Lock()
	f := c.keyframe
	c.mu.Unlock()
	if f != nil {
		f()
	}
}

// AudioOut is the mix of every remote participant.
func (c *matrixCall) AudioOut() media.Source { return c.mix }
func (c *matrixCall) Done() <-chan struct{}  { return c.done }
func (c *matrixCall) Self() id.UserID        { return c.self }

func (c *matrixCall) For(user id.UserID) bool {
	return user != c.self && !slices.Contains(c.service, user) && (c.callers == nil || c.callers(user))
}

// Bound is nil (never ready) before ConnectMedia joined LiveKit.
func (c *matrixCall) Bound() <-chan struct{} {
	if c.lk == nil {
		return nil
	}
	return c.lk.Bound()
}

// Heard is nil (never ready) before ConnectMedia joined LiveKit.
func (c *matrixCall) Heard() <-chan struct{} {
	if c.lk == nil {
		return nil
	}
	return c.lk.Heard()
}

// HungUp is false before ConnectMedia joined LiveKit.
func (c *matrixCall) HungUp(identity string) bool { return c.lk != nil && c.lk.HungUp(identity) }

// Lost is false before ConnectMedia joined LiveKit.
func (c *matrixCall) Lost(identity string) bool { return c.lk != nil && c.lk.Lost(identity) }

// Changes is nil (never ready) before ConnectMedia joined LiveKit.
func (c *matrixCall) Changes() <-chan struct{} {
	if c.lk == nil {
		return nil
	}
	return c.lk.Changes()
}

// EndReason is "livekit: …" when LiveKit disconnected first, else the reason given
// to Hangup.
func (c *matrixCall) EndReason() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reason
}

// Hangup leaves the call the way a real client does: the membership first, so
// Element stops showing us (and stops ringing), then LiveKit. When another instance
// on our device took over (lk.Room.Superseded) it abandons the membership instead,
// which that instance shares. While our own tile is hidden (ownTile) there is no
// membership to end. The teardown runs once, also when Done is already
// closed (LiveKit disconnected); later calls wait for it. Never call it from an SDK
// callback or OnAudio/OnAudioEnd: closing the room waits for those goroutines.
//
// The tiles of ShowPeople leave at the same time as we do, so a stuck one does not keep us
// in the call; Hangup returns when all are gone, since the next call uses the same state
// keys.
func (c *matrixCall) Hangup(reason string) {
	c.mu.Lock()
	if c.localReason == "" {
		c.localReason = reason
	}
	c.mu.Unlock()
	c.teardown.Do(func() {
		if c.tiles != nil {
			c.tiles.stop(reason)
			defer func() { <-c.tiles.over }()
		}
		superseded := c.lk != nil && c.lk.Superseded()
		if superseded {
			c.log.Warn().Msg("another instance with this device took over the call; leaving the membership to it")
		}
		c.endMembership(superseded)
		// The cameras' goroutine, then the stages before the room: their ffmpegs are
		// killed, rotate never writes into a closed camera (which would only drop), and
		// nothing subscribes a camera of a room being closed.
		close(c.stop)
		c.camerasDone.Wait()
		if c.rot != nil {
			c.rot.Close()
		}
		if vp8 := c.loadVP8(); vp8 != nil {
			vp8.Close()
		}
		if c.lk != nil {
			c.lk.Close()
		}
	})
	c.finish(reason)
}

func (c *matrixCall) HandOver() { c.endMembership(true) }

// endMembership leaves our membership, or abandons it to another call or instance with the same
// state key. Only its first call does anything; there is nothing to end while our own tile is
// hidden.
func (c *matrixCall) endMembership(abandon bool) {
	c.left.Do(func() {
		mem := c.own.end()
		if mem == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), leaveTimeout)
		defer cancel()
		if abandon {
			if err := mem.Abandon(ctx); err != nil {
				c.log.Error().Err(logid.MaskError(err)).
					Msg("cancelling our delayed leave failed; if it fires, whoever has the membership now rejoins")
			}
		} else if err := mem.Leave(ctx); err != nil {
			c.log.Error().Err(logid.MaskError(err)).Float64("delayed_leave_s", rtc.DelayedLeave.Seconds()).
				Msg("leaving the MatrixRTC call failed; the delayed leave removes us within delayed_leave_s")
		}
	})
}

// finish closes Done once; the first reason wins, and a local Hangup's counts as
// first even if LiveKit reports its own disconnect during the teardown.
func (c *matrixCall) finish(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.done:
		return
	default:
	}
	if c.localReason != "" {
		reason = c.localReason
	}
	c.reason = reason
	close(c.done)
	c.log.Info().Str("reason", reason).Msg("matrix call ended")
}

// Ring rings the members Prepare found at JoinCall, with the call's intent (the same as
// its membership's). With none it sends nothing: a ring without mentions pushes nobody.
func (c *matrixCall) Ring(ctx context.Context, lifetime time.Duration) (id.EventID, error) {
	if len(c.members) == 0 {
		c.log.Warn().Msg("nobody else is in the room: not ringing; the call waits for a joiner until the ring timeout")
		return "", nil
	}
	return rtc.Ring(ctx, c.cli, c.room, c.own.current().EventID(), c.members, lifetime, c.mode.intent())
}

func (c *matrixCall) Present(ctx context.Context) (map[string]rtc.CallMember, error) {
	return rtc.CallMembers(ctx, c.cli, c.room, time.Now())
}

func (c *matrixCall) Stats() MatrixStats {
	s := MatrixStats{Rings: map[lk.RemoteTrack]media.RingStats{}}
	s.Membership, s.Hides = c.own.take()
	if c.lk != nil { // a failed ConnectMedia
		s.LK = c.lk.Take()
	}
	if c.rot != nil {
		s.Rotate = c.rot.Take()
	}
	if vp8 := c.loadVP8(); vp8 != nil {
		s.Transcode = vp8.Take()
	}
	if c.tiles != nil {
		s.Tiles = c.tiles.take()
	}
	if ns := c.sound.Load(); ns != 0 {
		s.FirstSound = time.Unix(0, ns)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s.CameraSwitches, c.pick.switches = c.pick.switches, 0
	s.CameraOn = c.pick.on()
	for t, ps := range c.rings {
		var sum media.RingStats
		for _, p := range ps { // normally one
			sum = sum.Add(p.ring.Take())
		}
		s.Rings[t] = sum
	}
	return s
}

// userStrings is users as the logs name them (logid.Mask: a ghost's ID carries its number).
func userStrings(users []id.UserID) []string {
	s := make([]string, len(users))
	for i, u := range users {
		s[i] = logid.Mask(string(u))
	}
	return s
}
