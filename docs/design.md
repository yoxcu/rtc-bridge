# rtc-bridge: design

How the bridge works and why, with the numbered decisions (D1, D2, …) that comments in the code refer to. It grew
with the project: early sections describe the state they were written in, and later decisions replace earlier ones
where they say so. "You" is the bridge's operator. References to `m6-plan`, `sg3-plan`, `docs/m7.md`,
`docs/research/…`, "question 3", "block 1b" and the like are to working notes that are not published; M0 to M8 and SG0
to SG6 are the project's milestones. "wrb" is short for this module.

## 0. What differs from common descriptions

| Brief says | Reality at the pinned versions | Consequence |
|---|---|---|
| meowcaller is "on top of whatsmeow" | `meowcaller.NewClient` takes `*github.com/polymorfa/hypermeow.Client` (an MPL fork of whatsmeow, package name still `whatsmeow`). Switched in PR #33 (pure import rewrite). An upstream `*go.mau.fi/whatsmeow.Client` does not type-check. Session DB schemas of the two diverge (v16 vs v18). | We vendor meowcaller and rewrite its imports back to upstream whatsmeow (D1), matching mautrix-whatsapp. Our session store is separate anyway. |
| "Source/Sink interfaces for PCM" | `AudioSource{ReadFrame() ([]float32, error)}` **pulled** by a 60 ms ticker, must return exactly 960 samples or nil; `AudioSink{WriteFrame([]float32)}` **pushed** from the relay receive goroutine, variable length, no reorder/PLC. 16 kHz mono float32. Wire codec is always MLow (Opus fallback not implemented). | We own jitter buffer, re-chunking, mixing. No passthrough possible; transcoding MLow↔Opus is mandatory. |
| "callbacks for call events" | No ring/answer timeout, media failure does **not** fire `OnEnd`, any `<reject>` from any device ends the call, offline-replayed stale offers are not filtered. Open bugs: silent/truncated **inbound** audio (#22 #24 #27 #36 #37 #40), late `Answer()` can lose inbound audio (#43, #49 unmerged). | Bridge watchdog + stale-offer filter. M1 explicitly tests a *delayed* answer, because M3 needs it. Likely need a small fork with PR #43/#49 cherry-picked. |
| whatsmeow "never implemented accepting a call" | Confirmed for upstream HEAD. | — |
| `org.matrix.msc3401.call.member` with "memberships" | The `memberships: [...]` array is legacy and **ignored on read** by current js-sdk. Today: one state event per device, state key `_@user:hs_DEVICE_m.call`, flat content. | §4.1 |
| foci / "oldest membership" | `focus_selection: "oldest_membership"` removed in newer js-sdk; EC sends `"multi_sfu"`. Shipped Element X Android (ruma caf1ac05) **requires** `livekit_alias` in `foci_preferred[]`, otherwise it parses the membership as empty: no call shown, no ring. | Bot sends the exact ruma-valid shape (§4.1). |
| MSC4195 = "OpenID token → lk-jwt-service" | Merged MSC4195 specifies a homeserver endpoint `POST /_matrix/client/v1/rtc/livekit/get_token`. Synapse does **not** implement it (only proxies it to lk-jwt-service in appservice mode, MSC4512). All shipping clients (EC 0.26.1 in Element Web + Element X Android, EC 0.26.1 in Element X iOS release 26.10.8; 0.28.1-rc.1 on nightly) publish via the legacy OpenID → `/sfu/get` flow, which yields LiveKit identity `@user:hs:DEVICE`. | Bot uses `/sfu/get` like the clients (only that identity format maps to a legacy membership). |
| MSC4075 "call notify" | Event sent today is `org.matrix.msc4075.rtc.notification` (`call.notify` deprecated). Declines: `org.matrix.msc4310.rtc.decline` (MSC4310 closed/folded into 4075 but type still used). MSC4075 is still open and renames things to `m.rtc.invite`. Element X Android rings only if `notification_type=="ring"` **and** an unexpired call.member exists within 3 s. | Bot sends its membership before the notification. |
| MSC4140 "delayed events for membership expiry" | Delayed events are a dead-man switch (leave `{}` delayed 18 s, restarted every 4 s in EC). Expiry is the separate `expires` field (4 h). | §4.2 |
| lk-jwt-service (implied Go) | Rewritten in **Rust** since v0.7.0 (AGPL-3.0). New env vars, new endpoints (`/get_token`, `/delegate_delayed_leave`). | `deploy/m0` uses `ghcr.io/element-hq/lk-jwt-service:0.9.0`. |
| Synapse `experimental_features` for MatrixRTC | `msc3266_enabled` removed in 1.153, `msc4222_enabled` removed in 1.164 (still needed below), `msc4140_enabled` **never existed** (MSC4140 is on iff `max_event_delay_duration` is set). Needed: `msc4143_enabled` + `matrix_rtc.transports`; optional `msc4075_enabled` (ring push rules, ≥1.163). | `deploy/m0`'s Synapse additions. |
| ".well-known rtc config" | Clients first query `GET /_matrix/client/unstable/org.matrix.msc4143/rtc/transports` (Synapse, `msc4143_enabled`). `.well-known` `org.matrix.msc4143.rtc_foci` is only the fallback. An empty or `url`-only transport list **breaks** Element X discovery (no fallback). | Configure both, identical `livekit_service_url`. |
| "Element Call often enables RED" | Element Call sets `red:false, dtx:true`, mono, ≤48 kbps. SFU strips RED for our Go subscriber anyway. | Expect DTX gaps; no RED handling. |
| "pion/opus is decode-only" | True for the only tag v0.1.0 (untagged main has a 48 kHz/20 ms CELT-only encoder). | libopus via `gopkg.in/hraban/opus.v2` (cgo), both directions. |
| `WriteSample(media.Sample{Data, Duration})` | `lksdk.LocalTrack.WriteSample(sample, *SampleWriteOptions)`; neither it nor pion's track paces — caller must pace. Samples written before bind are silently dropped. | Our 20 ms pacer starts on bind. |
| (new) EC delegated leave | EC POSTs (unauthenticated) to both `{livekit_service_url}/delegate_delayed_leave` and `{hs}/_matrix/client/unstable/io.element.msc4195/rtc/livekit/delegate_delayed_leave`; if either is non-404 (a CORS/network error counts as 404) it uses a **1 h** delayed leave delegated to lk-jwt-service, which in standalone mode cannot authenticate to Synapse ≥1.164. Result: crashed clients linger up to 1 h–4 h. | `deploy/m0`'s Apache vhost returns 404 for the transport path; stock Synapse already 404s the HS path; `deploy/m0/check.sh` asserts both. EC keeps its own 18 s/4 s loop. |
| (new) Licensing | Both libsignal flavours pulled in by whatsmeow/hypermeow are GPL-3.0. | Bridge license must be GPL-compatible: AGPL-3.0-or-later (same as mautrix-whatsapp). |

## 1. Pins

| Component | Pin | Note |
|---|---|---|
| Go | toolchain go1.27.2, `go 1.26.8` directive | floor set by server-sdk-go |
| meowcaller | upstream `59cb690` plus our commits: the branch `rtc-bridge` of github.com/yoxcu/meowcaller | used via `replace` in `go.mod`; built on `go.mau.fi/whatsmeow` instead of hypermeow (D1) |
| whatsmeow | `go.mau.fi/whatsmeow v0.0.0-20261216173742-6986d8707c02` (M5: mautrix-whatsapp's pin) | same API surface meowcaller uses; its `store/sqlstore` + `mattn/go-sqlite3` for our own session DB |
| mautrix | `maunium.net/go/mautrix v0.34.0` (M5: mautrix-whatsapp's pin) | with `go.mau.fi/util` v0.12.0; encodes with `encoding/json/v2`: Go 1.27, or 1.26 with `GOEXPERIMENT=jsonv2` |
| LiveKit SDK | `github.com/livekit/server-sdk-go/v2 v2.19.0` | lifts pion dtls 3.1.8 / sctp 1.11.1 / datachannel 1.6.2 under meowcaller: signatures checked compatible, behaviour only testable live (M1 runs with the lifted versions on purpose, see §6) |
| Opus | `gopkg.in/hraban/opus.v2 v2.0.0-20230925203106-0188a62cb302`, build tag `nolibopusfile` | same module path LiveKit's media-sdk uses → one cgo copy; needs `libopus-dev` + `pkg-config` |
| jitter buffer | none: own `pkg/media/reorder.go` (M2) | `media-sdk/jitter` rejected: it delivers duplicates twice, wraps its loss counter and reports only cumulative loss (docs/research/m2-verify.md media §3) |
| Infra | `livekit/livekit-server:v1.13.10`, `ghcr.io/element-hq/lk-jwt-service:0.9.0` | both ≥2 weeks old |
| ffmpeg (M6b) | no pin: the image's own, found on `PATH` (Alpine 3.24's in the fork image, which upstream already installs; Debian trixie's in the standalone one); needs libx264 and the `transpose`, `hflip`, `vflip` filters | tested here with ffmpeg 8.0.1; `docs/m6.md` 2.2 checks the fork image |
| Peers (reference) | Element Web 1.12.33 (host js-sdk v45.0.0, embedded EC 0.26.1 → js-sdk 24929be); Element X Android v26.10.1 (sdk-android 26.10.23) and Element X iOS release/26.10.8 (rust components 26.10.24), both rust-sdk 8de215a0 → ruma caf1ac05, both embedded EC 0.26.1. Nightly only: iOS EC 0.28.1-rc.1 (js-sdk 3f05dc4) | |

## 2. Data flow and formats

Internal audio format everywhere: **mono float32, 16 kHz**, internal frame = **20 ms = 320 samples**.
libopus encodes from and decodes to 16 kHz directly, so there is **no resampler** anywhere. The RTP clock
stays 48 kHz (taken from the negotiated codec at bind; 20 ms → 960 ticks).

```
 WhatsApp peer                               bridge                                          LiveKit SFU
                    meowcaller relay-rx goroutine
 MLow/SRTP ──────▶  OnParticipantAudio (decoded, 16k; D80)
                         │ copy, never blocks
                         ▼
                    one ring per device (16k, prefill 100 ms, drop-oldest > 300 ms), mixed
                         │  pacer goroutine, ticker 20 ms (starts on LocalTrack bind)
                         ▼
                    opus.Encoder(16000, 1, AppVoIP) 32 kb/s, inband FEC on (10 % expected loss, else no LBRR), DTX off
                         ▼
                    LocalTrack.WriteSample({Data, Duration: 20ms}, {AudioLevel}) ─────────────▶ opus/48000/2 track
                                                                                                "@bot:hs:DEVICE"
                    one goroutine per subscribed remote audio track
 ◀──────────────    track.ReadRTP() ◀──────────────────────────────────────────────────────── opus (EC: mono, DTX)
                         ▼
                    Reorder (60 ms, driven by SetReadDeadline) → OpusStream: seq gap → FEC(next)/PLC,
                         │   contiguous seq + ts gap → DTX: ≤ 60 ms zeros (the ring's pacer fills the rest)
                         ▼  opus.Decoder(16000,1), scratch 1920 samples (120 ms)
                    per-participant ring (16k, prefill 80 ms, cap 300 ms, drop-oldest)
                         ▼
                    mixer (sum all participant rings, soft-clip) ◀── pulled
 MLow/SRTP ◀──────  AudioSource.ReadFrame() → exactly 960 samples or nil
                    meowcaller send ticker goroutine (60 ms)
```

- No mix-minus problem: the bot subscribes only to remote tracks, so WhatsApp audio never loops back to
  WhatsApp; Matrix participants hear each other directly via the SFU and WhatsApp via the bot's track.
- No AEC needed: nothing acoustic happens in the bridge; both ends do their own echo cancellation.
- Clock drift (two free-running local tickers against two remote clocks) is handled only by the
  drop-oldest/insert-silence policy of the rings. Good enough for a PoC, measurable in logs (§6).
- Buffer sizes are proposals, not source-derived; they are config knobs with these defaults.

## 3. Package layout and the interfaces that keep video/E2EE/group open

M5 moved `internal/` to `pkg/` (D9: the fork imports the packages); this document names them as they are now.

```
cmd/rtc-bridge/        main: subcommands wa-test, lk-test, run; (M6) the video verdict, the wa-test -video probe;
                          (M7) the probe writes through the leg's VideoIn, lk-test -camera, run's send verdict
pkg/media/                NO network deps; fully offline-testable
    pcm.go                the one format (mono float32, 16 kHz, 20 ms frames) as constants; no Format struct
    iface.go              Source (pull, non-blocking), Sink (push, non-blocking)
    ring.go               bounded SPSC ring with prefill/drop policy + stats; any read/write length, so it
                          is also the 60 ms ↔ 20 ms re-chunker (no separate rechunk.go)
    clock.go              injectable ticker + Pump (the pacer) so pipeline tests run in virtual time
    wav.go, clip.go       WAV reader/writer, in-memory looping Source, test tones
    mixer.go              (M3) N sources → 1, soft clip
    switch.go             (M3) swappable Source (Play target)
    opus.go, opus_toc.go  (M2) Encoder/Decoder (cgo libopus) with FEC/PLC; pure-Go TOC duration; LBRR shim
    reorder.go            (M2) reorder window, loss runs, late/dup, resync; no goroutine, caller's clock;
                          (M7) the window is the caller's: 64 slots for audio, 512 for the camera (D36)
    opusstream.go         (M2) loss/DTX classifier + decoder → timeline-continuous PCM into a Sink
    level.go              (M2) RFC 6464 audio level for the publisher's header extension
    video.go              (M6) VideoFrame (one H.264 access unit), VideoSink, VideoSwitch, VideoRxStats;
                          (M7) VideoTxStats and the one IVF writer; (SG6) VideoFrame.Codec (H.264 or VP8),
                          VideoClock (an outgoing track's RTP time)
    h264.go               (M6) the one Annex-B NAL scan: NALTypes, KeyFrame, SplitAccessUnits, ParameterSets,
                          VideoSize (an SPS's picture size)
pkg/wa/                   meowcaller + upstream whatsmeow session: pairing, stale-offer filter, call wrapper (Leg);
                          (M6) video.go: the Leg as a VideoSource, raw video states; (M7) send.go: the Leg as a
                          VideoTarget, our camera state follows the Matrix camera (D29, D30); Session.Dial(video);
                          (M8b) people.go: a group call's voices, one per member, and the mix of those not taken
pkg/matrix/rtc/           (M2) preflight, rtc/transports, call.member + delayed-leave keep-alive, /sfu/get;
                          (M3) notification, decline. Takes a *mautrix.Client (it carries UserID + DeviceID)
pkg/lk/                   (M2) Room join with {url,jwt}, paced Opus publish, audio subscribe + reader per track
                          (Reorder → OpusStream → caller's Sink); (M6) video.go: our camera track (PublishVideo,
                          one writer goroutine: RTP clock D16, mute state D17); (M7) remotecamera.go, vp8.go: the
                          remote cameras (events, SubscribeCamera/PauseCamera/CameraKeyframe, the VP8 assembler,
                          D23, D36); subscribe.go: subscriptions re-asserted after an SDK restart (D35);
                          hangup.go: who left on purpose (HungUp, D75); lost.go: whose media stopped (Lost, D75)
pkg/bridge/               Leg + Connect/Disconnect; (M3) Matrix leg (matrix.go: room, call.member + LiveKit) and
                          RunInbound state machine (inbound.go); (M4) RunOutbound on the same core (call.go);
                          (M7) camera.go: the Matrix leg as a VideoSource (the picker D24, the VP8 stage);
                          (M8b) people.go: one tile per person of a group call (D66), owntile.go: the call's own
                          membership, hidden while tiles carry everyone (D70);
                          hold.go: a lost connection: the far side's pause, and the hold (D75)
pkg/portal/               (M5) the forks' call layer: per-login hub, ghost identity, portal events;
                          (SG5) of any network: network.go (Network: devices, keys, defaults) and the Session a
                          login's calls go through; no network's code, no bridgev2 (SD72);
                          (M6) setting.go: the per-user call setting off | voice | video and its bot command (D21);
                          (M7) callcommand.go: the bot command call (D42)
pkg/waportal/             (SG5) WhatsApp's half of pkg/portal: its Network, a wa.Session as a Session, its example config
                          (Signal's is pkg/connector/signalcalls in the Signal fork, SD78)
pkg/ffpipe/               (M7) the ffmpeg process core of both video stages (D34): one process at a time, fed on
                          stdin, AVI read back frame by frame, a watchdog, kill and reap, one failure per process
pkg/rotate/               (M6b) the rotate stage: a VideoSink in front of the camera that turns a picture which
                          needs it with one ffmpeg process (decode, transpose, x264 Constrained Baseline; AVI
                          framing out), and passes every other frame through unchanged; (M7) on pkg/ffpipe;
                          (SG6) turns VP8 to VP8 (libvpx) the same way
pkg/transcode/            (M7) the VP8 stage: the forwarded Matrix camera's VP8 as H.264 Constrained Baseline for
                          WhatsApp, one ffmpeg per call, an IDR on the frame after WhatsApp asks (D22, D25-D28)
pkg/logid/                (M5) masked IDs for the log rule: phone numbers and (SG5) Signal account IDs, one Mask (SD76)
pkg/internal/e2evideo/    (M6) shared e2e helpers (fake camera, viewer, ffmpeg check); (M7) the Matrix camera's
                          Publisher (VP8 simulcast) and the Capture (the fake WhatsApp leg's target); e2e tag only
pkg/internal/fakeffmpeg/  (M7) the fake ffmpeg of the stages' offline tests (a re-exec of the test binary)
```

```go
// media
type Source interface{ ReadPCM(dst []float32) bool } // fills len(dst); false = nothing (treat as silence); never blocks
type Sink interface{ WritePCM(src []float32) }       // copies; never blocks

// bridge
type Leg interface {
    Play(src media.Source)            // what this leg sends to its far side, pulled at the leg's own pace; nil = silence
    AudioOut() media.Source           // audio received from its far side (already mixed); exactly one puller
    Hangup(reason string)
    Done() <-chan struct{}            // closed exactly once, after which EndReason is final
    EndReason() string                // a normal end is not an error, so no Err()
}
func Connect(a, b Leg)                // each plays the other's AudioOut; (M6) then wires video where it can
func Disconnect(a, b Leg)             // (M7) Connect's inverse: no audio played, no video sent, both ways

// (M6) video: optional interfaces next to Leg (no fake changes, no new call states); (M7) both legs have both
type VideoSource interface {
    SendVideoTo(sink media.VideoSink) // where this leg's received video goes; nil = drop
    RequestKeyframe()                 // the far side wants an IDR soon; never blocks
}
type VideoTarget interface {
    // where video for the far side is written; the leg calls requestKeyframe when its far side needs an IDR,
    // possibly from inside WriteVideo: it must not block
    VideoIn(requestKeyframe func()) media.VideoSink
}
type FarVideo interface {            // (M7) the far leg's own extras, asserted by the state machine (D37)
    VideoStats() (rx media.VideoRxStats, tx media.VideoTxStats) // since the previous call; one taker
    RefuseVideo()                    // this call takes no video (VideoNone): WhatsApp's phone turns it to voice
}
type Pausable interface {            // (D75) a far leg that can stop all media it sends while the call goes on
    PauseMedia(paused bool)          // wa.Leg; not Signal's
}
// media
type VideoSink interface {
    WriteVideo(f VideoFrame) // one encoded picture, its codec, RTP time and orientation; never blocks
    SetVideoActive(on bool)  // false = the far side's camera went off, true = on again; frames decide the picture
}
```
`Connect` wires `from.SendVideoTo(to.VideoIn(from.RequestKeyframe))` for each direction where `from` is a
`VideoSource` and `to` a `VideoTarget`. Since M7 both directions exist, and each leg converts at its own edge, so
what they hand each other stays H.264 in a WhatsApp call. (SG6) `CallOptions.Network.Codec` is the far side's codec
(`sigleg.Network`, `waportal.Network`: each also has its name and dial timeout):
for VP8 (Signal) our camera track is VP8 and `vp8Pass` takes the transcoder's place, so the frames and the key
frame requests go straight through. WhatsApp → Matrix (M6): `wa.Leg` is the source, the Matrix leg the
target (its sink is the rotate stage, `pkg/rotate`, in front of the LiveKit camera track). Matrix → WhatsApp (M7):
the Matrix leg is the source (it forwards one remote VP8 camera through the VP8 stage, `pkg/transcode`, and is the
only caller of the sink's `SetVideoActive`), `wa.Leg` the target (its send half decides what WhatsApp is told about
our camera, from the frames and `SetVideoActive`). A keyframe request goes to the encoder whose stream the
requester decodes: WhatsApp's requests reach our own x264 in the VP8 stage; a PLI to the SFU only serves our VP8
decoder.

What a call does with video is one per-call value, `bridge.CallOptions.Video` (`bridge.VideoMode`: `VideoBridged`,
the zero value, a voice call with the cameras bridged; `VideoCall`, the same rung and joined as a video call, and
(M7) dialled as a WhatsApp video call when it starts in Matrix; `VideoNone`, no camera either way), given at the
admission and passed through `MatrixRoom.JoinCall` into the membership, the ring, our camera's publish and (M7) the
subscription of the Matrix camera. Video never stalls audio: every video callback only counts, stores or does a
non-blocking send.

Later extensions slot in without touching the glue (video was the first, M6);
MatrixRTC E2EE = an SFrame transformer inside `pkg/lk` between Opus and RTP plus key exchange in
`pkg/matrix/rtc`. Group calls (M8) are **not** more than one WA leg feeding the mixer: a WhatsApp group call is one
meowcaller `Call` (one relay, one key epoch, one send pipeline), so it is one `wa.Leg` as a 1:1 call is (§7 D44).

**One tile per WhatsApp person (M8b, §7 D66-D73).** On the Matrix side a group call has more than one participant: the
bridge bot, which is the call (it rings, hears you, ends it), and one more `matrixCall` per connected person, joined as
that person's ghost, which hears nobody and is for nobody.

```
wa.Leg --People--> tiles (one loop) --> matrixCall as ghost A, for nobody
   |                               \--> matrixCall as ghost B, for nobody
   +-- AudioOut = the voices without a tile --> the bot's matrixCall
   <----------- your voice and camera -------- the bot's matrixCall, for you
```

- The leg keeps one voice per member (`Leg.People`, from meowcaller's per-participant audio). `Person.Take` moves a
  voice out of the leg's `AudioOut`, `Return` puts it back, so each voice is in exactly one place.
- `Connect` wires it as it wires video, through optional interfaces (`PeopleSource`, `PeopleTarget`): the call state
  machine knows nothing of people, and a leg without them (a DM call, Signal) has no tiles.
- `tiles` (`pkg/bridge/people.go`) compares who is connected with who has a tile and does the rest: joins, leaves,
  retries, bursts. `pkg/portal`'s `joinPerson` supplies the join, in group portals only.
- `ownTile` (`pkg/bridge/owntile.go`) holds the bot's membership and hides or shows it. Only the membership goes:
  Element Call plays no audio of an identity without one, while LiveKit stays connected and the bot still hears you.

## 4. Matrix side

**Bot identity (decision D2):** a plain user (e.g. `@wa-rtc:hs`) with a password login done once with a fixed
`device_id` (`WARTCBRIDGE`), token persisted in the data dir. Not an appservice: Synapse refuses `/sync` for an
appservice's sender user, it would need a registration + Synapse restart, and it must not interact with
mautrix-whatsapp's appservice. Ask an admin to lift its rate limits (`override_ratelimit`).

### 4.1 Wire format the bot sends (validated against js-sdk 24929be and ruma caf1ac05; still to check against js-sdk 3f05dc4 (iOS nightly EC 0.28.1-rc.1) and Element Web's host js-sdk v45.0.0 — fa4772a is EC 0.28.0, which no client ships)

```
PUT /_matrix/client/v3/rooms/{room}/state/org.matrix.msc3401.call.member/_@wa-rtc:hs_WARTCBRIDGE_m.call
{ "application":"m.call", "call_id":"", "scope":"m.room", "device_id":"WARTCBRIDGE",
  "membershipID":"@wa-rtc:hs:WARTCBRIDGE", "expires":14400000, "m.call.intent":"audio",
  "focus_active":{"type":"livekit","focus_selection":"multi_sfu"},
  "foci_preferred":[{"type":"livekit","livekit_service_url":"<exactly as in rtc/transports>","livekit_alias":"<room id>"}] }
leave: same state key, content {}
```
Confirmed 2026-10-28 against a real Element Call membership on the test server: same field set and
values (incl. `focus_selection:"multi_sfu"`, `livekit_alias` = room id, `m.call.intent:"audio"`, no `created_ts`
on first join). The Element X participant's event has the identical field set; only `m.call.intent` is `"video"`,
because Element X starts non-DM calls with video intent. Media from both clients ran over UDP 7882 via the server's
own LiveKit, and LiveKit room names matched base64(sha256(JSON([room_id,"m.call#ROOM"]))).
State key without leading `_` only for room versions `org.matrix.msc3757*`/`msc3779*`. The bot takes
`livekit_service_url` from the same `/rtc/transports` response the clients use (byte-exact string
comparison in EC 0.28). Our contents are maps, whose keys mautrix sends in random order: tests compare content, not
text.

### 4.2 Lifecycle and timers
1. schedule delayed leave (**corrected in M2**, see docs/research/m2-verify.md matrix §1-2): only the query form
   `PUT /_matrix/client/v3/rooms/{room}/state/org.matrix.msc3401.call.member/{state_key}?org.matrix.msc4140.delay=18000`
   body `{}`. It is what EC 0.26.1 and Element Web's host js-sdk send, and it works on Synapse 1.157.2 (the test server) and
   1.164; the `delayed_event/` PUT does not exist on 1.157.2. Synapse removes the query form after 2026-12-31: add
   the new endpoint when the test server upgrades. Gate on `/versions` `org.matrix.msc4140` (a 403 is ambiguous). Before
   scheduling, cancel our own pending delayed leaves on the same state key (a crashed earlier run's leave would
   otherwise fire 18 s later and remove the new membership). Scheduling counts against `rc_message`.
   Confirmed on a local Synapse 1.164: both forms return `{delay_id}`; `POST .../delayed_events/{id}/restart|send`
   work; a restart after `send` returns 404 `M_NOT_FOUND` (treat as "already gone"). `rc_delayed_event_mgmt` is
   one per-user bucket shared by restart/send/cancel (failed calls included): the 4 s loop is far below it, but
   burst retries hit 429 after ~20 calls, so retries back off.
2. OpenID token → `POST {livekit_service_url}/sfu/get {room, openid_token, device_id}` → `{url, jwt}`
   (right before connecting: lk-jwt creates the LiveKit room, which disappears 20 s after the last participant leaves)
3. send the join state event; 4. connect LiveKit + publish; 5. restart delayed leave immediately, then every 4 s
   via `POST /_matrix/client/unstable/org.matrix.msc4140/delayed_events/{id}/restart` (both versions), and read
   our call.member back; on 404 `M_NOT_FOUND` or an empty member: reschedule and re-send the join.
On leave: `POST .../delayed_events/{id}/send` (an overwrite does **not** cancel a delayed event in Synapse). When
LiveKit kicked us for a duplicate identity, or our next call in the room takes the membership over (D91), cancel instead of
send: the other one owns the membership.
Verified locally on 1.157.2 (M2): keep-alive, clean leave, SIGKILL → member cleared ~18 s later, kill + instant
restart → stale leave cancelled and the new membership survives.
A human's leave by itself does not say whether they hung up or were lost: D75.
Max call duration 3 h 50 min → never needs the `expires` refresh dance (deliberate simplification).

### 4.3 Ringing / declines
- Bot → room (inbound WA call): after its own join, `org.matrix.msc4075.rtc.notification`
  `{m.mentions:{user_ids:[humans],room:false}, notification_type:"ring", m.relates_to:{rel_type:"m.reference",
  event_id:<own member event>}, sender_ts, lifetime:90000, m.call.intent:"audio"}`.
- Room → bot (outbound WA call, M4, D8): the trigger is a **`!call +<number>` message** (m.text, not an edit,
  not from the bot) while no call is active, not a membership appearing. The bot joins the room's call, rings
  the room with the same notification as above (lifetime = ring timeout) and plays a ringback tone; it dials
  WhatsApp once the **first human membership is active** (at once if someone is already in the call), so the
  callee never answers into silence. A decline of the bot's ring (`org.matrix.msc4310.rtc.decline`
  `{m.relates_to:{rel_type:"m.reference",event_id:<notification>}}`) or the ring timeout before anyone joined
  means nothing is dialled. Element Call needs nothing new: joiners don't wait for a pickup
  (`docs/research/m4-verify.md`). M5 replaces `!call` with the portal's contact.
- Accept parsing must accept both ring shapes (EC 0.26.1 without `slot_id`/sticky key, 0.28 with).

## 5. Goroutines (per process / per call)

| Goroutine | Owner | Must not |
|---|---|---|
| whatsmeow event dispatch (runs `OnIncomingCall`, under `eventHandlersLock.RLock`) | meowcaller | block, call `AddEventHandler` — we only filter, (optionally `Answer()`), and hand off to a channel |
| meowcaller relay-rx (calls our Sink) | meowcaller | block → copy into ring only |
| meowcaller 60 ms send ticker (calls our Source → mixer) | meowcaller | block → mixer reads rings only |
| WA→LK pacer, 20 ms | us | — |
| one RTP reader per subscribed track (spawned by pion `OnTrack`) | us | — |
| LiveKit callbacks (`OnTrackPublished` runs under the room lock) | SDK | call `Room.Get*` → dispatch to our goroutine |
| Matrix sync loop | us | — |
| delayed-leave restarter (4 s) | us | — |
| bridge call state machine (one per call, owns all transitions; everyone else sends it events) | us | — |
| (M8b) a group call's tiles: one loop that owns their state; each join, hangup, hide and return on its own goroutine, reported back to the loop | us | block → requests run outside the loop |
| watchdog (inside state machine: ring 90 s, no media 30 s after answer, inbound silence 10 s, max 3 h 50; none of the silence ones during a hold or a pause, D75) | us | — |

Teardown: meowcaller's `finishCall` closes our Source/Sink itself → `Close()` idempotent and non-blocking.
LiveKit full reconnects synthesize participant disconnect/connect storms → per-participant rings are
recreated without touching the WA leg.

## 6. Offline testability (CI without calls)
- `pkg/media` has no network deps: ring, mixer, reorder, Opus stream classifier, Opus loopback (16 kHz sine →
  encode → packet loss/reorder/DTX injection → decode → Goertzel/SNR assertions), full WA⇄LK pipeline driven
  by a virtual clock, golden WAVs.
- `pkg/matrix/rtc`: JSON golden tests for every event body above (copied from EC/js-sdk/ruma sources),
  plus a parser test fed with real EC 0.26.1 and EC 0.28.1-rc.1 events (not 0.28.0).
- Every leg logs per-second media stats (ring fill, drops, PLC count, RTP loss) → what a live test is judged on.

## 7. Decisions (D1-D7 decided 2026-10-28; the later ones with their milestone)
- **D1 — DECIDED (revised for the one-bridge goal): meowcaller HEAD
  with imports rewritten from hypermeow to upstream `go.mau.fi/whatsmeow`** (what mautrix-whatsapp uses).
  The fix PRs (#43/#49/#26) can still be cherry-picked after M1. Risk: a combination the meowcaller author no
  longer tests; M1 is the check.
- **D2 — DECIDED: bot as plain user with fixed device** (above). Needs one account on your Synapse.
- **D3 — DECIDED: bridge license AGPL-3.0-or-later** (GPL-3.0 libsignal forces copyleft).
- **D4 — DECIDED: separate, unencrypted 2-member DM (you + the PoC bot, named after the contact).**
  Chat stays in the mautrix-whatsapp portal; this room carries only calls. You create it in Element Web
  (which sets `org.matrix.msc3401.call.member` PL 0) and mark it as a DM. Consequences for M3/M4:
  - DM intent: EC rings, waits for pickup and uses autoLeaveWhenOthersLeft, so the human's EC hangs up
    when the bot leaves. The bot's own inbound ring uses `notification_type:"ring"`; Element X rings on that.
  - Seen on the test server 2026-10-28: a room not created by Element Web has no `call.member` entry, so
    `state_default` 50 applies, and a PL-0 user only gets Legacy Call. The bot must therefore check at startup
    that it and the humans can send `org.matrix.msc3401.call.member` in the configured room. If they can't,
    it refuses to run and names the fix (Roles & Permissions → "Join Element Call calls" = Default).
  - The bot answers `m.call.invite` with `m.call.reject`, because Element Web offers Legacy Call in
    2-member rooms.
  - The bot's ring uses `m.mentions.user_ids`, never `room:true`, which needs sender
    PL ≥ `notifications.room` = 50.
  - The call identity (a `*mautrix.Client`, which carries UserID and DeviceID) is injected, so the portal ghost can replace the bot
    later (§7b).
- **D5 — DECIDED (M3): any caller rings the one configured room.** No contact → room mapping in the PoC. The
  room name doesn't say who is calling, so the bot posts an `m.notice` with the caller's name and number
  before it rings. (M5 gets the mapping for free: the portal is the contact.)
- **D6 — DECIDED (M3): upgrade the test server's Synapse to ≥ 1.163 with `msc4075_enabled` before M3**, so the ring
  gets the dedicated `invite_for_me` push rule (`sound: ring`). The server stays on `:latest` (1.164.1 on
  2026-10-28) and upgrades with `docker compose pull`. Tested locally on a 1.157 DB migrated to 1.163.2 and
  to 1.164.0: M2 e2e and the stale-leave test PASS, and the ring rule takes priority over `.m.rule.is_user_mention`.
  1.164 ignores the removed `msc4222_enabled`. Its delayed-event auth change only affects lk-jwt delegation,
  which the test server's Apache already answers with a 404. Afterwards, re-run `deploy/m0/check.sh` and lk-test.
- **D7 — DECIDED (M3): a Matrix decline (`org.matrix.msc4310.rtc.decline`) rejects the WhatsApp call.** If
  the 90 s ring times out, the bot leaves without rejecting and lets WhatsApp time out on its own.
- **D8** (M4, the `!call` trigger) is listed with the M4 tests in §8.
- **D9 — DECIDED (M5, 2026-10-30): code layout (a).** rtc-bridge stays the single source of the call
  packages (`pkg/`); the forks import it as a Go module and keep their own diff to tagged one-line hooks plus
  `pkg/connector/calls.go` (`docs/research/m5-plan.md` P1-P6).

**M6 (the WhatsApp contact's camera in Element Call), 2026-10-31.** Contract: `docs/research/m6-plan.md` §1, which
has each decision's reasons and alternatives. The major ones were decided on 2026-10-31 (plan §13); the code
follows them. Built in two parts on one image: M6a (the camera, passed through) and, after your yes to D10, M6b
(the rotate stage), with D12's mirror and D21's setting.
- **D10 — orientation. Major, DECIDED (2026-10-31): M6b, a rotate stage, re-encoding only while the picture needs a
  turn.** WhatsApp sends sensor frames plus an orientation; neither LiveKit nor Element Call can turn them, so
  passed through, a phone held upright shows sideways. `pkg/rotate` (plan §14) sits between the WhatsApp leg's
  frames and the camera track: orientation 0 or unknown (-1) passes through unchanged (M6a); 1, 2, 3 go through one
  ffmpeg process per run of a turn (decode, `transpose=clock`, `hflip,vflip` or `transpose=cclock`, x264
  Constrained Baseline with an IDR at each of WhatsApp's and every 15 frames, SPS+PPS before each, ~300 kbit/s,
  AVI framing out so a frame leaves ~2 ms after it went in). The route changes only at a key frame (one keyframe
  request when the turn changes, and when the picture's size changes ffmpeg restarts). It never blocks the frame
  path: a bounded queue of 8 frames, a full one drops and waits for the next key frame; a watchdog kills an ffmpeg
  that stops answering while frames keep coming (2 s). Any ffmpeg failure (missing, no libx264, an exit, the watchdog) logs one Error and
  passes the rest of that call through, sideways; no restart loop. The orientation's meaning (clockwise quarter
  turns) is mapped from WhatsApp's values in one place, the `turns` table in `pkg/wa`'s `orientation()`: block 1b
  of `docs/m6.md` sets its direction; `pkg/rotate`'s table follows ffmpeg's own definitions and is tested offline.
  Data so far: run A's recording is Main 320×212 L1.2, landscape while the phone was upright, stanza orientation 1.
- **D11 — video is bridged whenever calls are; no config key. Major, DECIDED (2026-10-31): no global switch.**
  `Gate.Admit()` has no video refusal: a video offer is bridged like a voice offer, the audio as before and the
  picture on top. Each user chooses with D21's setting; `calls.enabled` stays the bridge-wide switch. Rollback:
  `calls.enabled: false` or the M5 image.
- **D12 — the call's intent mirrors the WhatsApp call type. Major, DECIDED (2026-10-31).** A WhatsApp video call
  rings and joins as `m.call.intent: "video"` (Element turns your camera on, which WhatsApp never sees: accepted;
  Element X starts on the speaker), a voice call as `"audio"`. A voice call switched to video keeps its intent (the
  ring is already out); the picture just appears. Calls started in Matrix stay `"audio"` (D13). The rule is one
  function, `bridge.IncomingVideo` (an offer with video → `VideoCall`); the intent is `VideoMode`'s one mapping into
  `rtc.Intent`, so the ring can never disagree with the membership. *Since M7 the contact sees the camera Element
  turns on (D33).*
- **D13 — outgoing calls stay WhatsApp voice calls**; the contact can switch their camera on. *Superseded by D32
  (M7): Element's intent decides.*
- **D14 — one meowcaller commit** (`b614031` on top of `c48c3e2`, §1): a received frame's RTP timestamp, and
  `RequestPeerKeyframe` (a PLI to the phone on the next video packet, at most one per 300 ms). A review fix on top
  (`2394f30`): a state stanza without `device_orientation` reports orientation -1 (unknown), not 0 (upright).
- **D15 — the camera track:** one H.264 track (`packetization-mode=1;profile-level-id=42e01f`), source CAMERA,
  published by the call identity at every join (voice calls too), muted at once, kept until hangup. A Go client's
  video track stays invisible to others until its first RTP packet, so a voice call shows nothing new. **The label
  is major, DECIDED (2026-10-31): `42e01f` stays.** It understates WhatsApp's Main profile, but your test showed
  Firefox 156 on Linux decoding the Main/CABAC stream behind it over WebRTC, so pass-through needs no re-encode for
  Firefox; while M6b turns a picture its output really is Constrained Baseline. A viewer nobody tried may still
  decode only Constrained Baseline (R3). The honest label does not bind with LiveKit's default codecs. One variable:
  `cameraCodecs` in `pkg/lk/video.go`.
- **D16 — RTP timing from the sender's clock:** one sample per access unit, its timestamp advanced by WhatsApp's RTP
  delta (by the arrival delta when that is 0, backwards or far off).
- **D17 — the camera's mute state, decided only in `pkg/lk`:** unmuted only while a picture flows, and only a
  written key frame unmutes. Muted at publish, after 5 s without a frame (`cameraIdle`), and at once on the
  contact's camera-off stanza, which latches until a camera-on stanza or a key frame ≥ 5 s later. While waiting for
  a key frame the writer asks the phone for one (at most every 500 ms).
- **D18 — our camera toward WhatsApp: one owner, the leg; off by default.** When video comes on (a video call's
  start, an accepted switch) the leg announces our camera off (`wa.DefaultCamera` = `CameraStop`, state 6, as block 1a
  of `docs/m6.md` picked it: after state 0 the phone switches the call to voice), in order on one stanza goroutine. The contact's switch to video is
  accepted automatically. *Superseded by D29 and D30 (M7): our camera follows the forwarded Matrix camera, still
  with the leg as its one owner; `wa.DefaultCamera` and `CameraStop` are gone (an off is always state 6).*
- **D19 — interfaces:** optional `bridge.VideoSource` / `bridge.VideoTarget` next to `Leg` (§3), wired by `Connect`.
  In M6 `wa.Leg` is only a source and the Matrix leg only a target; `wa.Leg.Call()` stays as wa-test's video sender.
  *Superseded by D37 (M7): both legs are both; `VideoStats` moved to `bridge.FarVideo`; `wa.Leg.Call()` went in
  S9 (wa-test's `-start-video` writes into the leg's `VideoIn`).*
- **D20 — notices unchanged:** `WhatsApp call from X ended after m:ss` for video calls too; `call over` gains the
  video counters (`lk_camera_published`/`bound` always, the rest when frames came; `rotate_*` when M6b turned the
  picture or failed).
- **D21 — a per-user call setting `off | voice | video`, default `video`. Major, DECIDED (2026-10-31; your list
  called it "D20 (new)": D20 was taken).** One value per Matrix account (both of you have one login each, so in
  practice per login), changed with the bridge bot's command in the management room: `calls` shows it, `calls off`,
  `calls voice`, `calls video` change it (help section "Calls"; the command exists only with `calls.enabled`).
  Stored in the bridge DB's key/value table (`wa_rtc_calls_setting:` + the Matrix user ID; no migration, no
  upstream file: the login metadata is upstream's typed struct, saved by upstream from its own goroutines). It is
  read once per call, at its admission (the incoming offer, the outgoing trigger), by one reader (`Hub.setting`),
  and passed down as the call's `VideoMode` (`Setting.limit`): a running call keeps its value, no cache. `off` is
  upstream's behaviour: an incoming call is not bridged (it rings on the phones, upstream posts its notice), a call
  started in a portal is not dialled (the bot declines it and posts `WhatsApp calls are off for you. To turn them
  on, send "!wa calls video".`). `voice` bridges every call as a voice call: intent `"audio"`, no camera track, and the
  WhatsApp leg announces our camera with state 0 (`RefuseVideo`), after which the contact's phone turns the call to
  voice, so the contact knows (a switch to video is still accepted, then turned back the same way). `video` is D12's mirror, the camera
  and M6b. A failed or unknown read leaves the call unbridged, as a failed portal lookup does. The standalone `run`
  has no setting and behaves as `video`. *M7 widens `video` and `voice` to both directions (D33).*

**M7 (your Matrix camera on the WhatsApp phone), 2026-11-03/04.** Contract: `docs/research/m7-plan.md` §1, which has
each decision's reasons, alternatives and probes; its Review notes rows S0-S11 say what changed while building it.
Your answers of 2026-11-03 (plan §11): every default, except D32, which you extended with a portal command for voice
calls (D42). The probes: `docs/m7.md` blocks 0 and 1. Each probe's answer lands in one knob (plan §7).
- **D22 — codec path: always VP8 → H.264 Constrained Baseline, inside the Matrix leg, one ffmpeg per call.**
  Element Call publishes the camera as VP8 simulcast, and a subscriber cannot ask for H.264. pkg/lk assembles the
  VP8 frames (`media.VideoFrame`), the VP8 stage (`pkg/transcode`) makes the H.264 access units the WhatsApp leg sends,
  so pkg/wa gets only H.264 and has no ffmpeg. A camera that is not VP8 is not forwarded (one Warn).
- **D23 — one camera at MEDIUM. Decided (question 5).** 640 on the long side, up to 400 kbit/s. It is
  subscribed from `ConnectMedia` on, in every call that is not `VideoNone`; the quality and the subscription are
  re-sent before every (re)subscribe by one function; a camera no longer forwarded is paused, never unsubscribed.
  As built: the first key frame can be LOW or HIGH; the SFU switches to MEDIUM at its next key frame (up to
  about 1.05 s later), and the scale absorbs it (D28).
- **D24 — which camera: the first unmuted remote VP8 camera, sticky, from any participant. Decided
  (question 6).** It stays forwarded until it mutes, is unpublished or its participant leaves; then the oldest other
  unmuted one, else none. Screen shares and our own tracks are never forwarded. The picker is one pure type in
  pkg/bridge (camera.go); it also counts the switches (`mx_camera_switches`).
- **D25 — keyframes: WhatsApp's requests are answered by our own encoder, on the next frame.** The stage marks that
  frame in its pts (the parity bit), and `-force_key_frames` makes exactly it an IDR; two requested IDRs are at
  least `minIDRGap` (300 ms) apart. A PLI goes to the SFU only when our VP8 decoder needs a key frame (the start,
  an overflow, a gap); pkg/lk keeps that request and repeats its PLI until a key frame comes. Fallback, one
  constant (`sourceKeys`): x264's IDRs at the VP8 key frames, WhatsApp's requests as PLIs. Block 0 ran the scheme
  in the running Alpine image; `transcode_idr_late` counts a miss at runtime.
- **D26 — the H.264 we send:** Constrained Baseline level 3.1, 640 px on the long side (aspect kept, even),
  `-preset veryfast`, CRF 23 capped by `-maxrate 400k -bufsize 400k`, R = 30 for x264's budget, scene cut off, no
  SEI, one thread each for decoder and encoder. One function builds the line (`pkg/transcode`), and
  `scripts/check-parity.sh` runs the same line in an image.
- **D27 — frame rate and durations: Element's rate passed through (20-30 fps).** The duration meowcaller gets is
  the RTP delta to the previous handed frame, at least 1/60 s; after a gap above 0.2 s, a start, a turn-on or a drop
  it is 1/20 s. Fallback (`decimate`): a lower kept rate. Block 1a passed, so it stays off.
- **D28 — picture size: the box is fixed per ffmpeg process by its first key frame's aspect.** A same-aspect size
  change is absorbed by the scale; an aspect change (beyond 2 %) starts a new process at that VP8 key frame, with a
  new SPS size. Fallback (`letterbox`): keep the first box and add bars. Block 1a+: the phone shows our frames
  upright, never turned; its landscape crop is its own fill of the screen, so the fallback would not help there.
- **D29 — "our camera is on" is decided by frames; an off is explicit or idle; the send half opens only after the
  answer.** The Matrix leg is the only caller of the leg sink's `SetVideoActive`: `false` when the forwarded camera
  goes with no other one, or the stage fails; `true` only after such an off. Nothing at wiring: no camera yet is no
  off. The leg's state (`sender`, pkg/wa/send.go) opens at media up and answered (inbound `Answer`, outbound
  `Accepted`): before that every frame is dropped, so nothing of your camera reaches a caller we have not answered.
  After 5 s without a frame (`sendIdle`) our camera is announced off.
- **D30 — D18 becomes "follow".** The leg maps D29's state to WhatsApp's camera states on its one stanza queue:
  the first frame while announced off sends 1, then asks the stage for an IDR (meowcaller drops frames until one);
  an off or the idle rule sends 6, never 0 (0 turns the call to voice); every `OnVideoKeyframeRequest` (the phone's
  PLI, meowcaller's own after the phone's 4) means "needs an IDR", and the leg drops P frames and asks again every
  500 ms until one is handed. meowcaller's own camera-on (its 1 after the phone's 4) is corrected by the leg, never
  trusted.
- **D31 — our own switch to video (state 11) when you turn your camera on in a WhatsApp voice call. Decided
  (question 1), on block 1d (2026-11-04): yes.** The phone showed no prompt: it answered our 11 by itself with 4,
  so the call became video, with our picture one way (its own camera stays off). Built in S9: the leg sends the
  11 at the first frame of your camera in a voice call, once, and gates the frames until the phone's 4 or 1;
  the phone's 5 or 8 (not seen) stops it until your camera goes off and on. Our 6 does not end a waiting 11:
  the phone's 4 after it still makes the call video, and your camera on again sends our 1, never a second 11. Calls that take no video (D21's
  `voice`) send no 11 (`our camera is on in a voice call: not sent`, once per call). `call over` has
  `camera_upgrade_sent`, `_accepted`, `_declined`. `wa.Leg.Call()` is gone.
- **D32 — D13 revisited: a call you start in Matrix dials a WhatsApp video call iff the trigger's `m.call.intent`
  is `"video"`. Decided (question 2): the button decides, plus `!wa call` (D42).** One rule:
  `RunOutbound` dials `o.Video == VideoCall`, and the mode is fixed at the admission
  (`bridge.OutgoingVideo(rtc.MemberIntent(trigger))`, limited by D21's setting). Element Web shows only the video
  button in portals (it counts the bot as a third member), so there the button always gives a video call.
- **D33 — D12 and D21 under M7: `video` means both directions, `voice` neither, `off` unchanged; the default stays
  `video`. Decided (question 3).** So every account that never sent `!wa calls`, another user's included,
  sends its camera in video calls once M7 runs, and in voice calls when they turn it on (D31: the contact is
  not asked). The `voice` text says so now: "Calls ring in Matrix as voice calls, video calls included (you
  don't see the contact's camera, and they don't see yours)."
- **D34 — one ffmpeg process core, `pkg/ffpipe`, moved out of pkg/rotate. Decided (question 7).** Rotate's
  command line, input framing, failure rule and assertions are unchanged; the VP8 stage uses the same core.
- **D35 — pkg/lk re-asserts its wanted subscriptions after an SDK restart, for audio and the camera. Decided
  (question 7).** On `OnReconnected` and on a reader's end while connected. It fixes a live gap of M2-M6: after a
  node failure or a migration the peer's audio never came back (S0d on the harness).
- **D36 — the VP8 receive path in pkg/lk:** the audio reader loop reused, a 300 ms time-based reorder (512 slots;
  audio keeps 64), a marker-checked VP8 assembler that drops until a key frame after any gap, frames out through a
  callback that never blocks. Key frames under 16×16 (the SFU's blanks before an unpublish) are dropped.
- **D37 — interfaces and what goes. Decided (question 7).** `VideoSource` is `SendVideoTo` and
  `RequestKeyframe` only; the WhatsApp leg's stats and `RefuseVideo` are `bridge.FarVideo` (§3). `Disconnect` is
  `Connect`'s inverse. pkg/portal's `markedCall` wrapper is gone (`joinCall` returns `unmark`). Gone from pkg/wa:
  `DefaultCamera`, the camera modes, `Session.DialWith` (now `Session.Dial(ctx, jid, video, log)`); `Call()` went in
  S9.
- **D38 — notices unchanged; counters and log lines only (as D20).** `call over` gains the send counters
  (`tx_video_*`, `mx_camera_*`, `transcode_*`) when the Matrix camera handed frames; `run`'s verdict judges them.
- **D39 — in a 1:1 call we report on the contact's video whenever it comes, also while our camera is off (DECIDED, your
  request, 2026-12-27; replaces "R2 stays parked").** One RTCP report every 1.5 s from the contact's first video packet
  on: a Sender Report if our camera sent since the last one, else a Receiver Report. It pauses while the contact's
  camera is off (state 0 or 6). Its WhatsApp extension states the payload bytes received and the receive rate, as native
  clients do (whatsapp-rust #2402); before, both were zero. meowcaller does all of it.
  - **Why:** the phone's picture stayed at 320x212 and about 10 fps. The reports did not change that. What does, shown
    live on 2026-12-31 in two calls back to back, is the capacity of our link in WhatsApp's "fast RR", an element in the
    header of our own video packets: 640x424 after 5.7 s with it, 320x212 for the whole call without. meowcaller's next
    version measures and sends it (its `datasheets/fast-rr.md`), in 1:1 calls while our camera is on; the pin here does
    not have it yet. The measured value has not run live, and it does not see a rate limit that lets bursts pass before
    a queue builds: the pin moves only after live calls on slow links of both kinds that the datasheet names.
  - **What the log shows,** in 1:1 calls only, until one turns into a group call: `whatsapp video size` at the first and
    each new size (`size`, `was`), and every 10 s of picture `whatsapp video received`: `fps` and `kbps` of the pictures
    we got, and of our latest report `reported_kbps` and `reported_loss` (0 to 1). The last two are missing while there
    is no report.
- **D40 — answering a WhatsApp video call with your camera off: our avatar after `sendIdle` (5 s), not at once.
  Decided (question 8).** So a camera that comes on a moment after the answer shows no off → on flip.
- **D41 — audio and our video share one reliable, ordered channel: accepted, with `-maxrate` as the one knob.
  Decided (question 9).** Block 1b: audio and our video 100 % over 3 minutes, no send underruns, the beeps in
  rhythm. *Since D86* the channel is unordered and without retransmission, and a congested one drops whole pictures.
- **D42 — `!wa call`: a voice call from Element Web. Decided (question 2).** You send `!wa
  call` in a portal. The contact's ghost joins the portal's call and rings you with a voice ring; your answer dials
  the contact as a WhatsApp voice call, with the ringback until the accept. It is M4's `!call` without a number,
  on the same core (`bridge.RunOutbound` with its ring) and the trigger's admission. Only the portal's owner, no
  arguments; refusals are the bot's reply, success has none (the ring is the answer). If a membership of yours is
  already in the portal's call, it dials at once. The fork's glue registers it next to `calls` (`cmdCall`).

**M8 (WhatsApp group calls in the group portals), 2026-11-04, reworked onto `signal` 2026-12-22. Built on the
defaults; your answers are pending (all but question 9).**
Contract: `docs/research/m8-plan.md` §1, with each decision's reasons, alternatives and probes; its Review notes rows
S0c-S7 say what changed while building it. Every decision below is the plan's **default**: the ones marked "question
N" wait for your answer to its §10 question N, and each is one branch, one constant, one config value or one commit to
change (plan §7), except D57's room entries. Runbook: `docs/m8.md`. Principles: a group rule is chosen by the chat
JID (`Room.Group`, which the fork's resolver sets) or meowcaller's `m.group`, so DM portals and `run` keep M1-M7 (G1); one
leg per call (G2, §3).
- **D43 — scope (question 1).** M8 = calls you start from Matrix (`!wa call` in a group portal) plus observe-only
  inbound: a group call someone else starts keeps mautrix-whatsapp's notice ("Incoming group call. Use the WhatsApp
  app to answer.") and one masked Info line. *Narrowed by D76* to the calls that it does not bridge.
- **D44 — one meowcaller leg per group call.** *M8b:* its members' voices are kept apart; the leg's audio is our own
  mix (no longer meowcaller's) of those without a tile (D66, D67).
- **D45 — the call identity in a group portal is the bridge bot, device `WABOT`, derived (`Hub.identity`), not
  stored (question 4).** DM portals keep the contact's ghost. The bot is in every portal, has PL 9001 and needs no
  roster → ghost map. *Narrowed by M8b:* it is the ringer, the notice poster, the listener and the fallback for whoever
  has no tile; the people are their ghosts (D66), and its own tile hides while they carry everyone (D70).
- **D46 — whom a call is for: `MatrixCall.For(user)` replaces `IsService`.** In a group portal only the owner (the
  login's Matrix user) is rung, answers, declines and keeps the call up (`Matrix.WithCallers`); DM portals keep "any
  human". The same callers are the only ones heard and seen (M8b D68, `lk.Options.Hears`): a hand-invited Matrix user
  who joins the call hears the group, but the group does not hear them.
- **D47 — shared and relay group portals are not bridged (question 5).** The glue refuses a group portal in which
  another Matrix user has a login, or that has a relay (`ErrSharedPortal`).
- **D48 — group calls are voice calls (question 6).** `Room.videoLimit` gives `VideoNone`: no camera either way; on
  the WhatsApp side `DialGroup` dials voice and the group leg refuses video from its start. *Narrowed by M8b,* where
  `group_calls.video` is on: the members' cameras are on their tiles (D73), and `!wa call video` sends yours (D74).
- **D49 — a group call starts only with `!wa call` (question 3).** Element's call button in a group portal starts a
  Matrix-only call; the bot says once per membership how to call the group instead. No trigger, so no pulse there.
  ***Replaced by D83 (2026-12-26):*** the button calls the group.
- **D50 — `!wa call` in a group portal is D42's flow, ring first, and refused while you are in the room's Element
  call** (one state read, counting only the room's callers), which would otherwise answer at once and ring everyone.
- **D51 — dial by group size, from meowcaller's roster, read once before the ring (question 7 for groups of two).**
  0 other members or more than 31: a reply, nothing rung; one: a 1:1 call to them, shown in the group portal; 2-31:
  one WhatsApp group call (`Session.GroupCallTargets`, `Session.DialGroup`; the bound is meowcaller's).
- **D52 — unbridged group offers stay inert.** meowcaller (clone commit S1a) starts no media and defers the rekey
  fanout for an unanswered incoming group call; no reject, so it keeps ringing on your phone. If your phone answers it,
  the state here is dropped and nothing is sent. *Since D76* this is what holds while such a call rings, and an offer
  nobody bridges is dropped from meowcaller at once, so that the same call offered again is a new ring.
- **D53 — one member's decline does not end our group call** (clone commit S1b); everyone declining ends it at the
  dial timeout.
- **D54 — group facts come from whatsmeow's events in `preHandle`**, never from a meowcaller change.
- **D55 — labels:** the bot posts the notices; a group call is named by the portal's name, never by a person; its end
  notice adds "If you are still in the Element call, leave it: nobody on WhatsApp can join it any more." (Element Call
  does not leave by itself in groups; members on Matrix can still join), unless the call goes on and the room keeps
  showing it (D91).
  - **Why only a notice** (2027-01-01; read in the clients' source, not tried). In a 1:1 room Element Web starts Element Call
    with an intent for direct chats, which leaves once all other users have left (`autoLeaveWhenOthersLeft`). In other rooms it
    does not, and nothing in the room can change that. Emptying your membership makes js-sdk join again at once; without a
    LiveKit connection Element Call shows "reconnecting"; marking the room as a direct chat would also skip the lobby (D83).
  - **What you can set yourself:** Element Call takes `autoLeave=true` from its URL. In Element Web that is this device's
    developer setting `elementCallUrl`: `https://<your Element Web>/widgets/element-call/?autoLeave=true`. It is for all
    rooms. Our memberships stay during the hold (D75) and in a kept call (D91), and another Matrix user keeps the call open.
  - **What that setting would also end:** Element leaves as soon as it sees none of our memberships, and that happens in a
    running call too. When the only tile is lost while the bot's own one hides behind it (D70), the room has none until one
    of the two is back, about 5 s; when the last person leaves, the two may cross. Element's leave is a hangup: our side of
    the call ends. A restart of the bridge ends it in Element as well.
- **D56 — the log rule for groups.** `Session.LogJID` masks a group JID and any unknown server; meowcaller takes it
  as its JID formatter (clone commit S1c) and picks a member's LID first (S1d); meowcaller's dial errors reach logs
  and notices through one masking error, a failed Matrix request's (its URL names the ghost) through
  `logid.MaskError`. Never logged: the subject, a roster's numbers, members' JIDs.
- **D57 — power levels without a fork hook (question 10; not reversible per room).** A group portal's first bridged
  call writes `callLevels` plus `org.matrix.msc4310.rtc.decline` at 0 (`groupLevels`), only the entries stricter than
  in effect, and keeps them, as M5 does in DM portals. That enables Element's call buttons in the room.
  *Since D83 the fork has a hook too,* so that the button works before the first call.
- **D58 — group watchdog:** 60 s warning and 120 s end without WhatsApp audio for a WhatsApp group call
  (`wa.GroupSilenceWarn`, `wa.GroupNoMediaTimeout`), also for a 1:1 call from the roster on that makes it one
  (`Leg.SilenceLimits`); D51's 1:1 call keeps 10 s and 30 s. Voices on tiles count as audio.
- **D59 — the leg reads the roster:** counts per transaction; a group leg's `Accepted` also closes on a connected
  member with a PID-bearing device or on the first media; a bridged 1:1 call whose roster names a second member
  besides us logs it once and drops video both ways (no 0, which would turn the members' call to voice). A group
  voice call we place is voice-only in the leg from its start, the same way (no `AcceptVideo`, no 0).
- **D60 — which login:** the portal's logins are read once (`UserLogin.GetAllInPortal`); the sender's wins, of
  several the one their messages take (`FindPreferredLogin`, in the fork); none
  in that group → `ErrNoLogin`, "`!wa call` works only in a WhatsApp chat your account is in"; one not loaded yet →
  "WhatsApp is not connected" (after D65's list).
- **D61 — a full group `<offer>` is bridged only if a probe shows one** (conditional step S9). *Replaced by D76:* it was
  seen on 2026-12-24, on both test accounts.
- **D62 — the meowcaller clone:** branch `rtc-bridge-m8` in its own worktree, vendored from there; merged back
  when M8 lands.
- **D63 — test accounts and groups (question 2):** `wrb-m8-a` (two test accounts) for the Matrix
  half; `wrb-m8-b` (plus a third account) for real group media, which waits for that account: one not
  logged into this bridge, or another bridge user's for blocks 2 and 6 only (their login makes the portal shared,
  which D47 refuses, so block 5 cannot run with it).
- **D64 — order (question 9):** M8 deploys only after M7's live tests passed (they did, 2026-11-07), as
  `mautrix-whatsapp:calls-m8`. *M8b:* that image is skipped; the deploy is `calls-m8b`, with the tiles.
- **D65 — switched on by the config, per user, in two stages:** `calls.group_calls.users` (empty = group portals as
  before M8) and `calls.group_calls.multi` (false = only groups with one other member). Morty's deploy starts with
  nobody listed (`docs/m8.md` 3.6), then lists you with `multi: false` (3.8); `multi` goes on only after a live group
  test (block 8). `users: []` switches group calls off again; `multi: false` alone keeps groups of two on.
  A third switch, `video`, allows cameras in the groups the other two allow, yours (D74) and theirs (D73); off by default.

**M8b (one Element Call tile per WhatsApp person), 2026-12-23. Built on `m8-tiles`, not deployed.**
Contract: `docs/research/m8b-plan.md`, whose "as built" notes have the numbers; §3 has the structure. Only a live call
can show it with real WhatsApp people, only Element how it looks (`docs/m8.md` blocks 2, 4 and 5; the cameras, which are
on `m8-cameras` only: blocks 9-11).
- **D66 — one tile per connected person,** a membership of that person's ghost (device `WAVOICE`), in group portals only.
- **D67 — each voice is in exactly one place:** on its tile, or on the bot's track. It moves to the tile once LiveKit
  sends the tile to a first listener (at most 3 s), so nothing said meanwhile is lost.
- **D68 — whom a call is for (D46) also decides who is heard and seen.** The bot hears only you, a tile hears nobody:
  no echo of the tiles into WhatsApp, and no second mechanism against it.
- **D69 — tiles are for people who are connected,** not for those still being rung. Someone missing from the roster
  keeps theirs for 5 s, because rosters flicker; their camera goes off at once (D89).
- **D70 — the bot's tile hides while tiles carry everyone.** It comes back at once for someone without a ghost in the
  room, who will never have a tile; when someone whose tile opens or was lost has lacked one for 5 s; and when nobody is
  left. Until it is back, whoever has no tile is not heard: about 0.3 s for a newcomer without a ghost, about 4 s for
  someone whose tile LiveKit dropped. It stays until everyone without a tile has been gone for 5 s, so a visit without a
  ghost shows it once and a flickering roster does not make it blink. A return that fails is tried again every 5 s.
- **D71 — which ghost:** the one joined in the room, by LID first, then by phone number (`Resolver.Member`), so name and
  avatar are those of that person's messages. A second person who maps to the same ghost stays on the bot's track.
- **D72 — reversed (2026-12-22):** the ghost of someone who is not in the room does not join it. They are heard
  on the bot's track, audio only. So is someone whose ghost leaves the room during the call (they left the group):
  Element plays nobody who is not joined, so the room's member events take the tile away (`PeopleTarget.RoomMember`).
- **D73 — at most 6 WhatsApp cameras at once,** each on its person's tile (on the branch `m8-cameras`).
  - First come, first served. A place is free 5 s after its camera's last frame (`media.CameraIdle`, when the tile mutes it
    too) or when its person's tile closes; the longest waiting is next. Voices have no such limit.
    With the place its ffmpeg ends too, so at most six run; the next showing starts at a key frame (`media.VideoStopper`).
  - A tile is wired as a 1:1 call's leg is (`connectVideo`): the same track, rotation, mute and key frame requests, which
    go to that person's stream alone. The bot's tile has no camera, so whoever has no tile shows none (D72).
  - WhatsApp's video states do not name their sender. In a call with more than one member they change nobody's camera: the
    turn comes from the video packets, off from the 5 s without frames. *Wrong, replaced by D82:* they do name it.
  - Shown in a plain `!wa call` and in a voice call that others start (D76) too, which then receive cameras and send none;
    not with `calls voice`. Both directions take their modes from `Hub.videoModes`.
  - Each showing ends with one log line per person: its frame rate, and how long a key frame request waited for its answer
    (`cameraRun`). `call over` has only the sums. It is what `docs/m8.md` blocks 10 and 11 read.
- **D74 — your camera goes to a group only in a call dialled as video** (`!wa call video`, on the branch `m8-cameras`).
  - `VideoMode` decides as in a DM call: the ring, the dial, and whether your camera is subscribed. The bot's part of
    a group call is `VideoCall` or `VideoNone`, nothing between; a voice group call is never switched to video. The tiles
    have their own mode, because a voice call shows cameras too (D73).
  - Who may: `calls.group_calls.video`, off by default because no real group has seen such a call; then the command says so
    and rings nobody. `calls voice` makes it a voice call, and the reply says that. In a DM portal the command is refused:
    Element's button does that.
  - **No member decides about your camera for all.** In every call of more than the contact and us, a member's video state
    neither reaches the leg's sender (`Leg.videoState`) nor makes meowcaller announce our camera (its `multiParty`). Any
    member's key frame request still counts.
  - Only yours is sent: D68's rule also covers cameras, so no ghost's and no hand-invited user's.
  - A group portal's call never shows a WhatsApp camera on the bot's tile (`Leg.setPeople`), also not in D51's 1:1 call.
- **A call others start** gets its tiles as one we start does, because people come from the roster, not from whom we
  dialled: D76.

**A lost connection, 2026-12-23. Built on `m8-tiles`, not deployed** (D74 is on `m8-cameras`; the first commits of this
work say D74 where D75 is meant).
- **D75 — an answered call is held for 30 s when the last human's connection is lost.** Before, your network's loss ended
  the WhatsApp call as a hangup did: the homeserver sends the same leave for both, 18 s after a lost client's last sign.
  - **Who hung up is LiveKit's to say.** A client that leaves on purpose is reported as `CLIENT_INITIATED`, a lost one as
    anything else. `lk.Room.HungUp(identity)` is true when the identity's *newest* session left on purpose, so the goodbye
    of an old session, closed at a rejoin, does not count for the next. The identity is the membership's sender and
    `device_id` (`rtc.CallMember.Identity`), as lk-jwt makes it; a leave names no device, so the core keeps the one from
    the join.
  - **The rule,** once an answered call has no active human membership: `HungUp` of the membership that ended last → the
    call ends at once ("everyone left the Matrix call"), also when LiveKit says so only after the leave. Else the hold:
    `CallOptions.Hold`, default 30 s from the leave. Any human who is back, on any device, ends the hold; each loss
    gets a full hold; after it the call ends as "connection lost: …" and its notice says so. The far side's end, shutdown and the
    maximum duration end it as ever. Leaving the room is no loss and ends it at once. Ringing calls are never held.
  - **Who was never seen in LiveKit counts as lost,** not as hung up: someone who hangs up within the second or so before
    their client reached LiveKit leaves the contact waiting for 30 s. The other way round every loss that we do not see
    would end the call again.
  - **The contact hears nothing instead of silence** (`calls.hold_pause_media`, on), from about 2 s after the loss: the
    far leg stops all media it sends, if it is a `Pausable`. meowcaller goes on numbering its audio packets and loses them
    before the relay, so the phone sees the gap in sequence numbers and timestamps that a real outage leaves; keepalive,
    consent replies and SRTCP go on. Without the pause the hold is the same and the contact hears silence. Signal has no
    pause: its clients say "reconnecting" when ICE is lost, not when no media comes, so it would have to stop answering ICE
    checks, and risk the call.
    **Seen live 2026-12-24** (block 2p, one run, one Android phone, 1:1 voice call): the phone shows "Reconnecting" about 5 s
    into every pause, recovers after 10 s and 25 s, and hung up 31.5 s into the 40 s pause. **You decided** (2026-12-24)
    that the pause starts at the loss, not at the hold, and that the phone may then give up by itself: no moments of audio
    to keep it in the call. So you have about 33 s from the loss to come back (2 s + 31.5 s), and the hold's 30 s from the
    leave (44-48 s after the loss) are reached only without the pause and with Signal.
  - **When the pause begins and ends: one state, two causes** (`callState.presence`, `pkg/bridge/hold.go`). The far side
    pauses while *every* human with an active membership in the answered call is lost; with no membership left that is the
    hold. It goes on as soon as one of them is not lost, or another joins. Lost (`lk.Room.Lost`, `pkg/lk/lost.go`) is
    someone with an unmuted audio track that had been sending, and no packet of any of their tracks, audio or a camera's,
    for 2 s.
    - Who has no such track cannot be judged and is there: muted, only listening, camera only, or just joining. When such
      a client is lost, only the leave tells, as before.
    - Quiet is not lost. Element Call sends Opus with DTX, and a quiet microphone then sends a packet every 400 ms
      (`MAX_CONSECUTIVE_DTX` in libopus; libwebrtc drops the empty frames between them, not these). Four of them lost in a
      row pause the media for a moment; a phone shows nothing before 5 s.
    - A packet ends the loss within 0.1 s. A new session or a membership alone does not; 2 s later whoever turns out to
      have no open microphone is there again. Padding and the SFU's own silent and black frames, which it sends in the
      name of a publisher it drops, are no packets of theirs.
    - A stall under 2 s does nothing. A client that stops its microphone without muting it (an incoming phone call may do
      that) looks lost, and after about 33 s the contact's phone hangs up. Before, they heard silence.
    - **Our own LiveKit connection** gets no rule of its own: while it is down nobody is heard, so whoever was sending
      counts as lost, and the contact's media pauses after 2 s. That is what the contact experiences, and the first packet
      ends it. A websocket that reconnects while media flows changes nothing, and nobody muted becomes lost by it.
    - Without the pause (the option off, or Signal) all of this changes only `Outcome.Lost`: the end notice, and the
      refusal of a rejoin below.
  - **A relay lost meanwhile ends the call** (`media_lost`, D86): it is our path to WhatsApp, and there is nothing left to
    come back to. The pause itself loses no relay.
  - **The silence watchdog rests during a hold or a pause** and starts anew afterwards: the phone may stop sending
    meanwhile.
  - **Cameras (D73, D74) need no rule of their own.** The people stay in the call, so each keeps their place, turn and tile;
    whoever watches again asks for a key frame, as at any join. Your own camera's frames are lost before WhatsApp during
    the pause. If it ends meanwhile the members are told "off", and "on" with its first frame, also when that comes
    before your membership. meowcaller asks for a key frame at the resume if frames were lost, so your picture never
    starts in mid-stream.
  - **A rejoin after the end must not ring the contact.** `Hub.late`, which already refuses a late answer (10 s), also
    refuses a new membership (in a group portal only `!wa call`, D83) for a minute after a call that ended with your connection lost (`LateRejoinWindow`): nothing
    in a membership tells an automatic rejoin from a new call. The call may end before your membership does (the contact
    hangs up 3 s after the loss, your leave comes 15 s later), so half a minute, as it was first, left too little. A
    client back before its leave has its old membership, which is no new one. The bot says that the call is over and to
    start a new one in a minute. `!wa call` is refused as well, because the rejoin would be taken for its answer. A
    client that comes back later than that still calls the contact.

**A group call that someone else starts, 2026-12-24. On `m8-answer` and `all`, not deployed.** Built: the library, `pkg/wa`,
`wa-test -answer-group`, the ring in the portal and the fork's lookup; the local e2e with a fake WhatsApp leg passes
(`tests/m8i/e2e.sh`, `TestE2EOffer`). The test device has answered and left such calls live (2026-12-25, block 2i of the
runbook: runs 2ia, 2ia2 and 2ib passed); the bridge itself has not.
- **D76 — a group voice call that someone else starts rings in that group's portal.** Replaces D61 and narrows D43 and
  D52 to offers we do not bridge.
  - **It is the 1:1 inbound path with the group as the chat** (`wa.Offer.Chat`, `portal.Offer.Peer`), behind D65's `users` and `multi`. The bot
    rings; you alone can answer (D46). Tiles start after the answer, in both directions.
  - **Only a join after the ring began is an answer.** Element Call does not leave by itself in groups, and a call from
    others must not open your microphone. So being in the room's Element call already is no answer, nor is a client that
    rejoins by itself after a lost connection: the bot says to use the WhatsApp app. The hub
    reads who is in the call before the bot joins it (`!wa call`'s read, D50), and the core looks once more right before
    the ring and when its request returns (`CallOptions.RingFirst`). *Since 2026-12-28* a late response costs no answer: the
    ring itself comes back among the room's events, and a join behind it there is one, also before the request returns (a
    lost response is asked for again after 4 s, about when real answers come). A ring that fails ends the call here at once, with
    the same notice, instead of holding the gate for 90 s that nobody can answer. A late answer to a ring that just ended
    (`LateAnswerWindow`) does not keep a new call from ringing: you wanted to join this group's call.
    - **Who may still rejoin** (within D75's `LateRejoinWindow`, a minute): you if your connection was lost in the last
      call here, and you if you left the room's Element call while no call of ours ran in it. A lost connection and a
      hangup look the same then, because our bot is no longer in LiveKit to see which it was. *The price:* a call within a
      minute after you left the Element call that a group call had left you in rings on the phone only. Hanging up in the
      running call costs nothing.
    - *Not covered:* a client that comes back later than that minute, during a ring; and a join sent before the ring that
      the homeserver hands us only after it.
  - **Not bridged:** video calls (*bridged since D84*), voice chats (`lightweight`), calls without a group ID, calls your own account started on
    another device. A call in a group of two is offered as a 1:1 call [seen live] and stays one.
  - **While it rings** only the preaccept goes out, as it does today for every group offer. A member's decline does not
    end the ring. It ends when WhatsApp ends the call or its ring, when another device of your account declines or is
    connected in the roster, or at our own time limit. Whoever stops offering the call drops it in the library
    (`Leg.EndLocally`), so that a later offer of the same call rings again. The room gets no notice twice in a row for
    one call; if the later offer is not bridged, mautrix-whatsapp's notice comes. What was bridged is kept per login, since
    two logins in one group get the same call ID; an offer of the same call that comes while our side of an unanswered
    ring is still ending is not bridged and gets that notice too.
  - *Known limit:* if one Matrix user has two logins in one group, the login that does not bridge the call still posts
    mautrix-whatsapp's "use the WhatsApp app" notice.
  - **A ringing group call holds the login's one gate,** for up to 90 s: another incoming call is "busy" meanwhile and
    rings on the phones only, and you cannot call out.
  - **The answer** is one `<accept>` to `<call-id>@call`; then rosters bring a relay and a key, or ask us to make the key.
    We make one only as a member: for the roster of the moment, and only if it lists this very device as connected
    [inferred: that such a roster follows the accept]. The log says `group rekey request not answered` otherwise. Each
    device gets the key as soon as it is encrypted for it, so one that hangs (10 s) keeps nobody else waiting.
    The offer's own relay is used until another comes [inferred: whether its credentials last is unknown]; if it cannot be
    reached, the one the roster names by then is tried. Without media
    after 20 s, or when no relay is left, the call ends here. A group call never prefers a relay marked `is_fna`
    [inferred from the calls we start; the log says `fna=`, the first suspect if nobody is heard].
  - **Leaving is always told, by one `<terminate>`** to `<call-id>@call`, whoever ends an answered call here: you, the
    shutdown of the bridge, or the library itself when the media is lost or never starts. Seen live on 2026-12-25: with it
    our device was gone at once, the call went on for the others and joining again was fine (run 2ib); without it the call
    went on too, but our device stood there as "Reconnecting" for a while (run 2ia2). So there is no choice
    (`engine.terminate`).
  - **Your decline is told, by one `<reject>`,** as in a 1:1 call. Seen live on 2026-12-26 (run 2ic): the call went on for
    the others, and the account's own phone stopped ringing.
  - **Only an offer that calls us rings.** Our own entry in its roster says so: `outgoing` while someone rings us, `invited`
    while the call merely runs and could be joined. Seen live on 2026-12-26 (`wa-test -watch`): after a ring that ended, the
    same call was offered again with `invited`, and once more with `outgoing` when the caller rang us again; both without a
    relay. An `invited` offer also came when the device connected during a call. The library ignores it and keeps no call
    (`engine.onlyInvited`), or the offer that rings would only bring its roster. mautrix-whatsapp's notice for it stays,
    unless we bridged the same call. The caller's "wave" shows a notification on the phone and does not ring: D79.
  - **An end on this device only sends nothing:** while the call rings, our time limit, a shutdown, or another device of
    your account that takes it (`EndLocally`, or a hangup before our accept).
  - Joining after the ringing stopped: D90.

**Two additions to group calls, 2026-12-26. Built on `group-extras`, now in `group-video`, not deployed, nothing of it seen
live.**
- **D78 — `!wa ring [name]` rings people of the running group call again.** For whoever may use `!wa call` there
  (`Hub.commandRoom` is both commands' check), in a call you started, answered or went back into. *Changed on 2026-12-27, as
  you asked:* without a name it rings everyone (before: the only one, or a list), and a name need not be exact.
  - **Without a name:** everyone in the call's roster who is not `connected`, once each, but for those whose phone rings at the
    moment (`outgoing`, or `receipt` once the ring reached a device: seen in the roster after such a ring on 2026-12-27).
    The reply names who is rung, whose ring failed, and who was being rung already. If all are, it says how to ring one by name.
  - **With a name:** that one, also while their phone rings: should WhatsApp leave somebody at `receipt` after a ring that ran out
    [unknown], this is the way out. The name is looked for among everyone in the call, so that someone who is in it gets "is in the
    call already". One match is rung; several are listed and nobody is rung; none gives the list.
  - **What matches** (`named`, `nameKey`): names are the ghosts' in the room; who has none there is named as the notices name a
    contact, with the number. Case, accents, punctuation and what stands in brackets at the end ("(WA)") do not count. The first
    rule that anyone meets decides: the same name with the brackets; the same name; each word a part of a word of theirs, in any
    order; the same with typing errors, one per word of 4 letters or more, two from 8 on (missing, extra, wrong or swapped
    letters). Accents are taken off with `golang.org/x/text`, which the module graph had already.
  - **There is no limit in time** against ringing somebody again and again, and there was none before: only "once per command",
    "not who is being rung" and the next point.
  - **From when:** once a first voice came from WhatsApp (meowcaller's `CallPhaseActive`). Before, everybody's phone rings anyway.
  - **`pkg/portal` knows only `MemberRinger`,** two methods of a leg with the people as `Resolver.Member` takes them; `wa.Leg`
    has them for a group call, Signal's legs have none.
  - **The stanza** is meowcaller's `Call.RingParticipant`: an `<offer>` of this call to the person's account, with their devices
    and the connected members, no key, no relay and no group ID. By meowcaller's changelog that is what a phone sends to add
    someone, captured in a call without a group. What we saw live is the other end: rung again, we got an offer of the same
    call with us as `outgoing` and without a relay. That fits.
    [inferred: that WhatsApp takes it from us, for someone who is in the roster already, and in a group's call.]
    **In a call that others started** it is also unproven that a member who is not the creator may ring at all; the stanza names the
    creator as such.
  - A refused ring leaves the call alone (`onCallRefused`), and the reply does not know of it: "ringing" means that the
    offer went out.
  - The fork registers it beside `call`: `portal.RingCommandName`, `RingCommandArgs`, `waportal.Network.RingCommandHelp()` and
    `Hub.RingCommand`, which takes the same arguments as `CallCommand` and always has a reply.
- **D79 — a `<reminder>` gets one notice in the group's room; it rings nothing.** It is probably the "wave", which shows a
  notification on the phone of someone who did not answer. *The evidence is one run* (2026-12-26, `wa-test -watch`, times
  approximate): the wave was pressed at :20; an offer with us `invited` came at :20.3, the `reminder` at :27.3. Such an offer also
  comes without a wave (D76), so it is no sign of one. That a `reminder` comes only for a wave is not known.
  - *Since D90* it is also a hint of the running call, if it names the call's creator [unknown whether a real one does] and is
    no voice chat's. If the button would go into that call, the notice names it and `!wa call`; else only the WhatsApp app,
    as a new call could ring the whole group. `joinable=` in the notice's log line says which.
  - **So the notice says only what the stanza says:** WhatsApp reminds you of the call that is running in this group. Not
    "waved", and no name: neither the creator nor the sender of the stanza is known to be the person who waved.
  - **When:** group calls that others start would ring there (D65's `users` and `multi`), your calls are not off, no call of ours is
    in the room, and your account is not in the call. At most one per call and minute; a replayed one gets none. If
    the stanza names no group, the call's last offer does.
  - **The log line `whatsapp call reminder`** proves the rest, in the bridge and in `wa-test -watch`: `stanza=` is the whole
    stanza's shape, with JIDs masked, the values of known protocol attributes (`plainAttrs`), and of any other value only that it is there.
    `docs/m8.md`, block 12.

**A LiveKit room that is gone, 2026-12-25.**
- **D77 — a join of a LiveKit room that does not exist takes a new token and tries again.** Only lk-jwt creates the room,
  when it hands out the token (`room.auto_create` is off), and LiveKit removes an empty room about 20 s after the last one
  left (measured: 20.1 s and 20.6 s). A call that starts just then gets its token for the old room, finds it gone (404
  "requested room does not exist") and, before, ended at once: seen live on 2026-12-25. `matrixCall.joinLiveKit` now gets a
  new token for every try, after 0.2 s, 0.4 s, 0.8 s and then every second, until 6 s after the first join began. Every
  other error is final, and so is a join that itself took that long.
  - The SDK drops the server's answer; `lk.ErrNoRoom` stands for its two errors in this case, pinned by `TestJoinNoRoom`.
  - **Not covered:** the SDK's own reconnect during a call keeps the old token, so a room that vanished meanwhile (LiveKit
    restarted) still ends the call after about a minute. And a human who starts a call and hangs up while the bridge is
    still joining still has the contact dialled for a moment; the retries make that window longer.

**Less delay from WhatsApp, 2026-12-26.** (D78 and D79 are above.)
- **D80 — received WhatsApp audio waits in one buffer, ours, in 1:1 calls too.** The user measured about 200 ms more delay
  from a WhatsApp phone to NeoChat than without WhatsApp. meowcaller's playout holds back one 60 ms packet, until it sees
  the next one's timestamp, and our ring then held it again: about 130 ms together at regular packets, about 70 ms with
  the ring alone (simulated with the real code). Now every call takes the packets from `OnParticipantAudio`, as group calls
  did already: one `voice` (`pkg/wa/voice.go`) per person, and one for a whole 1:1 call, also one that others were added
  to. The ring covers as much jitter as before, late and repeated packets never reach it (meowcaller drops them, D86), and
  meowcaller's playout and mixer have no sink. `TestVoiceDelay` pins the wait.
  - **What stays:** the ring's 70 ms (jitter), and WhatsApp's 60 ms packets. Towards WhatsApp there was one ring only.

**Two people in a group call we start, 2026-12-26.**
- **D81 — audio of RTP payload type 121 is unpacked from its RED layer before it is decoded.** Live, both people of such a
  call went silent as soon as the second one connected, and the other was back when one left. Packets kept coming and
  authenticated, but each gave 10 to 20 ms of quiet PCM instead of 60. Phones may send type 121 (`mlow-red-1`) in place of
  120: a small header, copies of earlier frames, then the current frame. meowcaller accepted the type but gave the whole
  payload to the decoder, which read the header as a 10 ms pause. Now `participantAudioReceiver` takes the layer off, for
  audio in video packets too, and only the payload type decides: a bare frame can look like a RED header.
  - **Captured and confirmed live on 2026-12-26** (`calls-m8a`, a phone and a WhatsApp Web): the first person changes from
    type 120 to 121 when the second joins, the second starts with 121, and everybody hears everybody. Before that the cause
    rested on the numbers above, on whatsapp-rust (type and layout) and on meowcaller's open PR #77 (the same silence with
    three people). What the debug log says, per person:
    - "participant audio payload type changed": 120 to 121 for whoever was there first when the second person connects, 0 to
      121 for someone who starts on it.
    - "malformed RED audio payload" or "MLow frame in an unknown form" (once, then every 100th), with the first byte: a form
      we cannot read.
    - No 121 and neither warning, but still about 10 ms per packet: the phones send one-byte pauses, which are never
      reported, and this change does not help.
  - **Open:** why calls that others started were loud. How many people were connected in those was not recorded.
  - **Not done:** the copies are not used to repair lost packets. The other multi-frame envelopes whatsapp-rust knows (first
    bytes other than 0x92, one frame, long lengths) stay silent, but the same warning reports them.
  - Tests: the forms and the switch there and back in meowcaller (`TestRedPayloadTypeIsOneStream`), two people into two
    taken voices here (`TestTwoVoicesAsOneJoinsAndLeaves`). Two tests, because meowcaller's receiver has no exported way in:
    ours does not notice if the library loses the unwrapping, so run the library's own after updating it.

**Group video after the first real call, 2026-12-26. Built on `group-video` (cut from `group-audio`, with `group-extras`
merged), not deployed.** That call (`calls-m8a`, `!wa call video`, a phone and a WhatsApp Web) showed: both see our camera
from the start, voices stay clean, a member's picture comes at about 15 fps and is back at once after camera-on. The
phone's own camera-off in a group is state 6 and on is 1, so ours are right. Our parser finds no orientation in its video
packets with three connected; its `<video>` stanzas have one. (Whether the packets carry one in another form: D87.)
- **D82 — a member's `<video>` stanza turns, stops and starts that member's camera.** Replaces D73's third point.
  - The library names the sender (`VideoState.Sender`): the call stanza's `from` if that is a user's device, else its
    `participant`. `<call-id>@call` or nothing is unknown, which changes nobody. [Seen live for `mute_v2`: `from` is the
    device. That `<video>` has the same form is inferred; the log's `whatsapp peer video state person=0` would show that it
    has not.]
  - The orientation holds for the device that said it until it says another one or its packets carry one (how long theirs
    holds: D87). State 6 or 0 mutes
    the tile at once, 1 brings it back with the next frame. A stanza before the first frame, or before the roster names its
    device, waits for it. The 5 s without frames stay as the fallback for a phone that says nothing.
  - Each device's last word is kept: with two of one account in the call, an off of the one that is not shown does not keep
    the other's picture away.
  - It still never touches our camera (D74).
  - *Not known:* whether a phone's rear camera sends its orientation the same way. The first call was with the front one.
- **D83 — Element's call button in a group portal calls the group, or joins its running call (D90; your decision).** Replaces D49; no setting per group,
  Element's lobby asks first.
  - Your new membership is the trigger of a DM call (`Hub.trigger`) with `!wa call`'s refusals: the bot's notice says why, and
    nothing is dialled. Nobody rings in Matrix, as you are in the call. For users outside `group_calls.users` nothing happens.
  - **Video** whenever `group_calls.video` and your `calls` setting allow it, whichever button it was; else voice. `!wa call`
    is the way to a voice call with group video on.
  - **It must not ring a whole group by accident.** So not for: a room with a call or a ring (you join that one, also while
    it is held, D75); a renewed membership (js-sdk writes `created_ts` only then), which is all that a bridge started
    meanwhile sees of an old one; a second device while the first is in the call; a late answer to a ring (its notice
    stays); and a membership without its ring notification, unless it joins a call that we keep in the room, which rings
    nobody (D91).
  - **A press is told from a rejoin by its ring notification** (`Hub.awaitPress`; it replaces, since 2026-12-27, a minute
    without the button after every leave outside a call of ours). Element rejoins by itself after a lost connection, with
    a membership like a new one, and after a call our bot is no longer in LiveKit to see whether you hung up. But js-sdk
    sends the notification only for a join that Element Call asks for, as the first one in the call, and drops it once
    anybody is in the call; its own rejoin sends none (read in 24929be and 3f05dc4, `pendingNotificationToSend`). On
    2026-12-27 all 10 presses in a group had one, 0.3-2.2 s after the membership.
    - So the button works at once after every end, also one with your connection lost (your decision, 2026-12-28), also while
      the lost client's old membership is still there [if js-sdk sends the notification then: not seen yet]. `!wa call` still waits for that minute (`Hub.late`, D75): it rings the room,
      and your client's own rejoin would answer.
    - A refused press costs the next one nothing. The minute was started again by the leave after each refused press, and pressing on kept the button blocked.
    - A rejoin calls nobody however late it comes, also after a restart of the bridge; the minute let a later one through.
      The bot says so once no notification came for `PendingDeclineWait`, 10 s.
    - The wait takes neither the room nor the login's gate, so another call that comes in meanwhile is bridged; a press whose
      notification finds one is refused as busy. Your leave ends the wait without a word, and the next press is a new one. A
      second device that joins meanwhile joins the first, and its Element sends no notification.
    - A client that sends no such notification cannot use the button; `!wa call` works. The notice after those 10 s fits it
      too, and names the command first.
    - *Not covered:* Element Call joining anew without you. Its "Reconnect" button is a press; from its source, only a
      changed LiveKit transport would do it by itself [inferred].
    - A call that others start keeps the minute (D76): an answer has no notification either, as the bot is in the call first.
  - And not when you join an Element call that somebody else has open in the room: the bot says that nobody was called.
    `!wa call` still does not mind them (D50).
  - **The button is there from the start,** as you asked: Element shows it only where you may send a call membership, which
    mautrix-whatsapp forbids in groups. For the users in `group_calls.users` a group's info sync now writes D57's entries
    (`Hub.GroupPowerLevels`, one hook in `wrapGroupInfo`): new portals get them at once, older ones at their next sync
    (`!wa sync group` in it does it now) or first bridged call. They stay in every such room for good, after a rollback too. A
    community's space gets none; a shared portal gets them, and its button is refused (D47).
  - The ring recipient workaround stays off there: its pulse is the bot's membership, which is the call itself in a group.
- **D84 — a group call that others start as video is bridged.** Narrows D76. As a video call with your camera where
  `group_calls.video` and your setting allow it, else as a voice call; then the leg says 6 (camera off) at its start and never
  0, which turns a call to voice. The accept carries a `<video>` child whenever the call is one (after upstream meowcaller 927f452,
  which reports that the server ends an accept without it after 0.4 s). **Not seen live.**
- **D85 — what the review of group video changed in the library.**
  - One member's key frame request no longer stops our camera for everybody; P frames go on until the key frame. The stop
    stays where frames are missing for all (start, camera on, a relay's move, a full queue).
  - A key frame 0.4 s after someone joined or a new key was installed, one for both.
  - The request for a member's key frame is repeated every 0.3 s until one comes; before, a lost request froze the picture
    until the phone's own. **In 1:1 video calls too:** a loss there now costs a request every 0.3 s while it lasts instead of
    one, and a phone that answers each may send more than one key frame. Kept, as the frozen picture was the same fault.
  - Receiver reports for the members' cameras while ours is off, in group calls; for 1:1 calls see D39.
    That they stop a phone's fall to 5 fps is inferred from the 1:1 measurements in `docs/m6.md`.
  - **A picture that is missing says why, in one throttled line:** `a stream cannot be read` (unknown stream, unknown type or
    a wrong key), `a camera's picture stands still` (packets lost), `a camera is on but no picture of it arrives`, `a person
    sends the cameras of two devices`, and for ours `our camera does not reach WhatsApp`.
- **Left out of group video, in the order to look at them** if a live call shows the need:
  - The rollover counter of a stream older than 65,536 packets when we first see it (video about 18 min, audio about 65 min):
    nothing of it decrypts. Trying the next counters would fix it.
  - A second video stream per camera (WhatsApp's simulcast), if `a stream cannot be read` names one.
  - Repair from FEC packets; WhatsApp Web's form of a group report (whatsapp-rust #2402); orientation in a 0xBEDE header; padding in video
    packets; a log line for refused audio inside video packets.
  - Our camera waits for the first member's audio, so it starts late if everyone who joined is muted.
- **D86 — what upstream meowcaller does since 59cb690, we no longer do ourselves.** Not seen live.
  - **Our accept goes out in `Answer`,** not at the caller's first `mute_v2`. From then on another device's answer ends
    nothing here. If a 1:1 accept cannot be sent, the call rings on elsewhere and the bridge says that it failed.
  - **Late and repeated audio** is dropped by the library alone, per stream; the counter `late_packets` is gone.
  - **Received video waits 100 ms for a packet out of order,** in the library; before, each cost the picture until a key frame.
  - **On a congested relay our pictures are dropped whole** until a key frame, which our encoder is asked for at once, then
    at most every 300 ms (`tx_video_dropped_sender`, which counts a pause's too). Congested means more than 15000 bytes
    unacknowledged, the oldest for more than 800 ms: the bytes alone would also be a key frame on its way.
  - **The end:** a lost relay ends every call as `media_lost`, 1:1 ones too, except an incoming one nobody has answered:
    that rings on, and WhatsApp is told nothing. A device that is busy no longer ends a call
    we placed. A decline on your phone ends a ringing 1:1 call when the caller's terminate comes.
  - **Muting:** in a 1:1 call we placed, the library tells the contact once that we are not muted; we never mute. For
    group calls: D88.
  - **Kept, though the library has something like it:** our 45 s limit for old offers, by the offer's own time, because
    the library goes by a queue time whose meaning is an assumption; and `admit` instead of the library's offer gate,
    because whether a call is bridged is decided after the offer (calls off, busy), so a group call that is not has to
    be dropped afterwards anyway.

**The first group call with a phone and WhatsApp Web, 2026-12-27. Built on `group-fixes`, not seen live.**
- **D87 — how long an orientation from the packets holds.** Seen: with two connected (one member and us) the phone's packets
  name an orientation, with three our parser finds none. The library kept the last one for the rest of the call, so after a
  phase of two every later stanza was ignored and turning the phone changed nothing.
  - The library now says only what a picture's own packets name. The one place that holds a value is `camera.hold`: until a
    stanza names another orientation, another device films, or the person leaves. A stanza within 0.3 s after the packets named
    one does not end it: they show a turn first. The same orientation again keeps it, because only the packets tell a rear
    camera (3 when upright) from a front one (1).
  - 1:1 calls go through the same place. Their packets name it all the time, so nothing should change there.
  - The library reads the value whatever else is in the header extension, at any length (whatsapp-rust #1470).
  - **Open: a rear camera with three connected** is upside down when upright, unless the value from a phase of two still holds.
    A stanza has only the phone's position. If the camera is switched while a value holds, that one is wrong until the phone is
    turned. The log line `video RTP extension` shows whether the packets say it in another form; only if not is it worth
    guessing the side from pairs of stanzas.

- **D88 — a group call hears our state again when someone comes,** as native clients repeat theirs after every join and
  leave. The library does it (`repeatOurState`), 0.4 s after a member joined or a new key came, where it already asks our
  encoder for a key frame: the microphone, and in a video call the camera, on (1) or stopped (6), never 0, which makes it a
  voice call (D84). Our camera state machine here is unchanged; 1:1 calls send what they did.
  - **Why:** whoever joined later was told neither. In the test the phone showed our tile as reconnecting, without a picture,
    while the call had three. **The cause is not known:** turning our camera off and on did not help then, so this may not either.
  - **What the relay tells us** was thrown away: RTCP with sender SSRC 1, keyed with the call's `hbh_key`. The library now
    decrypts it and sums it up in the debug line `relay feedback`, and treats a key frame request in it like a member's.
    That it opens with that key is after whatsapp-rust, not seen live. The line decides about answering NACKs (lost packets
    of ours, a possible reason for the burst of key frame requests in the test) and about the second video stream, which
    we describe to the relay and never send, as WhatsApp Web's captured request does. Neither is changed.
  - A key frame request now names who asked (`pid`), and `call over` how many key frames we made (`transcode_idrs`).
- **D89 — when someone leaves, their picture goes at once and their tile after exactly 5 s.** Before, the last picture stood
  still for 5 s, and the tile went up to 1 s late. If they come back within the 5 s, the picture is there with the next key
  frame, unless their device said that its camera is off. In the test two returns took 2.0 and 3.5 s, so the 5 s could be 4
  but not 3. How long a return to a new tile takes is in `a person has their own tile` (`took`) and, for LiveKit's part, in
  `joined the media`; one took 3.5 s, the others about 2.2 s.

- **D90 — calling a group whose call runs goes into that call.** Seen on 2026-12-27: you left a group call that went on for the
  others and pressed the call button. A new call was placed, the server refused it (411), and the ring tone went on until you
  left. The button and `!wa call` both end in `Session.DialGroup`, which now means "get into this group's call": the running one
  if we know of one, else a new one.
  - **What we know is only a hint** (`Session.running`, one call per group, in memory): the last call we placed there, or that an
    offer, a notice or a reminder (D79) named, whether or not it rang here. It goes when WhatsApp says `group_call_ended`,
    and a call of ours goes when the server refuses it; ours never replaces one that was named while we placed it. After a restart it comes back
    with the offer that a device gets when it connects during a call (D76); so nothing is kept in the database. That this offer also
    comes for a call we had left is not known.
  - **WhatsApp decides:** the library's `JoinGroupCall` asks it who is connected (`<lobby query="1">`) and then sends the same
    `<accept>` as for a call that rings here. Nobody is rung. [From a WhatsApp Web capture and two other projects; it
    works live.] The lobby also says whether it is a video call; in one without your camera we say 6, as in D84.
  - **Over** (nobody but us connected, no roster, an error): a new call. **No usable answer within 5 s:** nobody is
    called and the notice says so; the hint is dropped, so that the next try, at once if you like, places a new call instead of
    failing for ever; the notice says that too.
    **Any other failure:** a notice, and nobody is rung, because a new call would ring everybody.
  - **In it** (`Accepted`, the end of the ring tone) at the first roster that has us connected too. Without a key or a relay the
    library leaves after 20 s, and the notice says that going back in failed, not that nobody answered or that the call ended.
  - **A refused offer ends the call at once,** in a group, to a contact and when going back in. The ack need not name the call, so the library
    matches the ID of our stanza (`entryID`). [Inferred: that the error ack carries it; the line `call rejected by server` shows it.]
    The notice says "refused by the server (code)", for 411 in a group also that a call may already be running. That
    411 means this is inferred from the one case.
  - **Still refused:** `!wa call` within a minute after a call that ended with your connection lost (D83; the button works), so
    that Element's own rejoin rings nobody; right after a ring that nobody answered (`LateAnswerWindow`); and a group too large to
    call, though one could join its running call. The button and `!wa call` give the same notice, which does not say that the
    call has ended.
  - **Redundant, kept:** `Session.offers` also holds a call's group, but `admit` consumes it, and it is about one offer's age and kind.
- **D91 — the room keeps showing a group call that goes on without you** (2026-12-29). When you hung up in Element, all our
  memberships went, and Element showed the call as ended while the others were still in it. Now the bot stays in the room's
  call with a membership alone, no media, as the ring pulse has (`Hub.keepCall`), and leaves when WhatsApp's call is over.
  Tested live with three people on 2026-12-31, but not since two later changes: a join whose start is known no longer reads
  our old membership first, and the library makes one new relay connection for who comes, not a second one after 12 s.
  - **The hangup means the same:** we leave WhatsApp's call at once. Only the room still shows it.
  - **One membership throughout,** so nobody sees the bot leave and come back. All our calls in a room have the same state key,
    so the next one takes the membership over: `MatrixCall.HandOver` stops the old keep-alive and cancels its delayed leave,
    and the next join overwrites the event. Both ways: from the ended call to the kept one (`CallOptions.BeforeLeave`, after
    WhatsApp's hangup and before the people's tiles go) and from the kept one to the call that goes back in (`Hub.takeKept`).
    The old sweep marker goes after the new one is written. If the new join fails, the membership is emptied at once. A kept
    call that is already leaving is waited for.
  - **The call's start stays.** Element Web's timer shows the age of the oldest membership (`memberships[0].createdTs()`), and
    yours is a new one each time. So all our memberships in a group call, the people's tiles included as the bot's own one
    hides behind them, carry its start as `created_ts`. It has one owner at a time: the call's `portalRoom.since`, then
    `keptCall.since`, then the call's that goes back in. `expires` counts from `created_ts` in js-sdk and ruma, so it grows by
    the time since the start: a membership still expires 4 h after its join.
    - Nothing else hangs on the oldest membership: js-sdk's `getTransport` ignores it (`multi_sfu`), key distribution compares
      `created_ts` only per device (and our rooms are unencrypted), and the ring goes out only into an empty call. The
      members' order changes: ours come before yours.
    - Limits: the start is our own join, so the timer may jump by the moment between your press and that.
    - Without a start (1:1 calls) `rtc.Join` writes `created_ts` only over a membership that is still there, a crashed run's:
      Synapse would keep an identical event, and its 4 h would run on from the first join.
  - **Element Web's call entry in the chat** stays "ongoing" only because the membership never goes. It ties the entry (the
    ring notification) to the room's session: when the last membership goes, it forgets the entry, and for a new session it
    waits for a notification that references the new membership (`LatestRtcNotificationEventStore`). Joining again after a
    gap would not bring it back, and a new notification would notify everyone and add a second entry.
  - **The notice** says "You left the WhatsApp call to X after 0:19. It is still running: join this room's call to get back in."
    It names no button, as clients differ. None follows when the call is really over: the room's call goes away then, and a
    message about a call that you left yourself would only notify you.
  - **The end:** WhatsApp sends `group_call_ended` also after we left (seen in every logged case, up to 21 s later). In case we
    miss it, the server is asked every 5 min (`Session.GroupCallOver`, the lobby query of D90), and after `MaxCallDuration`
    the bot leaves anyway. The sweep's marker and the delayed leave work as for any membership of ours.
  - **Joining it is a press without a ring:** Element Call rings only if nobody is in the call when it joins (js-sdk), so
    `awaitPress` does not wait for the ring notification then. Such a join only ever goes into the running call (`DialGroup`
    without targets): if that is over, nobody is called, and the notice says so.
  - **Not after a lost connection, or an end that you did not ask for** (the silence watchdog, an error): your client is often
    still in the room's call then, and the bot in it would hide that nothing is bridged any more. After a lost connection it
    may also rejoin by itself, without a ring, and nothing would tell that from a join of yours (D83). The room shows the call
    as ended then, and a press goes back in, as before.
  - **The bot's tile** has no media until we are back in WhatsApp's call: Element Call shows it as waiting for media. Element
    Call does not close by itself in a group's room, so the membership does not hold it open.
  - **Only calls you were in.** Showing one that others started and you never joined would need another trigger, not another
    mechanism; not done.

**SG5 (1:1 Signal calls inside a mautrix-signal fork), step 1 of 3: the neutral hub, 2026-12-25. Built on `sg5`; the
Signal fork itself is step 2, below.** Numbers SD… are the Signal plans' (`docs/research/sg*-plan.md`).
- **SD72 — `pkg/portal` knows no network.** A peer (`Room.Peer`, `Offer.Peer`, a group call's person) is a string that
  only the network's code reads; WhatsApp's is the JID's text, which reads back unchanged. A login's network is a
  `Session` (connected, dial, two names for the contact); `GroupSession` adds the group calls and `Switched` the
  on/off signal. WhatsApp's half is `pkg/waportal`; Signal's lives in the Signal fork (SD78), because this module may not
  import signalmeow. So a Signal fork compiles neither whatsmeow nor meowcaller, tests included: a guard test in
  `pkg/sig` checks it (`TestCoreHasNoWhatsApp`).

  ```go
  func (h *Hub) Attach(key any, lk LoginKey, owner id.UserID, s Session) *Login // nil hub: nil
  func (h *Hub) Offer(ctx context.Context, l *Login, o Offer)                   // ctx bounds the whole decision
  func (h *Hub) Bridged(login LoginKey, callID string) bool
  ```
- **SD73 — calls are on by default (video) on every network** (decided 2026-12-25, for Signal as on WhatsApp;
  until then Signal's were off per user, silently, by a switch `Network.OptIn`, which is gone). A stored choice stays, also
  "off". Off is the same everywhere: an incoming call is left to the phones and the bridge's own notice, a call button gets
  "calls are off" and its ring is declined. A setting that cannot be read counts as a refusal, never as the default: no
  incoming call is bridged on it. `calls.enabled` stays false by default: it is the switch for the whole bridge.
  Being on sends nothing by itself: the login fetches Signal's relays once it is connected and then every 6 h, and a room
  gets no membership, power levels or message before its first call (`TestNeverChosen`). Who may ring is SD88's.
- **SD73 — `Switched` sessions are told,** once after `Attach` and after every `calls` command, for each login of the
  user. `Attach` does not wait for it: it runs under bridgev2's lock. An unreadable setting is read again every 30 s;
  until then the session stays as it was, off at the start. One goroutine per login tells it, so the newest setting
  is told last.
- **SD74 — `Bridged` is per login and covers the whole call,** plus 15 minutes. Per login, because two logins of one
  bridge may call each other and the callee, with calls off, must keep the bridge's own notice. An outgoing call counts
  from before its offer goes out (`Session.Dial`'s `offering`), because the far side may hang up before `Dial` returns.
  WhatsApp's session does not report its own calls: mautrix-whatsapp posts no notice for them.
- **SD75 — a DM portal's power levels are written only if needed:** if the owner or the ghost is below what the room asks
  for a call membership. mautrix-signal gives both 50, so its rooms are left alone. If the entry is needed it is 0, as
  before. The hub looks only when it joins, so in an old portal with you below it, Element's button stays disabled until
  the first incoming call or `call` command. Group portals keep D57 (WhatsApp's since D83 also from their info sync).
- **SD76 — one mask.** `logid.Mask` also shortens every UUID, so each place that masks a user ID, a state key or a
  request's URL covers Signal's ghosts. `MaskIDs` is gone.
- **SD77 — texts, devices, database keys and the config's network part come from `Network`.** WhatsApp's are the same
  as before, word for word (a golden test, and `waportal.Network`'s test): a changed key or device would lose settings
  or leave memberships behind. The config struct is one for all; a network's example config shows only the keys that do
  something there, and the upgrader keeps only those. `bridge.Network.DialTimeout` replaces `CallOptions.DialTimeout`.

**What changes for WhatsApp** at its fork's next sync: nothing in texts, keys, devices and config. Different are only
`Bridged` (per login, and longer for a long call) and SD75's rule, which writes the same entry in WhatsApp's DM portals,
where both of you have level 0. Its glue needs these edits: `waportal.Attach`, `waportal.Network`,
`waportal.ExampleConfig`, peers as strings in the resolver with `Group: true` for a group, and one hook that names the
login.

**SG5, step 2 of 3: the Signal fork, 2026-12-25.** Built on the fork's branch `calls-sg5` (from b3f4d6a, on
mautrix-signal 7501c40), not deployed.
- **SD78 — one Signal adapter, in the fork: `pkg/connector/signalcalls`.** It is Signal's `pkg/waportal`: the `Network`,
  a `Session` with the login's `sig.Endpoint`, the translation of signalmeow's call messages, relays, identity keys and
  the sync message for an answer. It knows nothing of bridgev2; `pkg/connector/calls.go` does. `cmd/sig-test` uses the
  same package (`internal/adapt` is gone). Media always goes through Signal's relays; there is no config key for it.
- **SD79 — an offer is decided before the bridge's own notice for it.** signalmeow reports a call message first as
  `events.CallMessage`, then as upstream's `events.Call`. `Session.Handle` passes an offer on and waits for
  `Endpoint.Flush`, so `Bridged` knows the answer when the notice is asked about. The hub has 4 s for the decision and
  `Handle` waits 5 s; a login's other messages wait that long. A refused offer gets no reply: the notice appears as upstream's.
- **SD80 — while calls are off, or without relays, an offer is not looked at.** The endpoint exists from the first
  "on"; off ends the relay refresh, and only messages of running calls go on to it. Relays are fetched on a goroutine of
  the session once the client is connected, so neither a login nor a start waits for them.
- **SD81 — call messages are not kept for retry requests** (`sendContent` in the fork's signalmeow). A stored offer would
  be resent for up to 30 days with a new timestamp and ring long after the call.
- **SD82 — a panic in call code ends one call, not the bridge.** One helper, `pkg/guard`, recovers and logs the place and
  the type, never the message, which may hold an ID. What follows depends on the goroutine:
  - pkg/sig (a call, its read loop, audio sender, video feedback and reports, pion's callbacks): the call ends with a hangup.
    The signaller, the relay fetch: that send or fetch has failed.
  - pkg/bridge and pkg/lk (the call's run, its cameras, the Matrix room's goroutines): the call ends as failed, both legs are
    hung up, the end notice is posted.
  - pkg/portal: a panic outside the core (the network's own code) frees the login and the room, and is logged. The caller's
    phones ring on, as for any call that is not taken; there is no notice. In `NewLeg` it also goes on to `Offer`'s caller.
  - The fork's glue: that message, that relay fetch or that sync message is lost. signalmeow acknowledges a message only after
    its handler, so a panic would otherwise return with it at every start.

  **Not covered,** a panic there still ends the process: goroutines and callbacks of pion and the LiveKit SDK;
  `Endpoint`'s own bookkeeping; `matrixCall.watch`; the tiles of a group call (`pkg/bridge/people.go`), the ffmpeg pipes
  (`pkg/ffpipe`: H.264 and turned pictures), and for WhatsApp pkg/wa, meowcaller and whatsmeow. No input is known that
  triggers a panic anywhere.
- **SD83 — a login's calls end before its keys and its connection do.** `Session.Close` runs first in `Disconnect`, in
  `LogoutRemote` and in `sendLoggedOutState`, which every way of being logged out goes through. Where signalmeow has
  closed the connection by then, the hangup still travels in the media channel. It takes at most 4 s (3 s hub, 1 s
  endpoint). With a dead connection upstream then waits up to 5 s for its websocket, so bridgev2's 5 s for a
  shutdown can run out, as they can without calls.
- **SD84 — "off is upstream" is a test.** `TestOffIsUpstream` runs one script (portals, texts, edits, reactions,
  deletions, receipts, calls from Signal and from Element, a reconnect, a shutdown) with the real connector, bridgev2 and
  signalmeow against a fake homeserver and Signal server, and compares every Matrix request and Signal send with
  `testdata/upstream.txt`. That file comes from the unmodified upstream tree, and `scripts/fork-check.sh` runs the test
  there again. The variants: the default config; calls enabled but never chosen; off; an unknown and an unreadable
  setting; off again after a refused and after a whole call.
- **SD85 — the fork scripts have a profile per fork** (`load_profile` in `scripts/fork-check.sh`): base, hooked files, line
  budget, patched files, own files, accepted version lifts. For Signal, fork-check also fails if whatsmeow or meowcaller
  is compiled. Two of the Dockerfile's hooks repair upstream's own: its `COPY pkg/libsignalgo/*` loses the directory
  `signalversion` (since 017e4b8), so that image does not build. Upstream's CI uses another Dockerfile.

**SG5, step 3 of 3: end to end, 2026-12-25.** Not deployed; the runbook is `docs/sg5.md`.
- **SD86 — the LiveKit SDK logs through the hub's logger** (`portal.New`, once per process): warnings and errors only, IDs in
  their fields masked (`pkg/lk/logger.go`). Neither fork had set it, so the SDK and its pion wrote about 25 lines per call
  straight to stderr, a ghost's user ID (for Signal, the contact's account ID) among them. The WhatsApp fork gets
  this with its next sync.
- **SD87 — one end-to-end suite, from outside.** sg5-plan's two sets (hub with real `sig.Endpoint`s; connector and bridgev2 in
  the test's process) would have written `signalcalls.Session` a second time for the test. Instead `TestSynapse` in the fork
  starts the bridge as a process, with its config file and SQLite, against the local Synapse and LiveKit. Bob uses the
  client API and `lk-test`; contacts and bob's phone are signalmeow clients with `pkg/sig` endpoints on a fake Signal
  server. The process has no DNS, and its HTTP client dials only the fake.
- **Both call each other at the same moment: not always one call.** If the contact's call wins RingRTC's tie-break, our
  dial ends, but the hub still holds its one-call gate, so theirs is not bridged: it rings on, on your other Signal
  devices only. The same happens if their offer comes in the fraction of a second between Element's button and our offer.
  Seen in 4 of 8 local tries aimed at that window. The next call works. Bridging it would mean swapping the leg of a
  running Matrix call; left out until it is seen to matter.

- **SD88 — only an accepted contact rings** (`callResolver.accepted` in the fork). Accepted means that Signal's storage says
  so, or that the portal holds a message of yours, from Matrix or from another device. Everything else is a chat without a
  portal for calls: upstream's notice, nothing to Signal. Before, an unknown state counted as accepted, and the notice of a
  stranger's first call makes the portal, so their second call rang and got our answer while it rang: proof that the
  account is online. The other side of it: a contact you only ever called, or whose messages have all been deleted, does
  not ring until you write to them, unless Signal's storage knows them. Your own calls to anyone are not affected.
- **SD89 — how `m8-answer` and `m8-cameras` merged with this hub** (done 2026-12-26 on the branch `all`: those two with each
  other first, then `sg5`). Both sides had solved some things twice; what is there now:
  - **One record per bridged call,** `Hub.bridged`: `(login, call ID)` → `bridgedCall`, outgoing calls too. It has two fields.
    `until` is when `Bridged` forgets the call, zero while it is live, that is while it rings or is answered here; so
    `live` is no field of its own. `notice` is the last notice about it. The 15 minutes count from the call's *end*
    (SD74), for a ring nobody answered from the ring's end. `m8-answer`'s expiry from the admission is gone: a call over 15
    minutes would have got the bridge's own notice.
  - **An offer of a call that is over forgets its record** (`forgetBridged`), on every network and for contacts' calls as
    for groups', as `m8-answer` did: what is not bridged then gets the bridge's notice. A live call keeps it.
  - **`Offer.NewLeg` returns `bridge.InboundLeg`.** `EndLocally` is the optional interface `portal.LocalEnder`, asked for only
    when `Room.Group`; `pkg/waportal` asserts at compile time that `wa.Leg` has it. Signal's legs have none.
  - **`Offer.Peer` is where the call rings:** the caller, or the group of a group call (`wa.Offer.Chat`, as a string).
    `groupOfferRefusal` needs no peer at all: it reads the `Room` that `Resolver.Inbound` gave.
  - **`pkg/waportal` has the WhatsApp session,** with both branches' edits to the old `pkg/portal/login.go`. `DialGroup`'s bool is
    the video argument. `Hub.videoModes` replaces `Room.videoLimit`.
  - **What `call video` needs is the network's too:** `Network.CallCommandArgs`, empty without `Groups`, where the argument gets
    the usage. The `group_calls.video` key is in WhatsApp's example config only.
  - **The test from stanza to room is two now,** because `pkg/portal`'s tests may not import WhatsApp code: `pkg/waportal`'s
    `TestGroupOfferThroughAttach` and `TestGroupOfferLeg` (the real whatsmeow and meowcaller, up to the hub and from the leg
    on), and `pkg/portal`'s `TestGroupOffer` (the hub with a scripted leg).
  - **The WhatsApp fork's glue** needs, besides the list under "What changes for WhatsApp": `CallCommandArgs()` as a method,
    and in `Inbound` a group's JID as a string.

- **SD90 — late audio makes a ring wait longer** (`media.Ring.Continue`, 2026-12-25). A ring starts reading at 100 ms. Without
  a pause one late packet raises its level by itself, but every pause of the talker (DTX) takes it back to 100 ms, so
  jitter beyond that broke the sound off again in each phrase. `media.OpusStream` knows from the RTP time whether the
  talker paused or the packet was late, and only the second raises the prefill, by how late it was, up to 300 ms; 10 s of
  playing without any takes 20 ms back. In simulation (96 s of speech, `TestRingAdaptsToLateAudio`): 27 → 6 breaks with
  200 ms of jitter, 34 → 5 with a 200 ms stall every 1.7 s, 32 → 4 with every 11th packet lost, and nothing changes on a
  good network. Used by Signal → Matrix and, for both networks, Matrix → phone; WhatsApp's own audio comes from meowcaller
  as PCM without RTP times, so its rings stay as they were. Not NetEq: nothing is stretched or sped up, so the wait
  only changes at a break or a pause. `sig.playDelay` (lip sync) still counts with the 100 ms.
- **SD91 — one audio line per second at a Signal call's start** (`pkg/sigleg/audiolog.go`): 15 s long, then every 30 s, and
  the sum at the end. Made for a call whose first 5 s of the phone's voice are missing: `docs/sg5.md`, "Reading the audio
  lines".
