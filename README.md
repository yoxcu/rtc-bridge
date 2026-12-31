# rtc-bridge

Bridges WhatsApp and Signal calls into Matrix calls (MatrixRTC with LiveKit, as used by Element Call, Element Web and
Element X). It is the call layer that these two forks share:

- [yoxcu/mautrix-whatsapp](https://github.com/yoxcu/mautrix-whatsapp/tree/calls), a fork of mautrix-whatsapp
- [yoxcu/mautrix-signal](https://github.com/yoxcu/mautrix-signal/tree/calls), a fork of mautrix-signal

Neither the mautrix project, WhatsApp, Signal nor Element is involved in it.

> [!WARNING]
> **WhatsApp may ban your account.** Calls use an unofficial, reverse-engineered client
> ([meowcaller](https://github.com/purpshell/meowcaller)), and WhatsApp's terms forbid those. Do not use an account
> you depend on.

## What works

| | WhatsApp | Signal |
|---|---|---|
| Voice, both directions | yes | yes |
| Video, both directions | yes | yes |
| Group calls | yes, one tile per person | no |

- The contact's ghost is the caller in the room, so Element rings as for any other call.
- `calls off`, `calls voice` and `calls video`, sent to the bridge bot, set what each user gets.
- When your connection drops, the call is held for a while so that you can come back.
- `!wa call` starts a WhatsApp voice call; Element Web offers only the video button in bridged rooms.
- WhatsApp group calls are off until you list users in the config. Calling a group rings **every** member's phone.
- If you leave a group call and the others go on, the room keeps showing it, so that you can go back in.

This is a young project, tried by a few people on one server. The newest parts of group video have only been tested
against simulated phones.

## Requirements

- One of the two forks above (`deploy/m1` runs their Docker images). Bridged rooms must be **unencrypted**.
- Synapse with delayed events (`max_event_delay_duration`, MSC4140) and `matrix_rtc` transports (MSC4143).
- LiveKit and lk-jwt-service, reachable by your clients. `deploy/m0` has an example setup.
- ffmpeg with libx264 for video. The forks' Docker images contain it.

Then set `network.calls.enabled: true` in the bridge's config; the comments there describe the other settings.

## Layout

| Path | What |
|---|---|
| `pkg/portal` | calls in bridge portals: ringing, commands, settings |
| `pkg/bridge` | one call: connects a network's side with Matrix |
| `pkg/matrix/rtc`, `pkg/lk` | call membership, LiveKit |
| `pkg/wa`, `pkg/waportal` | WhatsApp |
| `pkg/sig`, `pkg/sigleg` | Signal |
| `pkg/media`, `pkg/transcode`, `pkg/rotate`, `pkg/ffpipe` | audio and video |
| `cmd/rtc-bridge` | standalone test tool for WhatsApp and LiveKit |

`docs/design.md` explains the decisions (D1, D2, …) that comments in the code refer to.

## Using it as a module

`pkg/wa` needs our fork of meowcaller. Go ignores a dependency's `replace`, so copy that line from this `go.mod` into
yours. Build with `-tags nolibopusfile`; cgo and libopus are required.

```sh
go test -tags nolibopusfile ./...
```

The tests tagged `e2e` need a local Synapse, LiveKit and lk-jwt-service. The scripts that start those and run the tests
(`tests/…/e2e.sh`) are not published yet.

## License

AGPL-3.0-or-later. meowcaller is by Rajeh Taher and contributors, under the MIT license.
