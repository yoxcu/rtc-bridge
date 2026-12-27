# Milestone 0: MatrixRTC backend (no bridge yet)

Goal: Element X and Element Web (Element Call) can hold a call in an unencrypted room on your Synapse,
via your own LiveKit SFU. The bridge is not involved yet. Legacy 1:1 calls via coturn keep working.

```
 Element X / Element Web ──HTTPS──▶ Synapse   GET /_matrix/client/unstable/org.matrix.msc4143/rtc/transports
        │                                     POST /user/{u}/openid/request_token
        ├──HTTPS──▶ Apache https://RTC_HOST/livekit/jwt/sfu/get ─▶ lk-jwt-service :LK_JWT_PORT
        │                                                           │ GET https://<fed>/_matrix/federation/v1/openid/userinfo
        │                                                           │ POST https://RTC_HOST/livekit/sfu/twirp/…CreateRoom
        ├──WSS───▶ Apache https://RTC_HOST/livekit/sfu/rtc ────────▶ livekit-server :7880 (loopback)
        └──ICE───▶ NODE_IP:7882/udp (or 7881/tcp) ─────────────────▶ livekit-server (direct, not via Apache)
```

## Files

| File | What |
|---|---|
| `.env.example` | the only place you put names, IPs and the secret |
| `docker-compose.yml` | `livekit/livekit-server:v1.13.10` + `ghcr.io/element-hq/lk-jwt-service:0.9.0`, host networking |
| `livekit.yaml` | SFU config (UDP mux 7882, TCP 7881, `auto_create: false`, no built-in TURN) |
| `templates/*.in` → `./render.sh` → `out/` | Apache vhost, Apache additions to existing vhosts, Synapse additions, `.well-known/matrix/{client,server}` |
| `m0-check.sh` | read-only end-to-end probe of everything below except UDP media. Layout-agnostic: it discovers the JWT-service and SFU URLs from your server, so it also checks a MatrixRTC setup you built yourself |
| `m0-facts.sh` | read-only survey of your server (versions, Synapse keys, Apache vhosts, federation, NAT) before deploying |

## Before you start, tell me

Run the read-only `./m0-facts.sh 2>&1 | tee m0-facts.txt` on the server (after filling `.env`) and paste the
output; it covers 1-4 below.

1. Synapse version: on the Synapse host run `curl -s http://127.0.0.1:8008/_synapse/admin/v1/server_version`
   (no token needed), or give the package version. The config differs below 1.156 / 1.163 / 1.164 (see the
   comments in `synapse-additions.yaml`).
2. Whether `/_matrix/federation/` is already exposed and how (`:8448`, SRV, or `.well-known/matrix/server`).
3. Whether this host (and later the bridge) is behind NAT, and whether the router does hairpin NAT. From this
   host, `curl -sI https://<RTC_HOST>/` should reach your own Apache.
4. Your Apache version (`apache2ctl -v`). The vhost needs ≥ 2.4.47 for `upgrade=websocket`.

## Deploy

Checks (no changes):
```sh
[ -e .env ] || cp .env.example .env; $EDITOR .env
./render.sh
docker compose config >/dev/null && echo compose-ok
( . ./.env; ss -lntup | grep -E ":(7880|7881|7882|${LK_JWT_PORT})\b" ) || echo ports-free
apache2ctl -v
apache2ctl -M 2>/dev/null | grep -E 'ssl|headers|proxy_module|proxy_http|alias'
```
Get a certificate for `RTC_HOST` using the same certbot method as your other vhosts, e.g.
`sudo certbot certonly --apache -d RTC_HOST`, then check `sudo certbot renew --dry-run --cert-name RTC_HOST`.

Merge by hand:
- `out/apache-rtc.conf`: the new vhost. Copy it to `/etc/apache2/sites-available/matrix-rtc.conf`.
- `out/apache-existing-hosts.conf`: the .well-known and OpenID routes, to paste into your existing vhosts.
  Read the comments on `/.well-known/matrix/server` first if you federate via SRV.
- `out/well-known-client.json` and `out/well-known-server.json`: copy to `/etc/apache2/well-known/`, or merge
  into wherever your `.well-known/matrix/*` already lives.
- `out/synapse-additions.yaml`: merge into homeserver.yaml.

Firewall: open **7881/tcp** and **7882/udp** to the internet, for IPv4 *and* IPv6 (LiveKit advertises the
host's global IPv6 as-is). Port 7880 and `LK_JWT_PORT` stay on loopback.

Validate the merged configs (no changes). Adapt the Synapse paths to your install; the ones shown are
the Debian package's. With Docker, use `docker exec <synapse> python -m synapse.config -c /data/homeserver.yaml`:
```sh
sudo -u matrix-synapse /opt/venvs/matrix-synapse/bin/python -m synapse.config -c /etc/matrix-synapse/homeserver.yaml -c /etc/matrix-synapse/conf.d/
```
`apache2ctl configtest` only reads enabled sites and fails with "Invalid command 'Header'" while mod_headers
is off, so enable first. These only change symlinks; nothing goes live before the reload further down:
```sh
sudo a2enmod ssl headers proxy proxy_http alias
```
```sh
sudo a2ensite matrix-rtc
```
```sh
sudo apache2ctl configtest
```
If configtest fails, fix it before going on, or undo with `sudo a2dissite matrix-rtc` (and `sudo a2dismod headers`
if you just enabled it). Otherwise Apache will not start at the next boot.

Irreversible / restarts (each on its own line):
```sh
docker compose up -d
```
```sh
sudo apache2ctl configtest && sudo systemctl reload apache2
```
```sh
sudo systemctl restart matrix-synapse
```
If you fixed `.well-known/matrix/server` **after** lk-jwt-service had already started, restart it. It caches the
lookup result for 1 h, failures included:
```sh
docker compose restart lk-jwt
```

## Verify: automated (run first)

Run this from a machine **outside** the LiveKit host's network (laptop on a phone hotspot is ideal); copy
`.env` along.
```sh
export MATRIX_TOKEN='<access token of a normal test user>'
export TEST_ROOM_ID='!xxxx:your.server'
./m0-check.sh
```
On the server:
```sh
docker compose logs --since 10m lk-jwt livekit | tail -50
docker compose logs livekit | grep -m1 nodeIP
```
Every line should be PASS. On Synapse < 1.156, one WARN about `org.matrix.msc4143` is fine; a WARN on
`/get_token` is not a blocker for M0.

## Verify: manual checklist with Element X (no bridge)

After the restarts, reload Element Web (Ctrl+Shift+R). Then fully close Element X and reopen it
(Android: Settings → Apps → Element X → **Force stop**; iOS: swipe it away). Element X caches the transport
discovery result for up to 24 h.

Setup: users **A** (Element Web) and **B** (Element X, phone on **mobile data**, not Wi-Fi, so the path from
outside is exercised). A creates a new **private room with encryption OFF** and invites B. Do not use an existing DM.

| # | Do | Expect | Send me |
|---|---|---|---|
| 1 | A opens the room in Element Web and clicks the call button | a menu offering **Element Call** and **Legacy Call** (2-member rooms always offer Legacy). Pick Element Call. If no menu appears and a call starts at once, or the menu has no Element Call, discovery failed: hang up and send me `m0-check.sh` output | — |
| 2 | A starts the call, then run the two log commands below the table | lk-jwt: one line "Handler: generated Legacy SFU access token" with matrix_id=@a:…, claimed_device_id=<A's device>, access=full, matrix_room=!<room id>, lk_id=@a:…:<device>, room=<hash>. livekit: "starting RTC session", then "participant active" with "participant": "@a:…:<device>". The LiveKit room name is that hash, not the !roomId | the lines |
| 3 | B opens the room in Element X | an ongoing call and a **Join** button. B's phone shows an ordinary "Incoming call" notification and **no** ringing screen. That is expected: the room is not a DM, so Element Call sends notification_type "notification" | did a notification arrive? |
| 4 | B joins; talk for ≥ 30 s | two-way audio, both tiles visible | — |
| 5 | Element Web: `/devtools` → Explore room state → `org.matrix.msc3401.call.member` | two state keys `_@a:…_DEVICE_m.call` and `_@b:…_DEVICE_m.call` | **both contents as JSON** (I check them against the bot's planned event) |
| 6 | during the call, run the livekit command below the table again | B's "participant active" line has "connectionType": "udp" ("tcp" means it fell back to 7881/tcp); its publisherCandidates/subscriberCandidates entries mark the chosen candidates with [selected:N] | B's "participant active" line |
| 7 | B hangs up normally | B's tile disappears at once; B's member state becomes `{}` | — |
| 8 | B rejoins, then kills Element X: Android Settings → Apps → Element X → **Force stop** (or switch airplane mode ON and leave it on for 60 s) | 14–18 s after the kill (plus sync delay) B's tile disappears for A and B's state becomes `{}` | seconds until it disappeared |
| 9 | First, A in Element Web: Room settings → Roles & Permissions → "Notify everyone" = Default (or make B Moderator). Then B starts a call from Element X while A is not in the call | A's Element Web shows a "Group call started" toast with **no looping ringtone**, because a non-DM room gets notification_type "notification". A single normal notification sound or desktop popup may appear. Without the permission change, expect no toast or sound, only the call indicator and Join in the header | toast yes/no, and whether you changed the permission |
| 10 | Legacy call: A (Element Web) calls a user on **Element Web/Desktop** (e.g. B logged in in a second browser profile) in a 2-person DM, picking "Legacy Call" from the menu | rings and connects (via coturn when no direct path exists) | yes/no |
| 11 | Ring path: end all calls. A types `/converttodm` in the test room (this changes only A's m.direct), waits 2 s, then starts an Element Call. B's phone is locked | within about 5 s Element X shows the full-screen incoming call (Android) or CallKit (iOS), and A's call shows that it is waiting for pickup. Afterwards A types `/converttoroom` | did it ring? |

```sh
docker compose logs lk-jwt | grep 'generated Legacy SFU access token'
docker compose logs livekit | grep -e 'starting RTC session' -e 'participant active' -e 'participant closing'
```
("new participant joined" is logged at debug level and will not appear. `subscriberCandidates` can be null for
single-peer-connection clients; look at `connectionType` and `publisherCandidates`. lk-jwt-service 0.9.0 logs
"Using application service configuration from LIVEKIT_AS_TOKEN and LIVEKIT_HS_TOKEN" even in standalone mode:
ignore it.)

Element X cannot take legacy calls (it shows "Unsupported call"), so do not test step 10 with Element X.

If step 8 takes about 1 h, Element Call is delegating its leave timer. Both of these must print 404:
```sh
curl -s -o /dev/null -w '%{http_code}\n' -X POST https://RTC_HOST/livekit/jwt/delegate_delayed_leave
curl -s -o /dev/null -w '%{http_code}\n' -X POST https://HS_HOST/_matrix/client/unstable/io.element.msc4195/rtc/livekit/delegate_delayed_leave
```
If B stays for hours (4 h expiry), delayed events are off (`max_event_delay_duration`).
