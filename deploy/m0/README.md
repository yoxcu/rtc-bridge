# Example: LiveKit and lk-jwt-service for an existing Synapse

The bridge and Element Call need a LiveKit server and lk-jwt-service next to your homeserver. This example runs both
with Docker Compose behind Apache. With another proxy, use the templates as a reference for the routes.

```
client ── HTTPS ──▶ https://RTC_HOST/livekit/jwt/ ──▶ lk-jwt-service (127.0.0.1:8080)
client ── WSS ────▶ https://RTC_HOST/livekit/sfu/ ──▶ LiveKit signalling (127.0.0.1:7880)
client ── media ──▶ NODE_IP, 7882/udp or 7881/tcp ──▶ LiveKit, not through Apache
```

## Prerequisites

- Synapse 1.140 or newer (`synapse-additions.yaml` names the options that depend on the version)
- Apache 2.4.47 or newer with `ssl`, `headers`, `proxy`, `proxy_http` and `alias`
- Docker with Compose
- a DNS name for `RTC_HOST` and a certificate for it (the template expects certbot's paths)
- 7881/tcp and 7882/udp open to the internet, for IPv4 and IPv6. Ports 7880 and 8080 stay on loopback.

## Setup

1. `cp .env.example .env`, fill it in, then run `./render.sh`. It writes the files below to `out/` and changes nothing
   else.
2. Merge them into your configuration; the comments in each file say where and when to skip a part.

   | File | Goes to |
   |---|---|
   | `apache-rtc.conf` | a new Apache site for `RTC_HOST` |
   | `apache-existing-hosts.conf` | your existing vhosts: `.well-known` and the OpenID route |
   | `well-known-client.json`, `well-known-server.json` | `/etc/apache2/well-known/`, or your existing `.well-known` files |
   | `synapse-additions.yaml` | `homeserver.yaml` |

3. Run `sudo apache2ctl configtest`, then reload Apache and restart Synapse.
4. Run `docker compose up -d`. lk-jwt-service caches `.well-known/matrix/server` for an hour, so restart it
   (`docker compose restart lk-jwt`) if you change that file later.

If the host is behind NAT, see the comments in `docker-compose.yml` and `livekit.yaml`.

## Check

`check.sh` tests discovery, the OpenID route, tokens, LiveKit signalling and port 7881. It takes the URLs from what the
homeserver advertises, so it also works for other setups. Run it from outside the server's network, with `.env` next to
it. The room ID only names the LiveKit room it opens; nothing is written to Matrix:

```sh
export MATRIX_TOKEN='<access token of a test user>'
export TEST_ROOM_ID='!room:example.com'
./check.sh
```

It cannot test UDP. For that, hold a call between Element Web and Element X on mobile data in an unencrypted room;
`docker compose logs livekit | grep 'participant active'` should show `"connectionType": "udp"`.
