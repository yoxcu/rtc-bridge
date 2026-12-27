#!/usr/bin/env bash
# Read-only verification of a MatrixRTC (LiveKit + lk-jwt-service) deployment, from the outside in.
# Works for deploy/m0 AND for any other layout: the JWT-service and SFU URLs are taken from what the
# homeserver advertises (rtc/transports, .well-known) and what /sfu/get returns, not assumed.
# Needs: bash, curl, jq, openssl, coreutils. Best run from a machine OUTSIDE the LiveKit host's network.
#   export MATRIX_TOKEN='<access token of a normal test user>'   # Element Web: Settings > Help & About
#   export TEST_ROOM_ID='!abc:example.com'
#   SERVER_NAME=example.com HS_HOST=matrix.example.com ./m0-check.sh     # or put them in ./.env
# Optional: LIVEKIT_KEY + LIVEKIT_SECRET (enables the auto_create test), NODE_IP (ICE TCP probe target),
#           LK_SERVICE_URL (override the discovered livekit_service_url).
# Side effects: requests one OpenID token (expires in 1 h) and makes lk-jwt-service create an empty
# LiveKit room for TEST_ROOM_ID (auto-deleted after 5 min), which the check joins for ~3 s over WebSocket.
# Nothing is written to Matrix.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
for b in curl jq openssl base64 timeout mktemp; do
  command -v "$b" >/dev/null || { echo "missing '$b' (Debian/Ubuntu: sudo apt install curl jq openssl coreutils)"; exit 2; }
done
if [[ -f "$here/.env" ]]; then set -a; . "$here/.env"; set +a; fi
for v in SERVER_NAME HS_HOST; do
  [[ -n ${!v:-} ]] || { echo "$v is not set (export it or put it in $here/.env)"; exit 2; }
done
: "${MATRIX_TOKEN:?export MATRIX_TOKEN first}"
: "${TEST_ROOM_ID:?export TEST_ROOM_ID first}"
LIVEKIT_KEY=${LIVEKIT_KEY:-} LIVEKIT_SECRET=${LIVEKIT_SECRET:-} NODE_IP=${NODE_IP:-} RTC_HOST=${RTC_HOST:-}

HS="https://${HS_HOST}"
DEVICE=M0CHECK
failed=0
pass() { printf '\e[32mPASS\e[0m  %s\n' "$*"; }
fail() { printf '\e[31mFAIL\e[0m  %s\n' "$*"; failed=1; }
warn() { printf '\e[33mWARN\e[0m  %s\n' "$*"; }
info() { printf '      %s\n' "$*"; }
b64url_dec() { local s=${1//-/+}; s=${s//_//}; while (( ${#s} % 4 )); do s+='='; done; printf '%s' "$s" | base64 -d 2>/dev/null; }
b64url_enc() { base64 | tr -d '=\n' | tr '+/' '-_'; }
# get <curl args> -> sets $code and $body (code 000 = connection failed; body then holds curl's error)
get() { local r; r=$(curl -sS -m 15 -w '\n%{http_code}' "$@" 2>&1); code=${r##*$'\n'}; body=${r%$'\n'*}; }
hdrs=$(mktemp); trap 'rm -f "$hdrs"' EXIT

echo "== 1. discovery"
get -H "Authorization: Bearer $MATRIX_TOKEN" "$HS/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"
tr_url=$(jq -r '[.rtc_transports[]? | select(.type=="livekit")][0].livekit_service_url // empty' <<<"$body" 2>/dev/null)
tr_bad=$(jq -r '[.rtc_transports[]? | select(.type=="livekit" and (.livekit_service_url|not))] | length' <<<"$body" 2>/dev/null)
if [[ $code == 200 && -n $tr_url && $tr_bad == 0 ]]; then pass "rtc/transports advertises livekit_service_url $tr_url"
elif [[ $code == 404 && $body == *M_UNRECOGNIZED* ]]; then warn "rtc/transports not enabled (msc4143_enabled off): clients fall back to .well-known (Element Web only with enable_client_well_known_lookups)"
else fail "rtc/transports: HTTP $code body=$(head -c 300 <<<"$body") (an empty {} or a url-only entry breaks Element X discovery without fallback)"; fi

get -D "$hdrs" "https://${SERVER_NAME}/.well-known/matrix/client"
wk_url=$(jq -r '."org.matrix.msc4143.rtc_foci"[0].livekit_service_url // empty' <<<"$body" 2>/dev/null)
if [[ $code == 200 && -n $wk_url ]]; then pass ".well-known/matrix/client rtc_foci livekit_service_url $wk_url"
else warn ".well-known/matrix/client: HTTP $code, no org.matrix.msc4143.rtc_foci (only matters for clients that fall back to it)"; fi
n=$(grep -ci '^access-control-allow-origin:' "$hdrs")
[[ $n == 1 ]] && pass ".well-known/matrix/client has exactly one CORS header" \
  || fail ".well-known/matrix/client has $n Access-Control-Allow-Origin headers (want exactly 1; Element Web fetches it cross-origin)"
if [[ -n $tr_url && -n $wk_url && $tr_url != "$wk_url" ]]; then
  fail "rtc/transports ($tr_url) and .well-known ($wk_url) differ; clients compare livekit_service_url byte for byte"
fi
SVC=${LK_SERVICE_URL:-${tr_url:-${wk_url:-}}}
[[ -z $SVC && -n $RTC_HOST ]] && SVC="https://${RTC_HOST}/livekit/jwt"
[[ -n $SVC ]] || { fail "no livekit_service_url discovered (set LK_SERVICE_URL to test anyway)"; exit 1; }
SVC=${SVC%/}
info "testing JWT service at $SVC"

get "$HS/_matrix/client/versions"
if [[ $code != 200 ]]; then fail "/versions: HTTP $code $(head -c 200 <<<"$body")"
else for f in org.matrix.msc4140 org.matrix.msc4143; do
  v=$(jq -r --arg f "$f" '.unstable_features[$f] // false' <<<"$body" 2>/dev/null)
  if [[ $v == true ]]; then pass "/versions advertises $f"
  elif [[ $f == org.matrix.msc4140 ]]; then fail "/versions lacks $f -> set max_event_delay_duration"
  else warn "/versions lacks $f (Synapse < 1.156 does not advertise it, or msc4143_enabled is off)"; fi
done; fi

echo "== 2. OpenID path used by lk-jwt-service"
get -H "Authorization: Bearer $MATRIX_TOKEN" "$HS/_matrix/client/v3/account/whoami"
USER_ID=$(jq -r '.user_id // empty' <<<"$body" 2>/dev/null)
[[ -n $USER_ID ]] && pass "whoami: $USER_ID" || { fail "whoami failed: HTTP $code $body"; exit 1; }
uid_enc=$(jq -rn --arg u "$USER_ID" '$u|@uri')
get -X POST -H "Authorization: Bearer $MATRIX_TOKEN" -H 'Content-Type: application/json' -d '{}' \
  "$HS/_matrix/client/v3/user/$uid_enc/openid/request_token"
OPENID=$body
oid_tok=$(jq -r '.access_token // empty' <<<"$OPENID" 2>/dev/null)
oid_srv=$(jq -r '.matrix_server_name // empty' <<<"$OPENID" 2>/dev/null)
[[ -n $oid_tok && $oid_srv == "$SERVER_NAME" ]] && pass "openid token for server '$oid_srv'" \
  || fail "openid request_token: HTTP $code $OPENID (matrix_server_name must be '$SERVER_NAME')"

# Resolve the federation base exactly like lk-jwt-service (helper.rs): explicit port -> verbatim;
# else .well-known/matrix/server m.server (+:8448 if portless, redirects followed); else server_name:8448. No SRV.
if [[ $SERVER_NAME == *:* ]]; then fed="https://$SERVER_NAME"
else
  get -L --max-redirs 10 "https://${SERVER_NAME}/.well-known/matrix/server"
  ms=$(jq -r '."m.server" // empty' <<<"$body" 2>/dev/null)
  if [[ $code == 200 && -n $ms ]]; then [[ $ms == *:* ]] && fed="https://$ms" || fed="https://$ms:8448"
  else fed="https://${SERVER_NAME}:8448"; warn ".well-known/matrix/server: HTTP $code -> lk-jwt-service will use $fed"; fi
fi
info "federation base (as lk-jwt-service resolves it): $fed"
if [[ -z $oid_tok ]]; then fail "openid/userinfo skipped: no OpenID token"
else
  get "$fed/_matrix/federation/v1/openid/userinfo?access_token=$oid_tok"
  sub=$(jq -r '.sub // empty' <<<"$body" 2>/dev/null)
  if [[ $sub == "$USER_ID" ]]; then pass "federation openid/userinfo returns sub=$sub"
  elif [[ $body == *M_UNKNOWN_TOKEN* || $body == *M_MISSING_TOKEN* ]]; then fail "openid/userinfo at $fed: HTTP $code $(head -c 300 <<<"$body") (route reaches a Synapse, but it does not know this token: wrong m.server target?)"
  else fail "openid/userinfo at $fed: HTTP $code $(head -c 300 <<<"$body") (listener needs 'openid' resource + Apache ProxyPass route)"; fi
fi

echo "== 3. lk-jwt-service"
get "$SVC/healthz"; [[ $code == 200 ]] && pass "healthz" || fail "healthz: HTTP $code $body"
get -X POST "$SVC/delegate_delayed_leave"
[[ $code == 404 ]] && pass "lk-jwt delegate_delayed_leave is 404" \
  || fail "delegate_delayed_leave: HTTP $code (want 404: any other answer makes Element Call hand its leave timer to lk-jwt-service (1 h); make the reverse proxy return 404 for this path, see templates/apache-rtc.conf.in)"
get -X POST "$HS/_matrix/client/unstable/io.element.msc4195/rtc/livekit/delegate_delayed_leave"
[[ $code == 404 ]] && pass "homeserver delegate_delayed_leave is 404 (both 404 -> EC keeps its own 18 s delayed leave)" \
  || fail "homeserver .../io.element.msc4195/rtc/livekit/delegate_delayed_leave: HTTP $code (want 404; Element Call delegates if EITHER probe is non-404)"
get -X OPTIONS -D "$hdrs" -H 'Origin: https://app.element.io' -H 'Access-Control-Request-Method: POST' \
  -H 'Access-Control-Request-Headers: content-type' "$SVC/sfu/get"
n=$(grep -ci '^access-control-allow-origin:' "$hdrs")
[[ $code == 200 && $n == 1 ]] && pass "/sfu/get CORS preflight" \
  || fail "/sfu/get preflight: HTTP $code, $n Access-Control-Allow-Origin headers (want 200 and exactly 1)"

jwt=
if [[ -z $oid_tok ]]; then fail "/sfu/get skipped: no OpenID token"
else
  req=$(jq -n --arg room "$TEST_ROOM_ID" --arg dev "$DEVICE" --argjson oid "$OPENID" \
    '{room:$room, openid_token:$oid, device_id:$dev}')
  get -X POST -H 'Content-Type: application/json' -d "$req" "$SVC/sfu/get"
  jwt=$(jq -r '.jwt // empty' <<<"$body" 2>/dev/null); lkurl=$(jq -r '.url // empty' <<<"$body" 2>/dev/null)
  if [[ -n $jwt ]]; then
    pass "/sfu/get returned a token, url=$lkurl"
    [[ $lkurl == wss://* ]] || fail "url should be a wss:// URL (clients and the bot connect to it), got '$lkurl'"
    claims=$(b64url_dec "$(cut -d. -f2 <<<"$jwt")")
    want_room=$(printf '%s' "$(jq -cn --arg r "$TEST_ROOM_ID" '[$r,"m.call#ROOM"]')" | openssl dgst -sha256 -binary | base64 | tr -d '=')
    [[ $(jq -r .sub <<<"$claims") == "$USER_ID:$DEVICE" ]] && pass "identity = $USER_ID:$DEVICE" \
      || fail "identity: $(jq -r .sub <<<"$claims") (want $USER_ID:$DEVICE)"
    [[ $(jq -r .video.room <<<"$claims") == "$want_room" ]] && pass "LiveKit room = $want_room" \
      || fail "room: $(jq -r .video.room <<<"$claims") (want $want_room)"
    [[ $(jq -r .video.canPublish <<<"$claims") == true ]] && pass "canPublish (server is full-access)" \
      || fail "canPublish false -> LIVEKIT_FULL_ACCESS_HOMESERVERS must contain $SERVER_NAME"
    req2=$(jq -n --arg room "$TEST_ROOM_ID" --arg u "$USER_ID" --arg dev "$DEVICE" --argjson oid "$OPENID" \
      '{room_id:$room, slot_id:"m.call#ROOM", openid_token:$oid, member:{id:"m0check", claimed_user_id:$u, claimed_device_id:$dev}}')
    get -X POST -H 'Content-Type: application/json' -d "$req2" "$SVC/get_token"
    [[ $code == 200 && -n $(jq -r '.jwt // empty' <<<"$body" 2>/dev/null) ]] && pass "/get_token returned a token" \
      || warn "/get_token: HTTP $code $(head -c 300 <<<"$body") (Element Call falls back to /sfu/get; needed later for Matrix 2.0 mode)"
  else
    case $code in
      401) h="(lk-jwt-service could not verify the OpenID token via federation userinfo from ITS host; it caches the .well-known/matrix/server result 1 h: docker compose restart lk-jwt)";;
      500) h="(CreateRoom via LIVEKIT_URL/twirp failed: LIVEKIT_KEY/SECRET mismatch, or the LIVEKIT_URL host not reachable from the lk-jwt host (hairpin NAT?); see lk-jwt-service logs)";;
      *) h="";;
    esac
    fail "/sfu/get: HTTP $code $(head -c 400 <<<"$body") $h"
  fi
fi

echo "== 4. livekit-server via the reverse proxy"
SFU_HTTP=${lkurl:-}; SFU_HTTP=${SFU_HTTP/#wss:/https:}; SFU_HTTP=${SFU_HTTP/#ws:/http:}; SFU_HTTP=${SFU_HTTP%/}
[[ -z $SFU_HTTP && -n $RTC_HOST ]] && SFU_HTTP="https://${RTC_HOST}/livekit/sfu"
if [[ -z $SFU_HTTP ]]; then fail "no SFU URL (no /sfu/get response and no RTC_HOST); skipping LiveKit probes"
else
info "testing SFU at $SFU_HTTP"
get "$SFU_HTTP/"; [[ $code == 200 ]] && pass "LiveKit root: $body" || fail "LiveKit root: HTTP $code $body"
if [[ -n $jwt ]]; then
  get -H "Authorization: Bearer $jwt" "$SFU_HTTP/rtc/validate"
  [[ $code == 200 ]] && pass "rtc/validate with lk-jwt token: $body (room exists on this SFU)" \
    || fail "rtc/validate: HTTP $code $body (404 = this livekit-server does not know the room: lk-jwt-service is not full-access for $SERVER_NAME (see canPublish), or its CreateRoom reached a different livekit-server, or livekit restarted)"
  ws=$(curl -sS -m 3 --http1.1 -o /dev/null -w '%{http_code}' -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
    -H 'Sec-WebSocket-Version: 13' -H "Sec-WebSocket-Key: $(openssl rand -base64 16)" "$SFU_HTTP/rtc?access_token=$jwt" 2>/dev/null)
  [[ $ws == 101 ]] && pass "WebSocket upgrade via the reverse proxy (101)" \
    || fail "WebSocket /rtc: HTTP $ws (want 101; 404 = proxy does not forward Upgrade (Apache: upgrade=websocket, needs >= 2.4.47))"
fi
if [[ -n $LIVEKIT_KEY && -n $LIVEKIT_SECRET ]]; then
  # Self-signed token for a room nobody created: must be refused because auto_create is false.
  now=$(date +%s)
  hdr=$(printf '{"alg":"HS256","typ":"JWT"}' | b64url_enc)
  pl=$(jq -cn --arg iss "$LIVEKIT_KEY" --argjson n "$now" '{iss:$iss,sub:"m0check",nbf:($n-300),exp:($n+300),video:{roomJoin:true,room:("m0check-absent-\($n)")}}' | b64url_enc)
  sig=$(printf '%s.%s' "$hdr" "$pl" | openssl dgst -sha256 -hmac "$LIVEKIT_SECRET" -binary | b64url_enc)
  get -H "Authorization: Bearer $hdr.$pl.$sig" "$SFU_HTTP/rtc/validate"
  [[ $code == 404 ]] && pass "auto_create is off (unknown room -> 404)" \
    || fail "unknown room: HTTP $code $body (want 404; 401 = LIVEKIT_KEY/SECRET mismatch or this machine's clock is off by minutes (compare date -u), 200 = room.auto_create is on: anyone with any token can create rooms)"
else
  warn "auto_create not tested (set LIVEKIT_KEY and LIVEKIT_SECRET to test that room.auto_create is false)"
fi
fi

echo "== 5. ICE ports (TCP only; UDP can only be proven by a real call)"
ice=${NODE_IP%%,*}
if [[ -z $ice && -n ${SFU_HTTP:-} ]]; then h=${SFU_HTTP#https://}; h=${h%%/*}; h=${h%%:*}; ice=$(getent ahostsv4 "$h" 2>/dev/null | awk 'NR==1{print $1}'); fi
if [[ -z $ice ]]; then warn "no NODE_IP and could not resolve the SFU host: skipping the 7881 probe"
else
  if ip -o addr show 2>/dev/null | awk '{print $4}' | cut -d/ -f1 | grep -qxF "$ice"; then
    warn "$ice is an address of THIS machine: the 7881 probe cannot see firewalls; rerun from another network (e.g. phone hotspot)"
  fi
  if timeout 5 bash -c "exec 3<>/dev/tcp/$ice/7881" 2>/dev/null; then pass "tcp $ice:7881 open (assumes rtc.tcp_port 7881)"
  else fail "tcp $ice:7881 not reachable from here (ICE/TCP fallback; ignore if your rtc.tcp_port differs)"; fi
fi

echo; (( failed )) && echo "Some checks FAILED - paste this output back." || echo "All checks passed."
exit $failed
