#!/usr/bin/env bash
# Fill templates/*.in from .env into out/. Writes only inside ./out; touches nothing else.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
[[ -f "$here/.env" ]] || { echo "missing $here/.env (copy .env.example)"; exit 1; }
set -a; . "$here/.env"; set +a

APACHE_TLS_PORT=${APACHE_TLS_PORT:-443}
vars=(SERVER_NAME HS_HOST SYNAPSE_UPSTREAM RTC_HOST NODE_IP LK_JWT_PORT APACHE_TLS_PORT)
for v in "${vars[@]}" LIVEKIT_KEY LIVEKIT_SECRET; do [[ -n "${!v:-}" ]] || { echo "$v is empty in .env"; exit 1; }; done
for v in SERVER_NAME HS_HOST RTC_HOST NODE_IP; do
  [[ ${!v} != *://* && ${!v} != */* ]] || { echo "$v must be a bare host name, got '${!v}'"; exit 1; }
done
[[ $NODE_IP =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}(,[0-9A-Fa-f:]+)?$ ]] \
  || { echo "NODE_IP must be an IPv4 (optionally ',<IPv6>'); livekit ignores invalid values silently"; exit 1; }
[[ "$LIVEKIT_SECRET" != CHANGE_ME* ]] || { echo "set LIVEKIT_SECRET (openssl rand -hex 32)"; exit 1; }
[[ $LIVEKIT_KEY =~ ^[A-Za-z0-9_]+$ && $LIVEKIT_SECRET =~ ^[A-Za-z0-9]{32,}$ ]] \
  || { echo "LIVEKIT_KEY must be [A-Za-z0-9_]+, LIVEKIT_SECRET >= 32 letters/digits (openssl rand -hex 32)"; exit 1; }
# A path here would be prepended to the userinfo path in the ProxyPass target.
SYNAPSE_UPSTREAM=${SYNAPSE_UPSTREAM%/}
[[ $SYNAPSE_UPSTREAM == *unix:* || ! $SYNAPSE_UPSTREAM =~ ^https?://[^/]+/ ]] \
  || { echo "SYNAPSE_UPSTREAM must be scheme://host:port with no path"; exit 1; }

# m.server needs host:port; HS_HOST normally has no port (its vhost is *:443).
HS_FED=$HS_HOST; [[ $HS_HOST == *:* ]] || HS_FED+=":443"
vars+=(HS_FED)

mkdir -p "$here/out"
for t in "$here"/templates/*.in; do
  out="$here/out/$(basename "${t%.in}")"
  expr=()
  for v in "${vars[@]}"; do
    val=$(printf '%s' "${!v}" | sed 's/[|&\\]/\\&/g')
    expr+=(-e "s|@${v}@|${val}|g")
  done
  sed "${expr[@]}" "$t" > "$out"
  if grep -q '@[A-Z_]*@' "$out"; then echo "unfilled placeholder in $out"; exit 1; fi
  echo "wrote $out"
done
