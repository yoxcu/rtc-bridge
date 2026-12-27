#!/usr/bin/env bash
# Read-only: collects what I need to know about your server before you deploy M0. Changes nothing.
# Run ON the server (where Apache + Synapse run), from deploy/m0 after filling .env, and paste the output back.
#   ./m0-facts.sh 2>&1 | tee m0-facts.txt
# Prints only specific, non-secret config keys (no registration/macaroon/form secrets, no keys).
# Override paths if needed: SYNAPSE_CONFIG=/path/homeserver.yaml SYNAPSE_CONFD=/path/conf.d TURN_CONF=/etc/turnserver.conf
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
[[ -f "$here/.env" ]] && { set -a; . "$here/.env"; set +a; }
SERVER_NAME=${SERVER_NAME:-} HS_HOST=${HS_HOST:-} RTC_HOST=${RTC_HOST:-} NODE_IP=${NODE_IP:-}
[[ -n $SERVER_NAME && -n $HS_HOST ]] || { echo "fill SERVER_NAME and HS_HOST in $here/.env first"; exit 2; }
SYNAPSE_CONFIG=${SYNAPSE_CONFIG:-/etc/matrix-synapse/homeserver.yaml}
SYNAPSE_CONFD=${SYNAPSE_CONFD:-/etc/matrix-synapse/conf.d}
TURN_CONF=${TURN_CONF:-/etc/turnserver.conf}
sec() { printf '\n===== %s\n' "$*"; }
run() { printf '$ %s\n' "$*"; bash -c "$*" 2>&1 | sed 's/^/  /'; }
# read a root-only file: try directly, then sudo (may prompt for your password; read-only)
rd() { cat "$1" 2>/dev/null || sudo cat "$1" 2>/dev/null; }

sec "1. host"
run "uname -sr; . /etc/os-release && echo \$PRETTY_NAME"
run "ip -4 -o addr show scope global | awk '{print \$2, \$4}'"
run "ip -6 -o addr show scope global | awk '{print \$2, \$4}'"
run "curl -s -4 -m 5 https://ifconfig.me; echo"
echo "  (.env NODE_IP=$NODE_IP)  -> if the public IP above is not on an interface, this host is behind NAT"
run "docker --version; docker compose version"

sec "2. Synapse"
run "ps -eo user,args | grep -E '[s]ynapse.app.homeserver|[s]ynctl' | head -3"
for port in 8008 8448; do run "curl -s -m 3 http://127.0.0.1:$port/_synapse/admin/v1/server_version; echo"; done
cfgs=("$SYNAPSE_CONFIG"); for f in "$SYNAPSE_CONFD"/*.yaml; do [[ -e $f ]] && cfgs+=("$f"); done
keys='server_name|public_baseurl|serve_server_wellknown|federation_domain_whitelist|max_event_delay_duration|matrix_rtc|experimental_features|rc_message|rc_delayed_event_mgmt|extra_well_known_client_content|turn_uris'
for f in "${cfgs[@]}"; do
  echo "  --- $f"
  c=$(rd "$f") || { echo "  (cannot read)"; continue; }
  # whitelisted top-level keys with their indented children; listeners block in full (no secrets in it)
  awk -v re="^($keys|listeners):" '
    /^[^ #]/ { show = ($0 ~ re) }
    show && !/secret|password|key:/ && !/^[[:space:]]*(#|$)/ { print "  " $0 }' <<<"$c"
done

sec "3. Apache"
run "apache2ctl -v"
run "apache2ctl -S 2>&1 | grep -vE '^(ServerRoot|Main |Mutex|PidFile|Define|User|Group)'"
run "apache2ctl -M 2>/dev/null | grep -E 'ssl|headers|proxy|alias|http2|rewrite'"
run "grep -rhiE '^\s*(Protocols|H2WebSockets|Timeout)\b' /etc/apache2/apache2.conf /etc/apache2/mods-enabled/ /etc/apache2/conf-enabled/ 2>/dev/null"
echo "  --- matrix-relevant directives in enabled sites"
for f in /etc/apache2/sites-enabled/*; do
  echo "  # $f"
  grep -niE '<VirtualHost|ServerName|ServerAlias|ProxyPass|Alias|well-known|Access-Control|<Location|AllowEncodedSlashes|DocumentRoot|Redirect|RewriteRule' "$f" 2>/dev/null | sed 's/^/    /'
done
run "ls -l /etc/letsencrypt/live/ 2>/dev/null || sudo ls -l /etc/letsencrypt/live/"

sec "4. discovery and federation as the outside world sees it"
run "curl -s -m 5 -w '  [HTTP %{http_code}]' https://$SERVER_NAME/.well-known/matrix/client; echo"
run "curl -s -m 5 -w '  [HTTP %{http_code}]' https://$SERVER_NAME/.well-known/matrix/server; echo"
run "curl -s -m 5 -w '  [HTTP %{http_code}]' https://$SERVER_NAME:8448/_matrix/federation/v1/version; echo"
run "curl -s -m 5 -w '  [HTTP %{http_code}]' https://$HS_HOST/_matrix/federation/v1/version; echo"
run "curl -s -m 5 -w '  [HTTP %{http_code}]' 'https://$HS_HOST/_matrix/federation/v1/openid/userinfo?access_token=x'; echo"
run "dig +short SRV _matrix-fed._tcp.$SERVER_NAME; dig +short SRV _matrix._tcp.$SERVER_NAME"
[[ -n $RTC_HOST ]] && run "dig +short A $RTC_HOST; dig +short AAAA $RTC_HOST"
echo "  (hairpin: can this host reach itself via its public names?)"
run "curl -s -m 5 -o /dev/null -w '%{http_code} via %{remote_ip}\n' https://$HS_HOST/_matrix/client/versions"

sec "5. ports, firewall, coturn"
run "ss -lntup 2>/dev/null | grep -E ':(443|7880|7881|7882|8080|8448|3478|5349)\b' | awk '{print \$1, \$5, \$7}'"
run "sudo -n ufw status 2>/dev/null || echo 'ufw: not available without password (run: sudo ufw status)'"
run "sudo -n nft list ruleset 2>/dev/null | grep -cE 'dport' || echo 'nft: needs sudo'"
c=$(rd "$TURN_CONF") && grep -E '^\s*(listening-port|tls-listening-port|min-port|max-port|denied-peer-ip|no-loopback-peers|external-ip)' <<<"$c" | sed 's/^/  /' \
  || echo "  (no $TURN_CONF readable)"

echo; echo "done - paste everything above"
