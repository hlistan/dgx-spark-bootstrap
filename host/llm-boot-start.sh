#!/bin/sh
# Keep spark-llm reachable on SPARK_HOST:8000. Run from the crontab (analysis/crontab, `make schedule`):
#   @reboot      llm-boot-start.sh          wait up to 10 min for the LAN IP and Docker, then check once
#   */2 * * * *  llm-boot-start.sh --watch  check only if the IP and Docker are already up; silent when healthy
#
# spark-llm publishes 8000 on the LAN IP only (S6). Seen failure forms (host/README.md "Boot race"):
#   2026-11-17  Docker starts before DHCP: the start fails with "cannot assign requested address", no retry.
#   2026-11-27  The start succeeds but the container has no network endpoint, so 8000 is never published.
#   2026-12-16  A plain `docker start` after the first form gave the second form; the endpoint stayed down 20 h.
# A link drop (EEE re-applied, cable, switch) can also leave a running container without its port.
# Only `docker compose up -d --force-recreate llm` fixes every form, so that is the one repair used, and its
# result is checked. A deliberate `docker stop` (exited without an error) or `compose down` is left alone.
set -u
WATCH=false
if [ "${1:-}" = --watch ]; then WATCH=true; shift; fi
DIR=$(cd "$(dirname "$0")/.." && pwd)
# The IP is SPARK_HOST from the deployed inventory.env, or the first argument.
IP="${1:-$(sed -n 's/^SPARK_HOST=//p' "$DIR/inventory.env" 2>/dev/null | tail -1)}"
: "${IP:?SPARK_HOST not found in inventory.env}"
NAME=spark-llm
STATE="$HOME/spark-reports/llm-recreate.log" # one line per recreate, for the rate limit
MAX_PER_HOUR=3

log() { echo "$(date -Is) $NAME: $*"; }
ready() { ip -4 -o addr show | grep -qF " $IP/" && docker info >/dev/null 2>&1; }
has_port() { [ -n "$(docker port "$NAME" 8000 2>/dev/null)" ]; }

# One run at a time: the @reboot run can still be waiting when the first --watch run starts.
exec 9>"${TMPDIR:-/tmp}/spark-llm-watch.$(id -u).lock"
flock -n 9 || exit 0

if $WATCH; then
  ready || exit 0
else
  i=0
  until ready; do
    i=$((i + 1))
    [ "$i" -ge 120 ] && { log "LAN IP $IP or Docker not up after 10 min; leaving it to --watch"; exit 0; }
    sleep 5
  done
  sleep 10 # a just-assigned address can still be settling; a bind right now produced the 2026-12-16 failure
fi

running=$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null) || exit 0 # not created: nothing to keep up
err=$(docker inspect -f '{{.State.Error}}' "$NAME")
if [ "$running" = false ] && [ -n "$err" ]; then
  why="failed to start ($err)"
elif [ "$running" = true ] && ! has_port; then
  why="running without its $IP:8000 port"
else
  exit 0
fi

# Rate limit, so a fault the recreate can't fix doesn't restart the model every 2 min (a load takes minutes).
now=$(date +%s)
recent=$(awk -v t=$((now - 3600)) '$1 > t' "$STATE" 2>/dev/null | wc -l)
if [ "$recent" -ge "$MAX_PER_HOUR" ]; then
  $WATCH || log "$why; $recent recreates in the last hour, not retrying (InferenceEndpointDown stays firing)"
  exit 0
fi
echo "$now" >>"$STATE"
tail -n 50 "$STATE" >"$STATE.tmp" && mv "$STATE.tmp" "$STATE"

log "$why; recreating"
(cd "$DIR/inference" && docker compose up -d --force-recreate llm) || { log "recreate failed"; exit 1; }
# The port is published at container start, long before the model is loaded, so it can be checked right away.
i=0
until has_port; do
  i=$((i + 1))
  [ "$i" -ge 6 ] && { log "still no $IP:8000 port after recreate; the next --watch run retries"; exit 1; }
  sleep 5
done
log "recreated, $(docker port "$NAME" 8000 | head -1) published"
