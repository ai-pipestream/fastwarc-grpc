#!/usr/bin/env bash
# Boots an image under the hardened run flags, waits for the server to
# answer, and runs scripts/smoke.sh against it. Used by CI.
#
#   scripts/ci-smoke.sh IMAGE
#
# The server container has no chosen name: it is addressed by the ID
# Docker assigns it. It publishes no host port, and every gRPC call runs
# inside its network namespace (scripts/grpcurl-in-netns.sh). So the check
# does not depend on which network the caller is on, two jobs sharing one
# Docker daemon cannot collide on a container name or a host port (nor
# remove each other's server), and the container is removed on exit
# whatever the outcome.
#
# Readiness is a gRPC round trip: server reflection listing
# fastwarc.v1.WarcService, polled once a second up to READY_TIMEOUT_S
# (default 60). (The server registers grpc.health.v1.Health but leaves it
# out of reflection, so grpcurl cannot call it without that proto.) If the
# container exits or the deadline passes first, the script fails and prints
# the server log.
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
[ $# -eq 1 ] || {
  echo "usage: $0 IMAGE" >&2
  exit 64
}
image=$1
port=50060
ready_timeout_s="${READY_TIMEOUT_S:-60}"
container=""

cleanup() {
  [ -n "$container" ] || return 0
  echo "== server log"
  docker logs "$container" 2>&1 || true
  docker rm -f "$container" >/dev/null 2>&1 || true
}
trap cleanup EXIT

container="$(docker run -d --read-only --cap-drop ALL \
  --security-opt no-new-privileges "$image")"
export GRPCURL_NETNS="$container"

echo "== waiting up to ${ready_timeout_s}s for reflection to list fastwarc.v1.WarcService"
deadline=$((SECONDS + ready_timeout_s))
until answer="$("$root/scripts/grpcurl-in-netns.sh" -plaintext -max-time 2 \
    "localhost:$port" list 2>&1)" &&
    grep -qx 'fastwarc.v1.WarcService' <<<"$answer"; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$container")" != "true" ]; then
    echo "the server container exited before it answered" >&2
    exit 1
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "the server did not answer within ${ready_timeout_s}s; last answer:" >&2
    echo "$answer" >&2
    exit 1
  fi
  sleep 1
done
echo "$answer"

echo "== smoke"
"$root/scripts/smoke.sh" "localhost:$port"
