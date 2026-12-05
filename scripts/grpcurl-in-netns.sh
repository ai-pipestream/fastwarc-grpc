#!/usr/bin/env bash
# Runs grpcurl inside the network namespace of a running container, so
# localhost:<port> reaches the server in that container no matter which
# network the caller is on (a GitHub VM, a Forgejo job container on its own
# per-job network, or a job container on the host network).
#
#   GRPCURL_NETNS=<container ID or name> scripts/grpcurl-in-netns.sh [grpcurl args...]
#
# The probe is a throwaway container created from the server's own image
# with the local grpcurl binary copied in, so no extra image is pulled and
# the image needs no shell. This repo's proto/ is copied to the same
# absolute path, so `-import-path "$root/proto"` resolves unchanged. stdin
# is forwarded, so `-d @` works.
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
server="${GRPCURL_NETNS:?set GRPCURL_NETNS to the ID or name of the server container}"
grpcurl_bin="$(command -v grpcurl)" || {
  echo "grpcurl is not on PATH" >&2
  exit 1
}
image="$(docker inspect -f '{{.Image}}' "$server")"

probe="$(docker create -i --network "container:$server" \
  --cap-drop ALL --security-opt no-new-privileges \
  --entrypoint /usr/local/bin/grpcurl "$image" "$@")"
trap 'docker rm -f "$probe" >/dev/null 2>&1 || true' EXIT

docker cp -q "$grpcurl_bin" "$probe:/usr/local/bin/grpcurl"
tar -C / -cf - "${root#/}/proto" | docker cp -q - "$probe:/"
docker start -ai "$probe"
