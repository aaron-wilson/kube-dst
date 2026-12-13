#!/usr/bin/env bash
# Runs the conformance spec against a throwaway single-node Kubernetes (k3s) in
# a local Docker container. Needs only Docker: kubectl runs inside the
# container, and its proxy is published on 127.0.0.1 only.
#
#   scripts/conformance-docker.sh [--dry-run] up|test|down|all
#
#   up    start the cluster and its API proxy (idempotent)
#   test  run the conformance checks against it
#   down  remove the container
#   all   up, test, then down even if the tests fail
#
# Environment: K3S_IMAGE (default rancher/k3s:latest; pin a tag for repeatable
# runs), CONFORMANCE_PORT (default 8001).
set -euo pipefail

NAME="kube-dst-conformance"
IMAGE="${K3S_IMAGE:-rancher/k3s:latest}"
PORT="${CONFORMANCE_PORT:-8001}"
DRY_RUN=0

usage() {
  sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
}

run() {
  if [[ "$DRY_RUN" == 1 ]]; then
    printf '+ %s\n' "$*"
  else
    "$@"
  fi
}

running() {
  [[ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null || true)" == "true" ]]
}

up() {
  if [[ "$DRY_RUN" == 0 ]] && running; then
    echo "$NAME is already running"
  else
    run docker rm -f "$NAME" 2>/dev/null || true
    # The smallest useful k3s: no ingress, load balancer, metrics or storage add-ons.
    run docker run -d --name "$NAME" --privileged \
      -p "127.0.0.1:${PORT}:${PORT}" \
      "$IMAGE" server \
      --disable traefik --disable servicelb --disable metrics-server --disable local-storage
  fi
  echo "waiting for the API server"
  if [[ "$DRY_RUN" == 0 ]]; then
    for _ in $(seq 1 60); do
      if docker exec "$NAME" kubectl get --raw /readyz >/dev/null 2>&1; then
        break
      fi
      sleep 2
    done
    docker exec "$NAME" kubectl get --raw /readyz >/dev/null
  fi
  # Inside the container the proxy must listen on all interfaces so the
  # published port reaches it; the host side is bound to 127.0.0.1 above.
  run docker exec -d "$NAME" kubectl proxy --address=0.0.0.0 --port="$PORT" --accept-hosts='.*'
  echo "API proxy on http://127.0.0.1:${PORT}"
}

conformance() {
  run env KUBE_DST_CONFORMANCE="http://127.0.0.1:${PORT}" \
    cargo test -p kube-dst --test real_cluster -- --ignored
}

down() {
  run docker rm -f "$NAME"
}

[[ "${1:-}" == "--dry-run" ]] && { DRY_RUN=1; shift; }
case "${1:-}" in
  up) up ;;
  test) conformance ;;
  down) down ;;
  all)
    up
    status=0
    conformance || status=$?
    down
    exit "$status"
    ;;
  *) usage ;;
esac
