#!/usr/bin/env bash
# Runs sync_api.sh or check_api.sh in Docker with the canonical schema of a
# neighbouring servicelib checkout, when there is one.
set -euo pipefail

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
source "$root/scripts/dependency-proxy-env.sh"
docker build \
    --add-host "host.docker.internal:host-gateway" \
    --build-arg "DEPENDENCY_DOCKER_REGISTRY=${DEPENDENCY_DOCKER_REGISTRY:-docker.io}" \
    --build-arg "DEPENDENCY_APT_DEBIAN_URL=${DEPENDENCY_APT_DEBIAN_URL:-}" \
    --build-arg "DEPENDENCY_APT_DEBIAN_SECURITY_URL=${DEPENDENCY_APT_DEBIAN_SECURITY_URL:-}" \
    --target api --tag rustservicelib-api "$root"
mounts=(-v "$root:/workspace/rustservicelib")
if [[ -d "$root/../servicelib/api" ]]; then
    mounts+=(-v "$(cd "$root/../servicelib/api" && pwd):/workspace/servicelib/api:ro")
fi
docker run --rm "${mounts[@]}" rustservicelib-api "./scripts/$1"
