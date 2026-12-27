#!/usr/bin/env bash
set -euo pipefail

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
source "$root/scripts/dependency-proxy-env.sh"
postgres=${POSTGRES_IMAGE:-${DEPENDENCY_DOCKER_REGISTRY:-docker.io}/library/postgres:16.4-bookworm}
docker build \
    --add-host "host.docker.internal:host-gateway" \
    --build-arg "DEPENDENCY_DOCKER_REGISTRY=${DEPENDENCY_DOCKER_REGISTRY:-docker.io}" \
    --build-arg "CARGO_REGISTRIES_CRATES_IO_INDEX=${CARGO_REGISTRIES_CRATES_IO_INDEX:-sparse+https://index.crates.io/}" \
    --build-arg "DEPENDENCY_APT_DEBIAN_URL=${DEPENDENCY_APT_DEBIAN_URL:-}" \
    --build-arg "DEPENDENCY_APT_DEBIAN_SECURITY_URL=${DEPENDENCY_APT_DEBIAN_SECURITY_URL:-}" \
    --build-arg "DEPENDENCY_GIT_MIRROR_URL=${DEPENDENCY_GIT_MIRROR_URL:-}" \
    --target test-postgresql --tag rustservicelib-test-postgresql "$root"

run="rustservicelib-postgresql-$$"
trap 'docker rm -f "$run" >/dev/null 2>&1; docker network rm "$run" >/dev/null 2>&1' EXIT
docker network create "$run" >/dev/null
docker run -d --name "$run" --network "$run" -e POSTGRES_PASSWORD=test "$postgres" >/dev/null
for _ in $(seq 60); do
    docker exec "$run" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
    sleep 1
done
docker run --rm --network "$run" \
    -e SA_QUERY_DISPOSABLE=1 \
    -e "SA_QUERY_POSTGRES_DSN=postgres://postgres:test@$run:5432/postgres" \
    rustservicelib-test-postgresql
