ARG DEPENDENCY_DOCKER_REGISTRY=docker.io
FROM ${DEPENDENCY_DOCKER_REGISTRY}/library/rust:1.98.1-bookworm AS fmt
RUN rustup component add rustfmt
WORKDIR /workspace
CMD ["cargo", "fmt", "--all"]

FROM ${DEPENDENCY_DOCKER_REGISTRY}/library/rust:1.98.1-bookworm AS toolchain-base

ARG DEPENDENCY_APT_DEBIAN_URL=
ARG DEPENDENCY_APT_DEBIAN_SECURITY_URL=
RUN if [ -n "$DEPENDENCY_APT_DEBIAN_URL$DEPENDENCY_APT_DEBIAN_SECURITY_URL" ]; then \
      find /etc/apt -type f \( -name '*.list' -o -name '*.sources' \) -exec sed -i \
        -e "s|http://deb.debian.org/debian-security|$DEPENDENCY_APT_DEBIAN_SECURITY_URL|g" \
        -e "s|http://deb.debian.org/debian|$DEPENDENCY_APT_DEBIAN_URL|g" {} +; \
    fi
RUN apt-get update \
    && apt-get install --yes --no-install-recommends cmake python3 python3-yaml clang libclang-dev \
    && rm -rf /var/lib/apt/lists/*

FROM toolchain-base AS api
WORKDIR /workspace/rustservicelib

FROM toolchain-base AS toolchain
WORKDIR /workspace

ARG CARGO_REGISTRIES_CRATES_IO_INDEX=sparse+https://index.crates.io/
ARG DEPENDENCY_GIT_MIRROR_URL=
RUN if [ -n "$DEPENDENCY_GIT_MIRROR_URL" ]; then \
      git config --global \
        "url.${DEPENDENCY_GIT_MIRROR_URL}/github.com/.insteadOf" \
        "https://github.com/"; \
      git config --global \
        "url.${DEPENDENCY_GIT_MIRROR_URL}/gitlab.com/.insteadOf" \
        "https://gitlab.com/"; \
    fi
RUN if [ "$CARGO_REGISTRIES_CRATES_IO_INDEX" != "sparse+https://index.crates.io/" ]; then \
      mkdir -p "$CARGO_HOME"; \
      printf '%s\n' \
        '[source.crates-io]' \
        'replace-with = "dependency-proxy"' \
        '[source.dependency-proxy]' \
        "registry = \"$CARGO_REGISTRIES_CRATES_IO_INDEX\"" \
        > "$CARGO_HOME/config.toml"; \
    fi

FROM toolchain AS source
COPY . .
RUN ./scripts/check_api.sh

FROM source AS test
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/workspace/target \
    cargo test --locked --all-targets

# The image keeps the test binaries: a build cannot reach a database.
FROM source AS test-postgresql
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/workspace/target \
    mkdir -p /tests \
    && cargo test --locked --no-run --lib --test query_sqlx_native --message-format=json \
      | python3 -c "import json,shutil,sys; [shutil.copy(m['executable'], '/tests/' + m['target']['name']) for m in map(json.loads, sys.stdin) if m.get('executable')]"
CMD ["sh", "-c", "for binary in /tests/*; do \"$binary\" --ignored --test-threads=1 --skip tls postgresql native || exit 1; done"]

FROM source AS lint
RUN rustup component add clippy
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/workspace/target \
    cargo clippy --keep-going --locked --all-targets -- -D warnings -A clippy::type-complexity
