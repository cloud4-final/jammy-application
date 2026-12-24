# syntax=docker/dockerfile:1
ARG SERVICE

FROM --platform=$BUILDPLATFORM rust:1.100.1-trixie@sha256:d8efef4176c256ac3b3a94cb964ce570e37906df5a818b4e8a0993a886b5932f AS build
ARG TARGETOS TARGETARCH
RUN set -eu; \
    case "${TARGETOS}/${TARGETARCH}" in \
      linux/amd64) triple=x86_64-unknown-linux-gnu; packages="gcc-x86-64-linux-gnu g++-x86-64-linux-gnu libc6-dev-amd64-cross" ;; \
      linux/arm64) triple=aarch64-unknown-linux-gnu; packages="gcc-aarch64-linux-gnu g++-aarch64-linux-gnu libc6-dev-arm64-cross" ;; \
      *) echo "Unsupported platform: ${TARGETOS}/${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    if [ "$(dpkg --print-architecture)" != "$TARGETARCH" ]; then \
      apt-get update; \
      apt-get install --yes --no-install-recommends $packages; \
      rm -rf /var/lib/apt/lists/*; \
    fi; \
    rustup target add "$triple"; \
    echo "$triple" > /triple
ENV CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc
RUN cargo install cargo-auditable --version 0.7.8 --locked
WORKDIR /src
COPY contracts/ ./contracts/
COPY rust/ ./rust/
WORKDIR /src/rust
ARG SERVICE
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/rust/target,id=target-$TARGETARCH \
    set -eu; \
    triple=$(cat /triple); \
    crate=${SERVICE%-go}; \
    cargo auditable build --release --locked --target "$triple" -p "$crate"; \
    install -D "target/$triple/release/$crate" /out/app

FROM build AS signing-helper
ARG TARGETOS TARGETARCH
RUN set -eu; \
    case "${TARGETOS}/${TARGETARCH}" in \
      linux/amd64) release_arch=X86_64; checksum=f11193c03ec71aec6f0f7523b734ba8d439f7c85dc09fa77011ea5e67ae33061 ;; \
      linux/arm64) release_arch=Aarch64; checksum=d2af61935d63be1b3d1d5cb17421b5d7e8ae4d40de01a257620846272cfb6bad ;; \
      *) echo "Unsupported platform: ${TARGETOS}/${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
      "https://rolesanywhere.amazonaws.com/releases/1.8.7/${release_arch}/Linux/Amzn2023/aws_signing_helper" \
      --output /out/aws_signing_helper; \
    printf '%s  %s\n' "$checksum" /out/aws_signing_helper | sha256sum --check --strict; \
    chmod 0755 /out/aws_signing_helper; \
    mkdir /out/stage

FROM build AS commands
RUN mkdir /out/archiver /out/replayer /out/migrate; \
    ln -s /app /out/archiver/archiver; \
    ln -s /app /out/replayer/replayer; \
    printf '%s\n' '#!/bin/sh' 'exec /app selected' > /out/replayer/replayer-selected; \
    chmod 0555 /out/replayer/replayer-selected; \
    ln -s /app /out/migrate/migrate; \
    ln -s /app /out/migrate/migrate-from-env

FROM debian:13-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS credential-process-shell

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS runtime
ARG SERVICE
ARG IMAGE_VERSION=dev
ARG IMAGE_REVISION=unknown
LABEL org.opencontainers.image.title="$SERVICE" \
      org.opencontainers.image.source="https://github.com/cloud4-final/jammy-application" \
      org.opencontainers.image.version="$IMAGE_VERSION" \
      org.opencontainers.image.revision="$IMAGE_REVISION"
COPY --from=build /out/app /app
EXPOSE 8080 9090
USER 65532:65532
ENTRYPOINT ["/app"]

FROM runtime AS aws
COPY --from=signing-helper --chown=65532:65532 /out/stage /stage
COPY --from=signing-helper /out/aws_signing_helper /usr/local/bin/aws_signing_helper
COPY --from=credential-process-shell /usr/bin/dash /bin/sh

FROM aws AS image-dispatcher
FROM aws AS image-portal-publisher

FROM aws AS image-archiver-go
COPY --from=commands /out/archiver/ /

FROM aws AS image-replayer-go
COPY --from=commands /out/replayer/ /

FROM runtime AS image-migrate
COPY --from=commands /out/migrate/ /
COPY contracts/db/migrations/ /migrations/

FROM runtime AS image-ingest-go
FROM runtime AS image-processor-go
FROM runtime AS image-instruction-api
FROM runtime AS image-operator-dashboard
FROM runtime AS image-portal-web
FROM runtime AS image-plantsim

FROM image-$SERVICE
