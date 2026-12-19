FROM --platform=$BUILDPLATFORM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY libs/go/ ./libs/go/
COPY apps/replayer-go/ ./apps/replayer-go/
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /out/replayer ./apps/replayer-go
RUN printf '%s\n' '#!/bin/sh' 'exec /replayer selected' > /out/replayer-selected && chmod 0555 /out/replayer-selected

# The Roles Anywhere credential helper needs glibc. Use the same pinned release as the dispatcher.
RUN set -eu; \
    case "${TARGETOS}/${TARGETARCH}" in \
      linux/amd64) release_arch=X86_64; checksum=f11193c03ec71aec6f0f7523b734ba8d439f7c85dc09fa77011ea5e67ae33061 ;; \
      linux/arm64) release_arch=Aarch64; checksum=d2af61935d63be1b3d1d5cb17421b5d7e8ae4d40de01a257620846272cfb6bad ;; \
      *) echo "Unsupported replayer platform: ${TARGETOS}/${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
      "https://rolesanywhere.amazonaws.com/releases/1.8.7/${release_arch}/Linux/Amzn2023/aws_signing_helper" \
      --output /out/aws_signing_helper; \
    printf '%s  %s\n' "$checksum" /out/aws_signing_helper | sha256sum --check --strict; \
    chmod 0755 /out/aws_signing_helper

FROM debian:13-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS credential-process-shell

FROM gcr.io/distroless/base-debian13:nonroot@sha256:90ec1ffea069bc956aefca8e868eaf22db7126950e25fc63913c07a5c518ec75
ARG IMAGE_VERSION=dev
ARG IMAGE_REVISION=unknown
LABEL org.opencontainers.image.title="replayer-go" \
      org.opencontainers.image.description="Replays Site B buffered batches to Site A ingest and reconciles them." \
      org.opencontainers.image.source="https://github.com/cloud4-final/jammy-application" \
      org.opencontainers.image.version="${IMAGE_VERSION}" \
      org.opencontainers.image.revision="${IMAGE_REVISION}"
COPY --from=build /out/replayer /replayer
COPY --from=build /out/replayer-selected /replayer-selected
COPY --from=build /out/aws_signing_helper /usr/local/bin/aws_signing_helper
# The Go AWS SDK invokes credential_process through sh -c on Linux.
COPY --from=credential-process-shell /usr/bin/dash /bin/sh
EXPOSE 9090
USER 65532:65532
ENTRYPOINT ["/replayer"]
