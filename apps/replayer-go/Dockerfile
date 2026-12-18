FROM --platform=$BUILDPLATFORM golang:1.27.4-trixie@sha256:c393c00864b56f4404b3fe4d029e47742fbb53ee11506521d2f3377009ad7a3a AS build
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
      linux/amd64) release_arch=X86_64; checksum=3553fdc515e5682541a9ebdd37031ec7f461169aa13ccbb6fbd5b7259644113d ;; \
      linux/arm64) release_arch=Aarch64; checksum=b8a1800a9f483674a376170e1eabc0796a4ad3b7ac048670de9346975e9925dc ;; \
      *) echo "Unsupported replayer platform: ${TARGETOS}/${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
      "https://rolesanywhere.amazonaws.com/releases/1.8.6/${release_arch}/Linux/Amzn2023/aws_signing_helper" \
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
