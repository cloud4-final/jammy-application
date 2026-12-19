FROM --platform=$BUILDPLATFORM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY libs/go/ ./libs/go/
COPY apps/archiver-go/ ./apps/archiver-go/
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /out/archiver ./apps/archiver-go \
    && mkdir /out/stage

# IAM Roles Anywhere credential_process, as in the dispatcher. The official
# helper links against glibc. Keep both archiver CI architectures.
RUN set -eu; \
    case "${TARGETOS}/${TARGETARCH}" in \
      linux/amd64) release_arch=X86_64; checksum=f11193c03ec71aec6f0f7523b734ba8d439f7c85dc09fa77011ea5e67ae33061 ;; \
      linux/arm64) release_arch=Aarch64; checksum=d2af61935d63be1b3d1d5cb17421b5d7e8ae4d40de01a257620846272cfb6bad ;; \
      *) echo "Unsupported archiver platform: ${TARGETOS}/${TARGETARCH}" >&2; exit 1 ;; \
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
LABEL org.opencontainers.image.title="archiver-go" \
      org.opencontainers.image.description="Archives Jammy event batches as Parquet objects using Go." \
      org.opencontainers.image.source="https://github.com/cloud4-final/jammy-application" \
      org.opencontainers.image.version="${IMAGE_VERSION}" \
      org.opencontainers.image.revision="${IMAGE_REVISION}"
COPY --from=build /out/archiver /archiver
COPY --from=build --chown=65532:65532 /out/stage /stage
COPY --from=build /out/aws_signing_helper /usr/local/bin/aws_signing_helper
# The Go AWS SDK invokes credential_process through sh -c on Linux.
COPY --from=credential-process-shell /usr/bin/dash /bin/sh
EXPOSE 9090
USER 65532:65532
ENTRYPOINT ["/archiver"]
