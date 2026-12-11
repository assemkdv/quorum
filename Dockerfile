# The quorum binary in a small image, for running the control plane where
# there is no Docker CLI (Kubernetes / GKE). Agents in this image must use
# --runtime fake: a STAND-IN that runs no sandboxes (see docs/design.md).
#
# For GKE (amd64 nodes):  docker buildx build --platform linux/amd64 -t quorum .
# Locally:                docker build -t quorum .

# Build on the machine's own platform and cross-compile: fast on an arm64
# Mac even when the target is amd64. CGO off gives a static binary.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/quorum ./cmd/quorum
# The data folder, owned by the non-root user (a new volume copies it).
RUN mkdir -p /out/data

# distroless/static: no shell, no package manager, only CA certificates
# and a non-root user (uid 65532). About 2 MB plus the binary.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/quorum /usr/local/bin/quorum
COPY --from=build --chown=65532:65532 /out/data /data
ENV QUORUM_HOME=/data
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/quorum"]
