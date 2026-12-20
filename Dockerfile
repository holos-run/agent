# syntax=mirror.gcr.io/docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# The Go stage runs on the build platform and cross-compiles for the target,
# so a multi-arch build needs no emulation. The base images come from
# mirror.gcr.io, Google's mirror of Docker Hub, and gcr.io, so a build does
# not hit Docker Hub's pull limits. Each image is pinned by digest; the tag
# beside it says what the digest was when it was pinned.
FROM --platform=$BUILDPLATFORM mirror.gcr.io/library/golang:1.27-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS build
ARG TARGETOS TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/ ./cmd/holos-agent ./cmd/holos-broker

# The broker's image: docker build --target holos-broker. With no
# arguments, holos-broker runs the site. Machine Room's configuration and
# data directories are volumes: see deploy/holos-broker.yaml.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS holos-broker
COPY LICENSE NOTICE /licenses/
COPY --from=build /out/holos-broker /holos-broker
# nonroot, by number, so the runtime can check runAsNonRoot.
USER 65532:65532
ENTRYPOINT ["/holos-broker"]

# The project agent's image, the default target. With no arguments,
# holos-agent runs the site. Machine Room's configuration and data
# directories are volumes: see deploy/holos-agent.yaml.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS holos-agent
COPY LICENSE NOTICE /licenses/
COPY --from=build /out/holos-agent /holos-agent
# nonroot, by number, so the runtime can check runAsNonRoot.
USER 65532:65532
ENTRYPOINT ["/holos-agent"]
