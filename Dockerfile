# rtc-bridge. Build on the host that runs it:
#   docker build -t rtc-bridge:m4 .
# Plain Dockerfile (no BuildKit-only features), so Debian's docker.io builds it too.
FROM golang:1.27.2-trixie AS build
# libopus for the LiveKit leg's Opus codec (the image already has gcc and pkg-config).
RUN apt-get update && apt-get install -y --no-install-recommends libopus-dev \
    && rm -rf /var/lib/apt/lists/*
# hraban/opus without its libopusfile part (Ogg files), which we don't use.
ENV GOFLAGS=-tags=nolibopusfile
WORKDIR /src
# Module downloads in their own layer: code edits don't re-download.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# cgo for mattn/go-sqlite3 and libopus. No ffmpeg here: pkg/rotate's real-ffmpeg tests
# skip, its fake-ffmpeg tests run.
RUN CGO_ENABLED=1 go test ./... && \
    CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/rtc-bridge ./cmd/rtc-bridge

FROM debian:trixie-slim
# ffmpeg (with libx264) for the camera's rotate stage (m6-plan §14): a call whose picture
# needs a turn is re-encoded; without it such a call passes through sideways.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libopus0 ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/rtc-bridge /usr/local/bin/rtc-bridge
# Session files and recordings live here; bind-mount it.
WORKDIR /data
ENTRYPOINT ["rtc-bridge"]
