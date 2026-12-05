# Multi-stage Dockerfile for fluxd
#
# Build:
#   docker build -t fluxd .
#
# Run:
#   docker run -p 6380:6380 -p 8080:8080 -v /path/to/data:/data fluxd \
#     --resp-addr :6380 --http-addr :8080 --wal /data/fluxd.wal --flush-ms 2

# Stage 1: Build the binary
FROM golang:1.23-alpine AS builder

WORKDIR /src

# Go 1.23+ module mode; fluxd has zero external dependencies (stdlib only)
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /bin/fluxd ./cmd/fluxd/
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /bin/bench ./cmd/bench/

# Stage 2: Minimal runtime image
FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata && \
    mkdir -p /data && \
    adduser -D -u 1000 fluxd

WORKDIR /app
COPY --from=builder /bin/fluxd /bin/fluxd
COPY --from=builder /bin/bench /bin/bench

EXPOSE 6380 8080

VOLUME ["/data"]

USER fluxd

# Default flags: override with docker run args
ENTRYPOINT ["/bin/fluxd"]
CMD ["--resp-addr", ":6380", "--http-addr", ":8080", "--wal", "/data/fluxd.wal", "--flush-ms", "2"]
