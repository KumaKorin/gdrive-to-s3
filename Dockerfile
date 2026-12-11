# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG VERSION=0.2.1
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w -X main.Version=${VERSION}" -o /out/gdrive-s3 ./cmd/gdrive-s3

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app

COPY --from=builder /out/gdrive-s3 /usr/local/bin/gdrive-s3

RUN mkdir -p /data /tmp/gdrive-s3
VOLUME ["/data", "/tmp/gdrive-s3"]

EXPOSE 9000

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:9000/healthz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/gdrive-s3"]
CMD ["serve"]
