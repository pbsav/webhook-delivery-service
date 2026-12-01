FROM golang:1.27.4-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/app ./cmd/receiver

FROM alpine:3.21 AS runtime
RUN apk add --no-cache ca-certificates && addgroup -S app && adduser -S -G app app
USER app
STOPSIGNAL SIGTERM

FROM runtime AS receiver
COPY --from=builder /out/receiver /usr/local/bin/receiver
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/receiver"]

FROM runtime AS app
COPY --from=builder /out/app /usr/local/bin/app
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/app"]
