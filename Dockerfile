FROM golang:1.21-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/n8n-relay ./cmd/n8n-relay

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=builder /out/n8n-relay /usr/local/bin/n8n-relay
VOLUME ["/data/dlq"]
EXPOSE 8088
ENTRYPOINT ["/usr/local/bin/n8n-relay", "--dlq-dir=/data/dlq"]
