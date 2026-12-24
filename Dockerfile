FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/gateway ./cmd/gateway && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/inventory ./cmd/inventory && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/checkout ./cmd/checkout && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/catalog ./cmd/catalog && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/notifier ./cmd/notifier && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/aiops ./cmd/aiops

FROM alpine:3.20
RUN apk add --no-cache ca-certificates wget
WORKDIR /app
COPY --from=builder /out/* /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/gateway"]
