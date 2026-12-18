FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download || go mod download || go mod download
COPY go ./go
RUN --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 go build -o /bin/itom-pipeline ./go/cmd/pipeline

FROM alpine:3.20
RUN apk --no-cache add ca-certificates && adduser -D -u 10001 itom && mkdir -p /app/data && chown -R itom:itom /app/data
USER itom
COPY --from=builder /bin/itom-pipeline /bin/itom-pipeline
EXPOSE 8080
ENTRYPOINT ["/bin/itom-pipeline"]
