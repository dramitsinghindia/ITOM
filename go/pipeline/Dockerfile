FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download || go mod download || go mod download
COPY go ./go
RUN --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 go build -ldflags="-s -w" -trimpath -o /bin/itom-pipeline ./go/cmd/pipeline && \
    mkdir -p /app/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /bin/itom-pipeline /bin/itom-pipeline
COPY --from=builder --chown=65532:65532 /app/data /app/data
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/bin/itom-pipeline"]
