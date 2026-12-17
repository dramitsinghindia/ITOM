FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY go/pipeline ./go/pipeline
RUN go build -o /bin/itom-pipeline ./go/pipeline

FROM alpine:3.20
RUN apk --no-cache add ca-certificates
COPY --from=builder /bin/itom-pipeline /bin/itom-pipeline
EXPOSE 8080
ENTRYPOINT ["/bin/itom-pipeline"]
