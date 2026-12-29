# syntax=docker/dockerfile:1

ARG GO_VERSION=1.27

FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

# Copy only production packages (cmd/foregent-sim is intentionally excluded).
COPY cmd/foregent ./cmd/foregent
COPY internal ./internal

ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/foregent ./cmd/foregent

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/foregent /usr/local/bin/foregent

EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/foregent"]
CMD ["coordinator", "--config", "/etc/foregent/config.toml", "--listen", ":8080"]
