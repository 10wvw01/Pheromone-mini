FROM golang:1.24.13-bookworm AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY pkg pkg
COPY cmd cmd
COPY internal internal
COPY examples/plugins examples/plugins
COPY scripts/build.sh scripts/build.sh
RUN bash scripts/build.sh
FROM debian:bookworm-slim
COPY --from=builder /src/build /opt/ns
USER 65532:65532
WORKDIR /tmp
