# One Dockerfile for the three services:
#   docker build --build-arg SERVICE=order-service -t order-service .
#
# Base images are pinned by digest: a tag can be re-pushed, a digest cannot.

# golang:1.26.2-alpine3.23
FROM golang@sha256:f85330846cde1e57ca9ec309382da3b8e6ae3ab943d2739500e08c86393a21b1 AS build
WORKDIR /src

# Dependencies first: this layer is rebuilt only when go.mod/go.sum change.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download && go mod verify

COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations

ARG SERVICE
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    test -n "${SERVICE}" && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/service "./cmd/${SERVICE}" && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/replay-dlq ./cmd/replay-dlq

# gcr.io/distroless/static-debian12:nonroot — no shell, no package manager,
# runs as UID 65532.
FROM gcr.io/distroless/static-debian12@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/service /service
# Operational tool shipped next to the service: see `make replay-dlq`.
COPY --from=build /out/replay-dlq /replay-dlq
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/service"]
