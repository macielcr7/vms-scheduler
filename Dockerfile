# syntax=docker/dockerfile:1.7
FROM golang:1.25-bookworm AS build

WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -mod=readonly -trimpath -o /out/vms-scheduler ./cmd/vms-scheduler && \
    mkdir -p /out/media

FROM build AS smoke-build
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -mod=readonly -trimpath -o /out/smoke-engine ./tests/smoke/engine

FROM gcr.io/distroless/static-debian12:nonroot AS smoke-engine
COPY --from=smoke-build /out/smoke-engine /smoke-engine
ENTRYPOINT ["/smoke-engine"]

FROM gcr.io/distroless/static-debian12:nonroot AS runtime
COPY --from=build /out/vms-scheduler /vms-scheduler
COPY --from=build --chown=65532:65532 /out/media /data/media
EXPOSE 8091
ENTRYPOINT ["/vms-scheduler"]
