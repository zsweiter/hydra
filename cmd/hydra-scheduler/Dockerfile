# Build context: repository root. Two images per store:
#   docker buildx build -f cmd/hydra-scheduler/Dockerfile \
#     --build-arg STORE=redis --platform linux/amd64,linux/arm64 \
#     -t hydra-scheduler:redis .
# STORE is sqlite (default), redis (also Valkey and Dragonfly)
# or postgres. HTTP=1 compiles in the HTTP gateway (the
# <store>-http images): with GATEWAY_ADDR set, definitions come
# over HTTP instead of from the broker. See the Makefile targets
# (make help).

# xx cross-compiles for the target platform from the build
# platform, so arm64 builds natively fast on amd64 (and vice
# versa) instead of under QEMU emulation.
FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.6.1 AS xx

FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS build
COPY --from=xx / /
RUN apk add --no-cache clang lld ca-certificates

ARG TARGETPLATFORM
ARG STORE=sqlite
# Only SQLite needs CGO (and a C toolchain for the target);
# musl lets it be linked fully static. The other stores are
# pure Go.
RUN if [ "$STORE" = sqlite ]; then xx-apk add --no-cache musl-dev gcc; fi

WORKDIR /src
COPY . .

ARG VERSION=dev
ARG HTTP=0
# Extra build tags, e.g. pprof for the profiler (left out of
# release images).
ARG EXTRA_TAGS=""
# A default.pgo at the context root (a CPU profile of a real
# run, see make bench-scheduler) drives PGO: better inlining of
# the hot paths. Without it the build is the same as before.

# timetzdata embeds the zone database (scratch has none and
# recurrence_timezone needs it). ZONEINFO=/dir (or a zip) at run
# time takes a newer one without a new image; the start log
# says which is used. netgo and osusergo keep DNS and
# user lookups in Go instead of libc. The STORE tag compiles in
# that store only.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -e; \
    tags="timetzdata netgo osusergo hydra_scheduler $STORE $EXTRA_TAGS"; \
    name="hydra-scheduler-$STORE"; \
    pgo=""; if [ -f default.pgo ]; then pgo="-pgo=default.pgo"; fi; \
    case "$HTTP" in \
      0) ;; \
      1) tags="$tags http"; name="$name-http" ;; \
      *) echo "HTTP must be 0 or 1, got '$HTTP'"; exit 1 ;; \
    esac; \
    ldflags="-s -w -X main.version=${VERSION}"; \
    case "$STORE" in \
      sqlite) export CGO_ENABLED=1; tags="$tags sqlite_omit_load_extension"; \
              ldflags="$ldflags -linkmode external -extldflags -static" ;; \
      redis|postgres) export CGO_ENABLED=0 ;; \
      *) echo "unknown STORE '$STORE' (sqlite, redis, postgres)"; exit 1 ;; \
    esac; \
    xx-go build -trimpath $pgo -tags "$tags" -ldflags "$ldflags" \
      -o /out/$name ./cmd/hydra-scheduler; \
    xx-verify --static /out/$name; \
    ln /out/$name /out/hydra-scheduler

# Working directory for the SQLite store (the default
# STORE sqlite:hydra.db lands in /data), owned by the
# unprivileged runtime user.
RUN mkdir -p /out/data && chown 65532:65532 /out/data

# Only the binary, named after its store (and -http), for
# `docker buildx build --target binary --output
# type=local,dest=...` (make scheduler-binaries).
FROM scratch AS binary
COPY --from=build /out/hydra-scheduler-* /

FROM scratch

ARG STORE=sqlite
ARG VERSION=dev
ARG HTTP=0

LABEL org.opencontainers.image.title="hydra-scheduler (${STORE}, http=${HTTP})" \
      org.opencontainers.image.description="Recurring event scheduler for NATS JetStream, ${STORE} store; with http=1, definitions can come over HTTP (GATEWAY_ADDR) instead" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.source="https://github.com/zsweiter/hydra" \
      org.opencontainers.image.licenses="MIT"

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/hydra-scheduler /hydra-scheduler
COPY --from=build --chown=65532:65532 /out/data /data

# The admin port is on in the image so the health check has
# something to probe: /livez (process alive), /readyz (NATS,
# streams, store) and /healthz (ready, and occurrences going
# out). The health check follows ADMIN_ADDR.
ENV ADMIN_ADDR=:8080

EXPOSE 8080
# The binary probes itself: no extra tool in the image. Healthy
# means working, so `depends_on: condition: service_healthy`
# waits until the scheduler consumes and delivers.
HEALTHCHECK --interval=60s --timeout=3s --start-period=10s \
    CMD ["/hydra-scheduler", "probe", "-healthy"]

WORKDIR /data

USER 65532:65532

ENTRYPOINT ["/hydra-scheduler"]
