# syntax=docker/dockerfile:1
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Installs the released spurdb binary from PyPI, the one `pip install spurdb` gets, so the
# build compiles nothing. To build from this checkout instead, use Dockerfile.source.
#
# Base images are pinned by digest (python resolved 2026-12-10, debian 2026-11-17). Update
# the digest when bumping a tag.

# The release this image ships. Keep it equal to the Cargo.toml version (tests/dockerfile.rs).
ARG SPURDB_VERSION=0.1.0

# ── wheel: fetches the binary and its license files; Python stays out of the runtime ──
FROM python:3.13-slim-bookworm@sha256:f0fa218d5b06f9b9235024fa061cde2cb141f726de52134471053d2d9b5324a3 AS wheel
ARG SPURDB_VERSION
RUN python -m venv /venv \
 && /venv/bin/pip install --no-cache-dir "spurdb==${SPURDB_VERSION}" \
 && mv /venv/lib/python3.13/site-packages/spurdb-*.dist-info/licenses /licenses

# ── runtime-base: the base of `runtime` (last stage) ─────────────────────────
FROM debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc AS runtime-base

ARG SPURDB_VERSION
# Build metadata; optional --build-arg.
ARG BUILD_DATE=unknown

LABEL org.opencontainers.image.title="spurdb" \
      org.opencontainers.image.description="OTLP trace writes to Parquet and Iceberg, with an ADBC query endpoint" \
      org.opencontainers.image.version="${SPURDB_VERSION}" \
      org.opencontainers.image.created="${BUILD_DATE}" \
      org.opencontainers.image.licenses="Apache-2.0"

# Apache-2.0 4(a) and 4(d): a distributed image carries the license and NOTICE. The wheel
# ships them with the notices of the statically linked dependencies and the UI bundle.
COPY --from=wheel /licenses/ /usr/share/doc/spurdb/

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --no-create-home spurdb \
 && install -d -o 10001 -g 10001 /data

COPY --from=wheel /venv/bin/spurdb /usr/local/bin/spurdb
# DuckDB extensions and query spill files need a writable directory.
ENV HOME=/tmp \
    SPURDB_QUERY_CACHE_DIR=/tmp/spurdb-read-cache

USER 10001
# With an object-store path the default SQLite catalog file goes in the working directory.
WORKDIR /data
EXPOSE 4317 4318 8815 8080 9464 9465

# /health needs no credentials, so it is usable as a probe. Docker's HEALTHCHECK
# is advisory; Kubernetes uses its own probes.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS http://127.0.0.1:4318/health || curl -fsS http://127.0.0.1:9464/health || exit 1

ENTRYPOINT ["/usr/local/bin/spurdb"]
# Mount a volume at /data to keep it, or override the command with an object-store path.
CMD ["start-server", "--storage-path", "/data"]

# ── runtime: the shipping image. Last, so a plain `docker build .` produces it ─
FROM runtime-base AS runtime
