# The lakeserve binary in a minimal image. One binary runs both roles: `lakeserve coordinator`
# and `lakeserve worker`.
#
# Build from the repository root:
#
#   docker build -f packaging/Dockerfile -t lakeserve .
#
# The binary targets the build platform's baseline CPU, so the image runs on any host of that
# architecture. Build for a specific CPU with --build-arg RUSTFLAGS="-C target-cpu=...".

FROM rust:1-bookworm AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang lld cmake protobuf-compiler libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*
# For the license files that go with the binary (packaging/licenses.sh).
RUN cargo install --locked --features cli cargo-about@0.9.3
ARG RUSTFLAGS=""
ENV RUSTFLAGS="-C link-arg=-fuse-ld=lld ${RUSTFLAGS}"
WORKDIR /src
COPY . .
RUN cargo build --release -p lakeserve \
    && cp target/release/lakeserve /usr/local/bin/lakeserve \
    && packaging/licenses.sh /usr/share/doc/lakeserve

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/lakeserve /usr/local/bin/lakeserve
COPY --from=build /usr/share/doc/lakeserve /usr/share/doc/lakeserve
# The cache and spill directories; mount local NVMe here. Servers spill to /data/spill and keep
# the block cache in /data/spill/block-cache unless configured otherwise, instead of the
# container's /tmp.
RUN mkdir -p /data && chown 65534:65534 /data
ENV LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS="[\"/data/spill\"]"
USER 65534:65534
# Spark Connect, the coordinator's mesh, a worker's mesh, Prometheus metrics, HTTP.
EXPOSE 15002 15010 15011 9464 15080
ENTRYPOINT ["/usr/local/bin/lakeserve"]
