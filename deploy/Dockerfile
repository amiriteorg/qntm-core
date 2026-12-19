# qntm-core crawler + private API image.
# Build from the repository root: docker build -f deploy/Dockerfile -t qntm-core:latest .
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rustfmt.toml ./
COPY crates ./crates
RUN cargo build --release --locked -p qntm-cli --bin qntm

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /home/qntm qntm
COPY --from=build /src/target/release/qntm /usr/local/bin/qntm
COPY LICENSE NOTICE /usr/share/doc/qntm-core/
USER qntm
WORKDIR /data
# glibc creates up to 8 malloc arenas per thread; with ~40 Tokio workers the long-running
# crawler accumulated >250 MiB of per-thread arena RSS. Cap arenas and let freed heap return to
# the OS so the soak's flat-memory gate holds as the index grows.
ENV MALLOC_ARENA_MAX=2 \
    MALLOC_TRIM_THRESHOLD_=131072
EXPOSE 7010
ENTRYPOINT ["qntm"]
# Default: polite gentle crawl until stopped, with the read-only API on 7010 for /stats.
CMD ["--data-dir", "/data", "--politeness", "gentle", "crawl", "--seconds", "0", "--listen", "0.0.0.0:7010"]
