# syntax=docker/dockerfile:1.7
# Two stages: compile with the locked dependency set, then run as an unprivileged
# user from a minimal Debian image. Configuration and secrets are mounted at run
# time and never copied into the image.
ARG RUST_IMAGE=rust:1.100-slim-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim

FROM ${RUST_IMAGE} AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
    && install -m 0755 target/release/sluice /usr/local/bin/sluice

FROM ${RUNTIME_IMAGE}
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --user-group --home-dir /var/lib/sluice --shell /usr/sbin/nologin sluice \
    && install -d -o sluice -g sluice -m 0750 /var/lib/sluice \
    && install -d -m 0755 /etc/sluice
COPY --from=build /usr/local/bin/sluice /usr/local/bin/sluice
USER 10001:10001
# SQLite stores that default to the working directory land in the data volume.
WORKDIR /var/lib/sluice
ENV SLUICE_CONFIG=/etc/sluice/sluice.toml
EXPOSE 8787
VOLUME ["/var/lib/sluice"]
ENTRYPOINT ["/usr/local/bin/sluice"]
CMD ["serve"]
