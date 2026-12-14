# ClusterFuzzLite builder image for Talon (Rust L1 + L2 fuzz targets).
#
# Base image follows ClusterFuzzLite's Rust builder convention; pin to an
# immutable digest in production once your registry mirror policy is finalized.
FROM gcr.io/oss-fuzz-base/base-builder-rust

# Pin the Rust nightly toolchain and cargo-fuzz versions for reproducible builds.
# Nightly is strictly newer than rust-toolchain.toml (1.96.1) so workspace MSRV
# and crates.io dependencies resolve cleanly, while overriding rust-toolchain.toml
# via RUSTUP_TOOLCHAIN during cargo-fuzz builds.
ARG RUST_NIGHTLY=nightly-2026-12-01
ARG CARGO_FUZZ_VERSION=0.13.2

ENV RUST_NIGHTLY=${RUST_NIGHTLY}
ENV RUSTUP_TOOLCHAIN=${RUST_NIGHTLY}

# protobuf-compiler is required by talon-journal/talon-worker prost-build;
# python3 + git are required by scripts/prepare_monoio.py; zip packs seed corpora.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        git \
        protobuf-compiler \
        python3 \
        zip \
    && rm -rf /var/lib/apt/lists/*

RUN rustup toolchain install "${RUST_NIGHTLY}" --profile minimal --component rust-src \
    && rustup default "${RUST_NIGHTLY}" \
    && cargo +"${RUST_NIGHTLY}" install cargo-fuzz --version "${CARGO_FUZZ_VERSION}" --locked

COPY . $SRC/talon
WORKDIR $SRC/talon

# Pre-apply Talon's verified Monoio / monoio-http / rustls patches and pre-fetch
# all crates.io dependencies at image build time (when network is available) so
# ClusterFuzzLite's network-isolated build.sh phase runs 100% offline.
RUN python3 scripts/prepare_monoio.py \
    && cargo +"${RUST_NIGHTLY}" fetch --manifest-path fuzz/core/Cargo.toml --locked \
    && cargo +"${RUST_NIGHTLY}" fetch --manifest-path fuzz/Cargo.toml

COPY .clusterfuzzlite/build.sh $SRC/build.sh
RUN chmod +x $SRC/build.sh
