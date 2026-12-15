FROM gcr.io/oss-fuzz-base/base-builder-rust:ubuntu-24-04

# Match the runner's LLVM 22 coverage format while meeting Talon's Rust 1.96.1 MSRV.
ARG RUST_NIGHTLY=nightly-2026-06-01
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
    && if [ "$(cargo fuzz --version)" != "cargo-fuzz ${CARGO_FUZZ_VERSION}" ]; then \
        cargo install cargo-fuzz --version "=${CARGO_FUZZ_VERSION}" --locked; \
    fi

COPY . $SRC/talon
WORKDIR $SRC/talon

# Pre-apply Talon's verified Monoio / monoio-http / rustls patches and pre-fetch
# all crates.io dependencies at image build time (when network is available) so
# ClusterFuzzLite's network-isolated build.sh phase runs 100% offline.
RUN python3 scripts/prepare_monoio.py \
    && cargo fetch --manifest-path fuzz/core/Cargo.toml --locked \
    && cargo fetch --manifest-path fuzz/Cargo.toml

COPY .clusterfuzzlite/build.sh $SRC/build.sh
RUN chmod +x $SRC/build.sh
