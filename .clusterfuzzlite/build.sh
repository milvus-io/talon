#!/usr/bin/env bash
set -euo pipefail

# ClusterFuzzLite offline build script for Talon's 8 L1+L2 Rust fuzz targets.
# Runs inside ClusterFuzzLite's network-isolated build phase using the
# pre-patched .patched-deps/ trees and pre-fetched Cargo cache from Dockerfile.

export CARGO_NET_OFFLINE=true
export RUSTUP_TOOLCHAIN="${RUST_NIGHTLY:-nightly-2026-12-01}"

OUT_DIR="${OUT:-/out}"
mkdir -p "${OUT_DIR}"

for dep in monoio monoio-http rustls; do
  if [[ ! -f ".patched-deps/${dep}/.talon-patch" ]]; then
    echo "error: missing pre-patched dependency stamp .patched-deps/${dep}/.talon-patch" >&2
    echo "hint: .clusterfuzzlite/Dockerfile must run scripts/prepare_monoio.py before build.sh" >&2
    exit 1
  fi
done

SANITIZER_NAME="${SANITIZER:-address}"
case "${SANITIZER_NAME}" in
  address)
    FUZZ_SANITIZER="address"
    ;;
  none | undefined | memory)
    FUZZ_SANITIZER="none"
    ;;
  *)
    echo "warning: unsupported Rust sanitizer '${SANITIZER_NAME}', falling back to none" >&2
    FUZZ_SANITIZER="none"
    ;;
esac

TARGETS=(
  transport_codec
  journal_record
  worker_catalog_page_access
  gateway_s3_azure
  backend_http_ktls
  paged_store_lifecycle
  small_store_stateful
  index_access_meta_packed
)

HOST_TRIPLE="$(rustc +"${RUSTUP_TOOLCHAIN}" -vV | awk '/^host:/ { print $2 }')"
BIN_DIR="fuzz/target/${HOST_TRIPLE}/release"

for target in "${TARGETS[@]}"; do
  cargo +"${RUSTUP_TOOLCHAIN}" fuzz build \
    --fuzz-dir fuzz \
    --sanitizer="${FUZZ_SANITIZER}" \
    --target "${HOST_TRIPLE}" \
    "${target}"

  bin_path="${BIN_DIR}/${target}"
  if [[ ! -x "${bin_path}" ]]; then
    echo "error: expected built fuzz binary at ${bin_path}" >&2
    exit 1
  fi
  cp "${bin_path}" "${OUT_DIR}/${target}"

  corpus_zip="${OUT_DIR}/${target}_seed_corpus.zip"
  rm -f "${corpus_zip}"

  seed_files=()
  for seed_dir in "fuzz/corpus/${target}" "fuzz/regressions/${target}"; do
    if [[ -d "${seed_dir}" ]]; then
      while IFS= read -r -d '' file; do
        base="$(basename "${file}")"
        if [[ "${base}" == .* || "${base}" == "README.md" ]]; then
          continue
        fi
        seed_files+=("${file}")
      done < <(find "${seed_dir}" -maxdepth 1 -type f -print0 | sort -z)
    fi
  done

  if [[ "${#seed_files[@]}" -gt 0 ]]; then
    zip -q -j "${corpus_zip}" "${seed_files[@]}"
  fi
done

echo "Built ${#TARGETS[@]} Talon fuzz targets into ${OUT_DIR} (sanitizer=${FUZZ_SANITIZER}, offline=true)"
