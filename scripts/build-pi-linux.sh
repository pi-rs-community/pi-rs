#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Build portable static Linux `pi` binaries for Harbor / Terminal-Bench containers.

Usage:
  ./scripts/build-pi-linux.sh [OPTIONS]

Options:
  --arch <arm64|amd64|all>   Target Linux architecture (default: host arch)
  --profile <release|debug>  Cargo build profile (default: release)
  --output-dir <DIR>         Output directory (default: .eval/bin)
  --rust-image <IMAGE>       Base Rust Docker image (default: rust:1.98-alpine)
  -h, --help                 Show this help message
EOF
}

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
HOST_ARCH=$(uname -m)
case "$HOST_ARCH" in
  arm64|aarch64) DEFAULT_ARCH="arm64" ;;
  x86_64|amd64)  DEFAULT_ARCH="amd64" ;;
  *)             DEFAULT_ARCH="amd64" ;;
esac

ARCH="$DEFAULT_ARCH"
PROFILE="release"
OUTPUT_DIR="$ROOT/.eval/bin"
RUST_IMAGE="rust:1.98-alpine"

while [ "$#" -gt 0 ]; do
  case "$1" in
    --arch)
      [ "$#" -ge 2 ] || { echo "error: --arch requires a value" >&2; exit 2; }
      ARCH="$2"
      shift 2
      ;;
    --profile)
      [ "$#" -ge 2 ] || { echo "error: --profile requires a value" >&2; exit 2; }
      PROFILE="$2"
      shift 2
      ;;
    --output-dir)
      [ "$#" -ge 2 ] || { echo "error: --output-dir requires a value" >&2; exit 2; }
      OUTPUT_DIR="$2"
      shift 2
      ;;
    --rust-image)
      [ "$#" -ge 2 ] || { echo "error: --rust-image requires a value" >&2; exit 2; }
      RUST_IMAGE="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "$ARCH" in
  arm64|amd64|all) ;;
  *)
    echo "error: invalid --arch '$ARCH' (expected arm64, amd64, or all)" >&2
    exit 2
    ;;
esac

case "$PROFILE" in
  release|debug) ;;
  *)
    echo "error: invalid --profile '$PROFILE' (expected release or debug)" >&2
    exit 2
    ;;
esac

if ! command -v docker >/dev/null 2>&1; then
  echo "error: docker CLI not found. Install Colima + Docker: brew install colima docker" >&2
  exit 1
fi

mkdir -p "$OUTPUT_DIR"
OUTPUT_DIR=$(CDPATH= cd -- "$OUTPUT_DIR" && pwd)

ensure_builder_image() {
  local platform="$1"
  local tag="$2"
  if docker image inspect "$tag" >/dev/null 2>&1; then
    return 0
  fi
  echo "[build-pi-linux] building cached builder image $tag ($platform from $RUST_IMAGE) ..."
  docker build --platform "$platform" -t "$tag" - <<EOF
FROM ${RUST_IMAGE}
RUN apk add --no-cache musl-dev gcc perl make
EOF
}

build_one() {
  local target_arch="$1"
  local platform rust_target out_name builder_tag cargo_profile_flag target_subdir

  case "$target_arch" in
    arm64)
      platform="linux/arm64"
      rust_target="aarch64-unknown-linux-musl"
      out_name="pi-linux-aarch64"
      ;;
    amd64)
      platform="linux/amd64"
      rust_target="x86_64-unknown-linux-musl"
      out_name="pi-linux-x86_64"
      ;;
  esac

  builder_tag="pi-rs-linux-builder:1.98-${target_arch}"
  ensure_builder_image "$platform" "$builder_tag"

  if [ "$PROFILE" = "release" ]; then
    cargo_profile_flag="--release"
    target_subdir="release"
  else
    cargo_profile_flag=""
    target_subdir="debug"
  fi

  local out_path="${OUTPUT_DIR}/${out_name}"
  local tmp_name=".${out_name}.tmp.$$"

  echo "[build-pi-linux] compiling pi ($rust_target, $PROFILE) ..."
  docker run --rm \
    --platform "$platform" \
    -v "${ROOT}:/src:ro" \
    -v "${OUTPUT_DIR}:/out" \
    -v "pi-rs-cargo-registry:/usr/local/cargo/registry" \
    -v "pi-rs-cargo-git:/usr/local/cargo/git" \
    -v "pi-rs-target-linux-${target_arch}:/target" \
    -w /src \
    -e CARGO_TARGET_DIR=/target \
    -e RUSTFLAGS="-C target-feature=+crt-static" \
    "$builder_tag" \
    sh -eu -c "
      cargo build --locked --bin pi ${cargo_profile_flag} --target ${rust_target}
      cp /target/${rust_target}/${target_subdir}/pi /out/${tmp_name}
      chmod 755 /out/${tmp_name}
    "

  mv -f "${OUTPUT_DIR}/${tmp_name}" "$out_path"
  if command -v file >/dev/null 2>&1; then
    echo "[build-pi-linux] built: $(file "$out_path")"
  else
    echo "[build-pi-linux] built: $out_path"
  fi
}

if [ "$ARCH" = "all" ]; then
  build_one arm64
  build_one amd64
else
  build_one "$ARCH"
fi
