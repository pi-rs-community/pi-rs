#!/bin/sh
set -eu

usage() {
  cat <<'EOF'
Usage:
  ./scripts/install-local-pi.sh [--release | --debug] [--with-daemon | --only-daemon] [--force-build]
  ./scripts/install-local-pi.sh --reuse [--release | --debug] [--with-daemon | --only-daemon]
  ./scripts/install-local-pi.sh --prebuilt [VERSION] [--force]

Install the thin native `pi` launcher (`pi` / `pi-rs`) and shared `pi-napi` core library
into INSTALL_DIR (default: ~/.local/bin) and LIB_DIR (default: <INSTALL_DIR>/../lib/pi).
By default only the pure coding CLI (`pi`) is built and installed; pass `--with-daemon`
or `--only-daemon` to opt in to building and installing `pi-daemon`.

Modes:
  (default)            Incrementally build `pi-napi` + thin native `pi-launcher` from this
                       checkout reusing the default Cargo target/<profile> cache and skip
                       TypeScript rebuilds when dist/ is already up to date.
  --reuse, --no-build  Skip compiling; reuse the newest existing local native artifacts
                       (target/<profile>, target/<triple>/<profile>, or packages/pi/*.node)
                       and existing packages/pi/dist launcher.
  --prebuilt [VER]     Skip local Rust builds; install and reuse the published
                       @pi-rs/cli and @pi-rs/cli-<platform> release from npm
                       (default VER: latest; cached under PI_PREBUILT_DIR).

Options:
  --release            Use optimized release profile for local build/reuse (default).
  --debug              Use unoptimized debug profile for faster local iteration.
  --with-daemon        Also build and install opt-in `pi-daemon` into INSTALL_DIR.
  --only-daemon        Only build and install `pi-daemon` (skip `pi` and `pi-napi`).
  --force, --force-build
                       Force rebuilding TypeScript / re-downloading cached prebuilt.
  -h, --help           Show this help message.

Environment:
  INSTALL_DIR          Destination directory for executables (default: ~/.local/bin).
  LIB_DIR              Destination directory for shared core library + pi.js link
                       (default: <dirname(INSTALL_DIR)>/lib/pi).
  CARGO_TARGET_DIR     Cargo target directory to build/reuse (default: <repo>/target).
  PI_PREBUILT_DIR      Cache directory for --prebuilt packages
                       (default: ${XDG_DATA_HOME:-~/.local/share}/pi-rs/prebuilt).
  PI_NPM_REGISTRY      npm registry for --prebuilt (default: https://registry.npmjs.org).
EOF
}

MODE=build
PROFILE=release
PROFILE_EXPLICIT=0
PREBUILT_SPEC=latest
FORCE=0
WITH_DAEMON=0
ONLY_DAEMON=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --release)
      PROFILE=release
      PROFILE_EXPLICIT=1
      shift
      ;;
    --debug)
      PROFILE=debug
      PROFILE_EXPLICIT=1
      shift
      ;;
    --with-daemon)
      WITH_DAEMON=1
      shift
      ;;
    --only-daemon)
      WITH_DAEMON=1
      ONLY_DAEMON=1
      shift
      ;;
    --reuse|--no-build)
      if [ "$MODE" = prebuilt ]; then
        echo "error: --reuse cannot be combined with --prebuilt" >&2
        exit 2
      fi
      MODE=reuse
      shift
      ;;
    --prebuilt)
      if [ "$MODE" = reuse ]; then
        echo "error: --prebuilt cannot be combined with --reuse" >&2
        exit 2
      fi
      MODE=prebuilt
      shift
      if [ "$#" -gt 0 ]; then
        case "$1" in
          -*) ;;
          *)
            PREBUILT_SPEC="$1"
            shift
            ;;
        esac
      fi
      ;;
    --prebuilt=*)
      if [ "$MODE" = reuse ]; then
        echo "error: --prebuilt cannot be combined with --reuse" >&2
        exit 2
      fi
      MODE=prebuilt
      PREBUILT_SPEC=${1#--prebuilt=}
      if [ -z "$PREBUILT_SPEC" ]; then
        echo "error: --prebuilt=<version> requires a non-empty version or dist-tag" >&2
        exit 2
      fi
      shift
      ;;
    --force|--force-build)
      FORCE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ "$MODE" = prebuilt ] && [ "$PROFILE_EXPLICIT" -eq 1 ]; then
  echo "error: --release/--debug cannot be combined with --prebuilt" >&2
  exit 2
fi
if [ "$MODE" = prebuilt ] && [ "$WITH_DAEMON" -eq 1 ]; then
  echo "error: --with-daemon/--only-daemon cannot be combined with --prebuilt; install @pi-rs/daemon or build from source" >&2
  exit 2
fi

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
PACKAGE_DIR="$ROOT/packages/pi"
INSTALL_DIR=${INSTALL_DIR:-"$HOME/.local/bin"}
LIB_DIR=${LIB_DIR:-"$(dirname -- "$INSTALL_DIR")/lib/pi"}

HOST_OS=$(uname -s)
HOST_ARCH=$(uname -m)
case "$HOST_OS:$HOST_ARCH" in
  Darwin:arm64)
    NAPI_SUFFIX=darwin-arm64
    RUST_TRIPLE=aarch64-apple-darwin
    NATIVE_LIB_NAME=libpi_napi.dylib
    ;;
  Darwin:x86_64)
    NAPI_SUFFIX=darwin-x64
    RUST_TRIPLE=x86_64-apple-darwin
    NATIVE_LIB_NAME=libpi_napi.dylib
    ;;
  Linux:aarch64|Linux:arm64)
    NAPI_SUFFIX=linux-arm64-gnu
    RUST_TRIPLE=aarch64-unknown-linux-gnu
    NATIVE_LIB_NAME=libpi_napi.so
    ;;
  Linux:x86_64)
    NAPI_SUFFIX=linux-x64-gnu
    RUST_TRIPLE=x86_64-unknown-linux-gnu
    NATIVE_LIB_NAME=libpi_napi.so
    ;;
  *)
    echo "error: unsupported local host: $HOST_OS $HOST_ARCH" >&2
    exit 1
    ;;
esac

resolve_target_dir() {
  target_setting=${CARGO_TARGET_DIR:-target}
  case "$target_setting" in
    /*) printf '%s\n' "$target_setting" ;;
    *) printf '%s/%s\n' "$ROOT" "$target_setting" ;;
  esac
}

# Pick the most recently modified existing file among the arguments.
pick_newest_existing() {
  best=""
  for candidate in "$@"; do
    if [ -f "$candidate" ]; then
      if [ -z "$best" ] || [ "$candidate" -nt "$best" ]; then
        best="$candidate"
      fi
    fi
  done
  if [ -n "$best" ]; then
    printf '%s\n' "$best"
    return 0
  fi
  return 1
}

# Atomically copy, optionally strip, and ad-hoc sign a Mach-O/ELF native artifact.
stage_native_artifact() {
  src="$1"
  dest="$2"
  strip_mode="$3"

  if [ "$src" = "$dest" ]; then
    return 0
  fi

  mkdir -p "$(dirname -- "$dest")"
  stage_tmp=$(mktemp "${dest}.tmp.XXXXXX")
  cp -f "$src" "$stage_tmp"
  if [ "$strip_mode" = release ] && command -v strip >/dev/null 2>&1; then
    if [ "$HOST_OS" = Darwin ]; then
      strip -x "$stage_tmp"
    else
      strip "$stage_tmp"
    fi
  fi
  if [ "$HOST_OS" = Darwin ] && command -v codesign >/dev/null 2>&1; then
    codesign --force --sign - "$stage_tmp" >/dev/null 2>&1
  fi
  chmod 755 "$stage_tmp"
  mv -f "$stage_tmp" "$dest"
}

js_build_needed() {
  entry="$PACKAGE_DIR/dist/bin/pi.js"
  if [ "$FORCE" -eq 1 ] || [ ! -f "$entry" ]; then
    return 0
  fi
  newer=$(
    find \
      "$PACKAGE_DIR/src" \
      "$PACKAGE_DIR/bin" \
      "$PACKAGE_DIR/package.json" \
      "$PACKAGE_DIR/tsconfig.json" \
      "$PACKAGE_DIR/tsconfig.build.json" \
      -newer "$entry" \
      -print \
      2>/dev/null | head -n 1
  )
  [ -n "$newer" ]
}

ensure_local_js_launcher() {
  entry="$PACKAGE_DIR/dist/bin/pi.js"
  if [ "$MODE" = reuse ] && [ "$FORCE" -eq 0 ] && [ -f "$entry" ]; then
    printf 'Reusing existing JS launcher: %s\n' "$entry" >&2
    return 0
  fi
  if [ ! -d "$PACKAGE_DIR/node_modules" ]; then
    echo "error: JavaScript dependencies are missing" >&2
    echo "run: npm install --prefix $PACKAGE_DIR" >&2
    exit 1
  fi
  if js_build_needed; then
    (
      cd "$PACKAGE_DIR"
      npm run build
    )
  else
    printf 'Reusing up-to-date JS launcher: %s\n' "$entry" >&2
  fi
}

install_daemon_binary() {
  TARGET_DIR=$(resolve_target_dir)
  mkdir -p "$INSTALL_DIR"
  DAEMON_DEST="$INSTALL_DIR/pi-daemon"
  if [ "$MODE" = reuse ]; then
    DAEMON_SRC=$(
      pick_newest_existing \
        "$TARGET_DIR/$PROFILE/pi-daemon" \
        "$TARGET_DIR/$RUST_TRIPLE/$PROFILE/pi-daemon" \
        "$TARGET_DIR/release/pi-daemon" \
        "$TARGET_DIR/debug/pi-daemon"
    ) || {
      echo "error: no existing local pi-daemon binary found to reuse" >&2
      exit 1
    }
    stage_native_artifact "$DAEMON_SRC" "$DAEMON_DEST" none
  else
    (
      cd "$ROOT"
      if [ "$PROFILE" = release ]; then
        cargo build --release -p pi-daemon-bin --bin pi-daemon
      else
        cargo build -p pi-daemon-bin --bin pi-daemon
      fi
    )
    DAEMON_SRC="$TARGET_DIR/$PROFILE/pi-daemon"
    if [ ! -f "$DAEMON_SRC" ]; then
      echo "error: cargo build did not produce $DAEMON_SRC" >&2
      exit 1
    fi
    stage_native_artifact "$DAEMON_SRC" "$DAEMON_DEST" "$PROFILE"
  fi
  printf 'Installed opt-in pi-daemon:\n'
  printf '  pi-daemon: %s\n' "$DAEMON_DEST"
  "$DAEMON_DEST" --version
}

if [ "$ONLY_DAEMON" -eq 1 ]; then
  install_daemon_binary
  exit 0
fi

INSTALL_LABEL=""
LAUNCHER_BIN_SRC=""
if [ "$MODE" = prebuilt ]; then
  REGISTRY=${PI_NPM_REGISTRY:-https://registry.npmjs.org}
  CACHE_BASE=${PI_PREBUILT_DIR:-"${XDG_DATA_HOME:-$HOME/.local/share}/pi-rs/prebuilt"}
  ROOT_PKG="@pi-rs/cli"
  PLATFORM_PKG="@pi-rs/cli-$NAPI_SUFFIX"

  EXACT_CACHE_DIR="$CACHE_BASE/${PREBUILT_SPEC}-${NAPI_SUFFIX}"
  if [ "$FORCE" -eq 0 ] \
    && printf '%s\n' "$PREBUILT_SPEC" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$' \
    && [ -f "$EXACT_CACHE_DIR/node_modules/@pi-rs/cli/dist/bin/pi.js" ] \
    && [ -f "$EXACT_CACHE_DIR/node_modules/${PLATFORM_PKG}/pi-napi.${NAPI_SUFFIX}.node" ]; then
    RESOLVED_VERSION="$PREBUILT_SPEC"
  else
    printf 'Resolving %s@%s from %s...\n' "$ROOT_PKG" "$PREBUILT_SPEC" "$REGISTRY" >&2
    RESOLVED_VERSION=$(
      npm view "${ROOT_PKG}@${PREBUILT_SPEC}" version \
        --registry="$REGISTRY" \
        "--@pi-rs:registry=$REGISTRY"
    ) || {
      echo "error: failed to resolve ${ROOT_PKG}@${PREBUILT_SPEC} from $REGISTRY" >&2
      exit 1
    }
    RESOLVED_VERSION=$(printf '%s' "$RESOLVED_VERSION" | tr -d '[:space:]')
    if [ -z "$RESOLVED_VERSION" ]; then
      echo "error: npm returned an empty version for ${ROOT_PKG}@${PREBUILT_SPEC}" >&2
      exit 1
    fi
  fi

  STAGE_DIR="$CACHE_BASE/${RESOLVED_VERSION}-${NAPI_SUFFIX}"
  NODE_ENTRY="$STAGE_DIR/node_modules/@pi-rs/cli/dist/bin/pi.js"
  NATIVE_BINDING="$STAGE_DIR/node_modules/${PLATFORM_PKG}/pi-napi.${NAPI_SUFFIX}.node"
  PREBUILT_THIN_BIN="$STAGE_DIR/node_modules/${PLATFORM_PKG}/pi"

  if [ "$FORCE" -eq 0 ] && [ -f "$NODE_ENTRY" ] && [ -f "$NATIVE_BINDING" ]; then
    printf 'Reusing cached prebuilt release %s (%s)\n' "$RESOLVED_VERSION" "$STAGE_DIR" >&2
  else
    mkdir -p "$CACHE_BASE"
    PREBUILT_TMP=$(mktemp -d "$CACHE_BASE/.stage-${RESOLVED_VERSION}.XXXXXX")
    cleanup_prebuilt() {
      rm -rf "$PREBUILT_TMP"
    }
    trap cleanup_prebuilt EXIT HUP INT TERM

    printf 'Downloading prebuilt %s@%s and %s@%s...\n' \
      "$ROOT_PKG" "$RESOLVED_VERSION" "$PLATFORM_PKG" "$RESOLVED_VERSION" >&2
    printf '{"private":true}\n' > "$PREBUILT_TMP/package.json"
    npm install \
      --prefix "$PREBUILT_TMP" \
      --no-save \
      --no-audit \
      --no-fund \
      --ignore-scripts \
      --registry="$REGISTRY" \
      "--@pi-rs:registry=$REGISTRY" \
      "${ROOT_PKG}@${RESOLVED_VERSION}" \
      "${PLATFORM_PKG}@${RESOLVED_VERSION}"

    TMP_ENTRY="$PREBUILT_TMP/node_modules/@pi-rs/cli/dist/bin/pi.js"
    TMP_BINDING="$PREBUILT_TMP/node_modules/${PLATFORM_PKG}/pi-napi.${NAPI_SUFFIX}.node"
    if [ ! -f "$TMP_ENTRY" ]; then
      echo "error: prebuilt package did not contain $TMP_ENTRY" >&2
      exit 1
    fi
    if [ ! -f "$TMP_BINDING" ]; then
      echo "error: prebuilt platform package did not contain $TMP_BINDING" >&2
      exit 1
    fi
    chmod 755 "$TMP_ENTRY"
    if [ "$HOST_OS" = Darwin ] && command -v codesign >/dev/null 2>&1; then
      codesign --force --sign - "$TMP_BINDING" >/dev/null 2>&1 || true
    fi
    rm -rf "$STAGE_DIR"
    mv "$PREBUILT_TMP" "$STAGE_DIR"
    trap - EXIT HUP INT TERM
  fi

  if [ -f "$PREBUILT_THIN_BIN" ]; then
    LAUNCHER_BIN_SRC="$PREBUILT_THIN_BIN"
  fi
  VERSION="$RESOLVED_VERSION"
  INSTALL_LABEL="prebuilt release $VERSION"
else
  TARGET_DIR=$(resolve_target_dir)
  ensure_local_js_launcher
  NODE_ENTRY="$PACKAGE_DIR/dist/bin/pi.js"
  NATIVE_BINDING="$PACKAGE_DIR/pi-napi.$NAPI_SUFFIX.node"

  if [ "$MODE" = reuse ]; then
    REUSED_SRC=""
    REUSED_PROFILE="$PROFILE"
    if [ "$PROFILE_EXPLICIT" -eq 1 ]; then
      if [ "$PROFILE" = release ]; then
        REUSED_SRC=$(
          pick_newest_existing \
            "$TARGET_DIR/release/$NATIVE_LIB_NAME" \
            "$TARGET_DIR/$RUST_TRIPLE/release/$NATIVE_LIB_NAME" \
            "$NATIVE_BINDING"
        ) || true
      else
        REUSED_SRC=$(
          pick_newest_existing \
            "$TARGET_DIR/debug/$NATIVE_LIB_NAME" \
            "$TARGET_DIR/$RUST_TRIPLE/debug/$NATIVE_LIB_NAME"
        ) || true
      fi
    else
      if REUSED_SRC=$(
        pick_newest_existing \
          "$TARGET_DIR/release/$NATIVE_LIB_NAME" \
          "$TARGET_DIR/$RUST_TRIPLE/release/$NATIVE_LIB_NAME" \
          "$NATIVE_BINDING"
      ); then
        REUSED_PROFILE=release
      elif REUSED_SRC=$(
        pick_newest_existing \
          "$TARGET_DIR/debug/$NATIVE_LIB_NAME" \
          "$TARGET_DIR/$RUST_TRIPLE/debug/$NATIVE_LIB_NAME"
      ); then
        REUSED_PROFILE=debug
      fi
    fi

    if [ -z "$REUSED_SRC" ]; then
      echo "error: no existing local native artifact found to reuse ($PROFILE)" >&2
      exit 1
    fi

    LAUNCHER_BIN_SRC=$(
      pick_newest_existing \
        "$TARGET_DIR/$REUSED_PROFILE/pi-launcher" \
        "$TARGET_DIR/$RUST_TRIPLE/$REUSED_PROFILE/pi-launcher"
    ) || {
      echo "error: no existing local pi-launcher binary found to reuse ($REUSED_PROFILE)" >&2
      echo "hint: run './scripts/install-local-pi.sh' once without --reuse" >&2
      exit 1
    }

    printf 'Reusing existing %s native artifacts: %s + %s\n' "$REUSED_PROFILE" "$LAUNCHER_BIN_SRC" "$REUSED_SRC" >&2
    STRIP_MODE=none
    if [ "$REUSED_PROFILE" = release ] && [ "$REUSED_SRC" != "$NATIVE_BINDING" ]; then
      STRIP_MODE=release
    fi
    stage_native_artifact "$REUSED_SRC" "$NATIVE_BINDING" "$STRIP_MODE"
    INSTALL_LABEL="reused local $REUSED_PROFILE build ($REUSED_SRC)"
  else
    (
      cd "$ROOT"
      if [ "$PROFILE" = release ]; then
        cargo build --release -p pi-napi -p pi-launcher
      else
        cargo build -p pi-napi -p pi-launcher
      fi
    )
    BUILT_LIB="$TARGET_DIR/$PROFILE/$NATIVE_LIB_NAME"
    LAUNCHER_BIN_SRC="$TARGET_DIR/$PROFILE/pi-launcher"
    if [ ! -f "$BUILT_LIB" ]; then
      echo "error: cargo build did not produce $BUILT_LIB" >&2
      exit 1
    fi
    if [ ! -f "$LAUNCHER_BIN_SRC" ]; then
      echo "error: cargo build did not produce $LAUNCHER_BIN_SRC" >&2
      exit 1
    fi
    stage_native_artifact "$BUILT_LIB" "$NATIVE_BINDING" "$PROFILE"
    INSTALL_LABEL="local $PROFILE build"
  fi

  VERSION=$(cd "$PACKAGE_DIR" && node -p "require('./package.json').version")
fi

if [ ! -f "$NODE_ENTRY" ]; then
  echo "error: Node launcher does not exist: $NODE_ENTRY" >&2
  exit 1
fi
if [ ! -f "$NATIVE_BINDING" ]; then
  echo "error: native binding does not exist: $NATIVE_BINDING" >&2
  exit 1
fi

mkdir -p "$INSTALL_DIR" "$LIB_DIR"

PI_RS_LAUNCHER="$INSTALL_DIR/pi-rs"
PI_LAUNCHER="$INSTALL_DIR/pi"
if [ -d "$PI_RS_LAUNCHER" ] && [ ! -L "$PI_RS_LAUNCHER" ]; then
  echo "error: launcher destination is a directory: $PI_RS_LAUNCHER" >&2
  exit 1
fi
if [ -d "$PI_LAUNCHER" ] && [ ! -L "$PI_LAUNCHER" ]; then
  echo "error: launcher destination is a directory: $PI_LAUNCHER" >&2
  exit 1
fi

if [ -n "$LAUNCHER_BIN_SRC" ]; then
  INSTALLED_NAPI="$LIB_DIR/pi-napi.$NAPI_SUFFIX.node"
  INSTALLED_JS_LINK="$LIB_DIR/pi.js"
  stage_native_artifact "$NATIVE_BINDING" "$INSTALLED_NAPI" none
  stage_native_artifact "$LAUNCHER_BIN_SRC" "$PI_RS_LAUNCHER" "$PROFILE"
  JS_LINK_TMP="$LIB_DIR/.pi.js.link.$$"
  ln -s "$NODE_ENTRY" "$JS_LINK_TMP"
  mv -f "$JS_LINK_TMP" "$INSTALLED_JS_LINK"

  LINK_TMP="$INSTALL_DIR/.pi.link.$$"
  ln -s "$PI_RS_LAUNCHER" "$LINK_TMP"
  mv -f "$LINK_TMP" "$PI_LAUNCHER"

  printf 'Installed %s (thin native launcher):\n' "$INSTALL_LABEL"
  printf '  pi-rs: %s\n' "$PI_RS_LAUNCHER"
  printf '  pi:    %s -> %s\n' "$PI_LAUNCHER" "$PI_RS_LAUNCHER"
  printf '  core:  %s\n' "$INSTALLED_NAPI"
  printf '  js:    %s -> %s\n' "$INSTALLED_JS_LINK" "$NODE_ENTRY"
else
  # Legacy fallback for prebuilt npm releases predating the thin native launcher.
  NODE_BIN=$(node -e "process.stdout.write(require('fs').realpathSync(process.execPath))")
  shell_quote() {
    printf "'"
    printf '%s' "$1" | sed "s/'/'\\\\''/g"
    printf "'"
  }
  NODE_ENTRY_QUOTED=$(shell_quote "$NODE_ENTRY")
  NATIVE_BINDING_QUOTED=$(shell_quote "$NATIVE_BINDING")
  NODE_BIN_QUOTED=$(shell_quote "$NODE_BIN")
  VERSION_QUOTED=$(shell_quote "$VERSION")
  LAUNCHER_TMP=$(mktemp "$INSTALL_DIR/.pi-rs.XXXXXX")
  LINK_TMP="$INSTALL_DIR/.pi.link.$$"
  cleanup() {
    rm -f "$LAUNCHER_TMP" "$LINK_TMP"
  }
  trap cleanup EXIT HUP INT TERM
  cat > "$LAUNCHER_TMP" <<EOF
#!/bin/sh
set -eu
pi_node_entry=$NODE_ENTRY_QUOTED
pi_native_binding=$NATIVE_BINDING_QUOTED
pi_node_bin=$NODE_BIN_QUOTED
pi_version=$VERSION_QUOTED
case "\${1:-}" in
  --version|-V)
    printf 'pi %s\n' "\$pi_version"
    exit 0
    ;;
esac
node_bin="\${PI_NODE:-}"
if [ -z "\$node_bin" ]; then
  if [ -x "\$pi_node_bin" ]; then
    node_bin="\$pi_node_bin"
  else
    node_bin="node"
  fi
fi
exec env PI_RS_NATIVE_BINDING="\$pi_native_binding" "\$node_bin" "\$pi_node_entry" "\$@"
EOF
  chmod 755 "$LAUNCHER_TMP"
  mv -f "$LAUNCHER_TMP" "$PI_RS_LAUNCHER"
  ln -s "$PI_RS_LAUNCHER" "$LINK_TMP"
  mv -f "$LINK_TMP" "$PI_LAUNCHER"
  trap - EXIT HUP INT TERM
  printf 'Installed %s (Node wrapper fallback):\n' "$INSTALL_LABEL"
  printf '  pi-rs: %s\n' "$PI_RS_LAUNCHER"
  printf '  pi:    %s -> %s\n' "$PI_LAUNCHER" "$PI_RS_LAUNCHER"
  printf '  entry: %s\n' "$NODE_ENTRY"
  printf '  NAPI:  %s\n' "$NATIVE_BINDING"
fi

"$PI_LAUNCHER" --version

if [ "$WITH_DAEMON" -eq 1 ]; then
  install_daemon_binary
fi
