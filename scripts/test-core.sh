#!/usr/bin/env bash

set -euo pipefail

pi_core_script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
pi_core_workspace=$(dirname -- "$pi_core_script_dir")

cd "$pi_core_workspace"
exec cargo test --locked \
  -p pi-core \
  -p pi-plugin \
  -p pi-provider-core \
  -p pi-agent \
  -p pi-session-core \
  -p pi-session-store \
  -p pi-session \
  -p pi-shell \
  -p pi-telemetry \
  -p pi \
  -p pi-workspace \
  -p pi-coding-tools \
  -p pi-coding \
  -p pi-plugin-prompts \
  -p pi-plugin-skills \
  "$@"
