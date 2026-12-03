#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
export PYTHONPATH="${WORKSPACE_DIR}${PYTHONPATH:+:${PYTHONPATH}}"
export PYTHONUNBUFFERED=1

CASE="${1:-all}"
ROOT="${2:-${PARK_SOUND_ROOT:-/tmp/park-sound-demo}}"

echo "Running park_sound demo case=${CASE} root=${ROOT}"
exec python3 -m park_sound.demo --case "${CASE}" --root "${ROOT}"
