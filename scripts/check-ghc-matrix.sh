#!/usr/bin/env bash
set -euo pipefail

# Build the CI project subset across supported GHC versions installed via ghcup.
# Usage:
#   ./scripts/check-ghc-matrix.sh                  # default: 9.6.7 9.10.3 9.12.2
#   ./scripts/check-ghc-matrix.sh 9.6.7 9.12.2     # custom GHC versions
#   TEST=1 ./scripts/check-ghc-matrix.sh           # also run tests

if [[ "$#" -gt 0 ]]; then
  GHCS=("$@")
else
  GHCS=("9.6.7" "9.10.3" "9.12.2")
fi

PROJECT_FILE="${PROJECT_FILE:-cabal.project.ci}"
OPT="${OPT:--O0}"

for ver in "${GHCS[@]}"; do
  compiler="ghc-${ver}"
  if ! command -v "$compiler" >/dev/null 2>&1; then
    echo "✗ ${compiler} not found in PATH (install with: ghcup install ghc ${ver})" >&2
    exit 1
  fi
done

for ver in "${GHCS[@]}"; do
  compiler="ghc-${ver}"
  echo "==> Checking ${compiler} (${PROJECT_FILE}, ${OPT})..."
  if [[ "${TEST:-0}" == "1" ]]; then
    cabal test -w "$compiler" --project-file="$PROJECT_FILE" "$OPT" all
  else
    cabal build -w "$compiler" --project-file="$PROJECT_FILE" "$OPT" all --enable-tests
  fi
  echo "✓ ${compiler} OK"
done

echo "✓ All GHC versions passed: ${GHCS[*]}"
