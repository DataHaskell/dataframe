#!/usr/bin/env bash
# Build sdists for every dataframe package and upload them to Hackage in
# topological (deps-first) order. Versions are read straight out of each
# package's .cabal file, so this never needs manual version-string edits.
#
# Runs scripts/release.sh pre-flight checks before uploading (bound consistency,
# reexported-modules validation, cabal check, and Stackage-style post-publish
# solver simulation with --enable-tests).
#
# Auth is interactive: cabal will prompt for your Hackage username/password,
# or set a token in ~/.config/cabal/config.
#
# Usage:
#   ./upload-hackage.sh                       # sdist + upload ALL packages as CANDIDATES
#   ./upload-hackage.sh --pending             # sdist + upload only packages ahead of Hackage (candidates)
#   ./upload-hackage.sh --pending --publish   # verify + PUBLISH all pending packages (irreversible)
#   ./upload-hackage.sh --publish             # verify + PUBLISH all (irreversible on Hackage)
#   ./upload-hackage.sh --only core,csv,arrow # restrict to a subset (still topo-ordered)
#   ./upload-hackage.sh --skip-check ...      # bypass scripts/release.sh pre-flight gate
set -euo pipefail

SDIST="dist-newstyle/sdist"

# Topological order (dependencies first). Keep this in sync with all
# publishable packages in cabal.project.
ALL_PKGS=(
  dataframe-core
  dataframe-parsing
  dataframe-operations
  dataframe-csv
  dataframe-th
  dataframe-json
  dataframe-viz
  dataframe-parquet
  dataframe-csv-th
  dataframe-fastcsv
  dataframe-parquet-th
  dataframe-expr-serializer
  dataframe-hasktorch
  dataframe-lazy
  dataframe-huggingface
  dataframe-arrow-bridge
  dataframe-fusion
  dataframe-learn
  dataframe-persistent
  dataframe
  dataframe-arrow
  dataframe-liquid
)

# cabal target + .cabal file path for a package name.
cabal_target() {
  [[ "$1" == "dataframe" ]] && echo "." || echo "$1"
}
cabal_file() {
  [[ "$1" == "dataframe" ]] && echo "dataframe.cabal" || echo "$1/$1.cabal"
}
pkg_version() {
  grep -m1 -E '^version:' "$(cabal_file "$1")" | awk '{print $2}'
}

PUBLISH=""
ONLY=""
PENDING=0
SKIP_CHECK=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --publish) PUBLISH="--publish" ;;
    --pending) PENDING=1 ;;
    --skip-check) SKIP_CHECK=1 ;;
    --only) ONLY="$2"; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
  shift
done

PKGS=("${ALL_PKGS[@]}")
if [[ "$PENDING" -eq 1 ]]; then
  PENDING_LIST="$(python3 - "${ALL_PKGS[@]}" <<'PY'
import json, re, sys, urllib.request, urllib.error

def cabal_path(p):
    return "dataframe.cabal" if p == "dataframe" else f"{p}/{p}.cabal"

def local_ver(p):
    with open(cabal_path(p)) as f:
        for line in f:
            m = re.match(r"^\s*version\s*:\s*(\S+)", line, re.I)
            if m:
                return m.group(1)
    return None

def on_hackage(p):
    url = f"https://hackage.haskell.org/package/{p}/preferred"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return set(json.load(r).get("normal-version", []))
    except urllib.error.HTTPError:
        return set()

for p in sys.argv[1:]:
    v = local_ver(p)
    if v and v not in on_hackage(p):
        print(p)
PY
)"
  PKGS=()
  while IFS= read -r p; do
    [[ -n "$p" ]] && PKGS+=("$p")
  done <<< "$PENDING_LIST"
  if [[ "${#PKGS[@]}" -eq 0 ]]; then
    echo "No pending packages (all local versions are already published on Hackage)."
    exit 0
  fi
elif [[ -n "$ONLY" ]]; then
  IFS=',' read -ra WANTED <<< "$ONLY"
  PKGS=()
  for p in "${ALL_PKGS[@]}"; do
    for w in "${WANTED[@]}"; do
      [[ "$p" == "$w" || "$p" == "dataframe-$w" ]] && PKGS+=("$p")
    done
  done
fi

if [[ "$SKIP_CHECK" -eq 0 ]]; then
  echo ">>> running pre-flight release gate for: ${PKGS[*]}"
  if [[ -n "$PUBLISH" ]]; then
    scripts/release.sh "${PKGS[@]}"
  else
    SKIP_BUILD=1 scripts/release.sh "${PKGS[@]}"
  fi
fi

echo ">>> building sdists for: ${PKGS[*]}"
TARGETS=()
for p in "${PKGS[@]}"; do
  TARGETS+=("$(cabal_target "$p")")
done
cabal sdist "${TARGETS[@]}"

echo ">>> uploading ${#PKGS[@]} packages in topological order ${PUBLISH:+(PUBLISH)}${PUBLISH:-(candidates)}"
for p in "${PKGS[@]}"; do
  v="$(pkg_version "$p")"
  tarball="$SDIST/$p-$v.tar.gz"
  echo ">>> uploading $p-$v $PUBLISH"
  cabal upload $PUBLISH "$tarball"
done
echo "Done. If these were candidates, verify at https://hackage.haskell.org/packages/candidates/ then re-run with --publish."
