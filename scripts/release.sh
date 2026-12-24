#!/bin/bash
#
# Deterministic release gate for the dataframe multi-package project.
#
# What it does (and deliberately does NOT do): it verifies that a chosen set of
# packages can be published as a coherent set, then stops. It never uploads. The
# final step prints the exact `cabal upload --publish` commands in dependency
# order for you to run.
#
# Key gates (hardened against Stackage/Hackage release failures):
#   2a. Inter-package version-bound consistency across all local .cabal files.
#   2b. Static reexported-modules verification (catches stale re-exports like
#       removed modules before sdist/upload).
#   2c. Static PVP exposed-modules check against Hackage (blocks removing or
#       renaming exposed modules in a non-major A.B bump).
#   3.  Clean local build + full test suite.
#   4/5. `cabal check` + `cabal sdist` for every release-set package.
#   6a. Fresh `cabal update` + post-publish Stackage-style resolution simulation
#       (`--dry-run --enable-tests`) combining freshly unpacked release-set
#       sdists with ALL other Hackage-published dataframe-* packages.
#   6b. Post-publish build (`cabal build --enable-tests probe-build <release>`)
#       compiling BOTH the unpacked release sdists AND all other published
#       Hackage siblings against them (unless SKIP_BUILD=1).
#   6c. Reverse-compatibility build for non-major (same A.B) bumps: compiles
#       already-published Hackage versions of siblings that are also in the
#       release set against the non-major-bumped sdists to catch PVP breaks.
#
# Usage:
#   scripts/release.sh                                   # report pending packages, then stop
#   scripts/release.sh --pending                         # verify all pending packages
#   scripts/release.sh dataframe-operations dataframe    # verify exactly this set
#   PROJECT=cabal.project scripts/release.sh <pkgs...>   # build/test against a different project
#   SKIP_BUILD=1 scripts/release.sh <pkgs...>            # skip the slow build+test
#
# Env:
#   PROJECT      cabal project file for local build/test  (default: cabal.project.ci)
#   SKIP_BUILD   if set, skip local build/test and sdist build (still runs solver + static checks)
#   SKIP_UPDATE  if set, skip `cabal update` before Step 6

set -euo pipefail

cd "$(dirname "$0")/.."
ROOT="$(pwd)"
PROJECT="${PROJECT:-cabal.project.ci}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

note()  { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
ok()    { printf '\033[1;32m  ok\033[0m %s\n' "$*"; }
die()   { printf '\033[1;31mFAIL\033[0m %s\n' "$*" >&2; exit 1; }

# Every publishable package: the meta (./dataframe.cabal) plus each satellite.
# Globbed so a new satellite is picked up automatically; the glob only matches
# top-level satellite cabals, not nested dist-newstyle vendored ones.
CABALS=( "$ROOT/dataframe.cabal" "$ROOT"/dataframe-*/dataframe-*.cabal )

# bash 3.2 (macOS) mishandles heredocs nested inside $(...), so the Python
# helpers are written to files up front and invoked by path.
cat > "$WORK/inventory.py" <<'PY'
# For each cabal path arg, print:
#   name<TAB>ver<TAB>path<TAB>ahead<TAB>onhackage<TAB>haslib<TAB>latest_hackage
from concurrent.futures import ThreadPoolExecutor
import json, re, sys, urllib.request, urllib.error

def pv(s):
    return tuple(int(x) for x in s.split("."))

def field(path, key):
    with open(path) as f:
        for line in f:
            m = re.match(rf'^\s*{key}\s*:\s*(\S+)', line, re.I)
            if m: return m.group(1).strip()
    return None

def has_public_lib(path):
    with open(path) as f:
        for line in f:
            if re.match(r'^library\s*$', line):
                return True
    return False

def published(name):
    url = f"https://hackage.haskell.org/package/{name}/preferred"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return set(json.load(r).get("normal-version", [])), True
    except urllib.error.HTTPError as e:
        return set(), (e.code != 404)
    except Exception:
        return set(), True  # network error: assume exists, don't mislabel as new

def check_one(path):
    name, ver = field(path, "name"), field(path, "version")
    if not name or not ver:
        return None
    vers, exists = published(name)
    publib = 'yes' if has_public_lib(path) else 'no'
    latest = max(vers, key=pv) if vers else "-"
    return f"{name}\t{ver}\t{path}\t{'yes' if ver not in vers else 'no'}\t{'yes' if exists else 'no'}\t{publib}\t{latest}"

with ThreadPoolExecutor(max_workers=12) as pool:
    for line in pool.map(check_one, sys.argv[1:]):
        if line:
            print(line)
PY

cat > "$WORK/bounds.py" <<'PY'
# Assert every inter-package dependency admits the local version of its sibling.
import re, sys

def pv(s): return tuple(int(x) for x in s.split('.'))
def caret_upper(v):
    t = list(v) + [0, 0]; return (t[0], t[1] + 1)

local = {}
for path in sys.argv[1:]:
    name = ver = None
    with open(path) as f:
        for line in f:
            m = re.match(r'^\s*name\s*:\s*(\S+)', line, re.I)
            if m: name = m.group(1)
            m = re.match(r'^\s*version\s*:\s*(\S+)', line, re.I)
            if m: ver = m.group(1)
    if name and ver: local[name] = ver

dep_re = re.compile(r'(dataframe[-a-z]*)(?::[a-z-]+)?\s*(\^>=|>=)\s*([0-9.]+)(?:\s*&&\s*<\s*([0-9.]+))?')
bad = []
for path in sys.argv[1:]:
    text = open(path).read()
    for m in dep_re.finditer(text):
        dep, op, lo, hi = m.groups()
        if dep not in local: continue
        v = pv(local[dep])
        if op == '^>=':
            lobound, hibound = pv(lo), caret_upper(pv(lo))
        else:
            lobound, hibound = pv(lo), (pv(hi) if hi else None)
        if v < lobound or (hibound and v >= hibound):
            bad.append(f"  {path.split('/')[-1]}: requires {dep} {m.group(0).split(dep,1)[1].strip()} "
                       f"but local {dep} is {local[dep]}")
if bad:
    print("Version-bound conflicts:"); print("\n".join(sorted(set(bad)))); sys.exit(1)
print("  all inter-package bounds admit the local sibling versions")
PY

cat > "$WORK/reexports.py" <<'PY'
# Assert every reexported-modules entry in every public library is actually
# exported by one of its declared build-depends siblings.
import re, sys

exposed_by = {}
for path in sys.argv[1:]:
    text = open(path).read()
    m_name = re.search(r'^\s*name\s*:\s*(\S+)', text, re.M | re.I)
    if not m_name: continue
    pkg = m_name.group(1)
    stanzas = re.split(r'(?m)^(?=(?:library|foreign-library|executable|test-suite|benchmark|common|flag)\b)', text)
    for st in stanzas:
        first = st.splitlines()[0].strip() if st.splitlines() else ""
        if first == "library":
            m = re.search(r'exposed-modules:(.*?)(?:\n\s+[a-z-]+:|\n\s+if\b|\Z)', st, re.S)
            if m:
                mods = set(re.findall(r'[A-Z][A-Za-z0-9_.]*', m.group(1)))
                exposed_by[pkg] = exposed_by.get(pkg, set()) | mods

bad = []
for path in sys.argv[1:]:
    text = open(path).read()
    m_name = re.search(r'^\s*name\s*:\s*(\S+)', text, re.M | re.I)
    if not m_name: continue
    pkg = m_name.group(1)
    stanzas = re.split(r'(?m)^(?=(?:library|foreign-library|executable|test-suite|benchmark|common|flag)\b)', text)
    for st in stanzas:
        first = st.splitlines()[0].strip() if st.splitlines() else ""
        if first != "library": continue
        deps = set(re.findall(r'\b(dataframe(?:-[a-z0-9-]+)?)\b', st))
        avail = set(exposed_by.get(pkg, set()))
        for d in deps:
            avail |= exposed_by.get(d, set())
        for m in re.finditer(r'reexported-modules:(.*?)(?:\n\s+[a-z-]+:|\n\s+if\b|\Z)', st, re.S):
            for mod in re.findall(r'[A-Z][A-Za-z0-9_.]*', m.group(1)):
                if mod not in avail:
                    bad.append(f"  {pkg}: reexported-module '{mod}' is not exported by any dependency")
if bad:
    print("Broken reexported-modules:"); print("\n".join(bad)); sys.exit(1)
print("  all reexported-modules resolve to exposed modules in dependencies")
PY

cat > "$WORK/pvp.py" <<'PY'
# Static PVP check against Hackage:
# For each package in RELEASE_SET already on Hackage whose major version (A.B)
# did not increase from its latest Hackage release, fetch the Hackage .cabal
# and assert no public exposed-modules were removed or renamed.
# Also writes non-major-bumped package names to argv[2] for Step 6c.
from concurrent.futures import ThreadPoolExecutor
import re, sys, urllib.request

def pv(s):
    return tuple(int(x) for x in s.split("."))

def major(s):
    t = list(pv(s)) + [0, 0]
    return (t[0], t[1])

def extract_exposed(text):
    mods = set()
    stanzas = re.split(
        r'(?m)^(?=(?:library|foreign-library|executable|test-suite|benchmark|common|flag)\b)',
        text,
    )
    for st in stanzas:
        first = st.splitlines()[0].strip() if st.splitlines() else ""
        if first == "library":
            m = re.search(r'exposed-modules:(.*?)(?:\n\s+[a-z-]+:|\n\s+if\b|\Z)', st, re.S)
            if m:
                for line in m.group(1).splitlines():
                    code = line.split("--")[0]
                    mods.update(re.findall(r'[A-Z][A-Za-z0-9_.]*', code))
    return mods

inv = {}
for l in open(sys.argv[1]).read().splitlines():
    if not l.strip(): continue
    n, v, p, ahead, onh, haslib, latest = l.split("\t")
    inv[n] = (v, p, ahead, onh, haslib, latest)

rel = []
for l in sys.stdin.read().splitlines():
    if not l.strip(): continue
    n, v, p = l.split("\t")
    rel.append((n, v, p))

non_major = []
to_check = []
for n, v, p in rel:
    if n not in inv: continue
    _, _, _, onh, haslib, latest = inv[n]
    if onh != "yes" or latest == "-" or haslib != "yes":
        continue
    if major(v) == major(latest) and pv(v) != pv(latest):
        non_major.append((n, v, latest))
        to_check.append((n, v, p, latest))

with open(sys.argv[2], "w") as out:
    for n, v, latest in non_major:
        out.write(f"{n}\t{v}\t{latest}\n")

def check_one(item):
    n, v, p, latest = item
    url = f"https://hackage.haskell.org/package/{n}-{latest}/{n}.cabal"
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            old_text = r.read().decode("utf-8", errors="replace")
    except Exception as e:
        return f"  {n}: could not fetch Hackage .cabal for {n}-{latest} ({e})"
    old_mods = extract_exposed(old_text)
    new_mods = extract_exposed(open(p).read())
    removed = sorted(old_mods - new_mods)
    if removed:
        maj = major(v)
        next_maj = f"{maj[0]}.{maj[1] + 1}.0.0"
        return (
            f"  {n} {latest} -> {v} removed exposed-modules in a non-major bump: "
            f"{', '.join(removed)}\n"
            f"    Fix: restore the module(s) or bump major version to {next_maj}"
        )
    return None

errors = []
with ThreadPoolExecutor(max_workers=8) as pool:
    for err in pool.map(check_one, to_check):
        if err:
            errors.append(err)

if errors:
    print("PVP exposed-modules violations:")
    print("\n".join(errors))
    sys.exit(1)
print(f"  checked {len(to_check)} non-major update(s) against Hackage exposed-modules")
PY

cat > "$WORK/probedeps.py" <<'PY'
# Build a Stackage-style dependency list for probe.cabal:
#   - Every package in RELEASE_SET (with a public library) pinned to == ver.
#   - Every OTHER Hackage-published dataframe-* package (with a public library,
#     excluding optional non-Stackage bindings) included unpinned so the solver
#     and compiler verify the whole family coexists.
# Usage: probedeps.py <inventory.tsv> [--build]
import sys

inv_lines = [l for l in open(sys.argv[1]).read().splitlines() if l.strip()]
build_mode = "--build" in sys.argv[2:]
rel_lines = [l for l in sys.stdin.read().splitlines() if l.strip()]

rel_vers = {}
for l in rel_lines:
    n, v, _ = l.split("\t")
    rel_vers[n] = v

# Packages with external non-Hackage/C/Rust deps excluded from probe.
EXCLUDE = set()
if build_mode:
    EXCLUDE |= {"dataframe-arrow", "dataframe-fusion"}

deps = []
for l in inv_lines:
    n, v, _p, _ahead, onhackage, haslib, _latest = l.split("\t")
    if haslib != "yes" or n in EXCLUDE:
        continue
    if n in rel_vers:
        deps.append(f"{n} == {rel_vers[n]}")
    elif onhackage == "yes":
        deps.append(n)

print(", ".join(deps))
PY

cat > "$WORK/revcompat.py" <<'PY'
# For Step 6c: find already-published Hackage siblings that are ALSO in
# RELEASE_SET (so Step 6b used their new local version instead of Hackage)
# whose latest Hackage .cabal depends on one of the non-major-bumped packages
# with bounds admitting the new version.
from concurrent.futures import ThreadPoolExecutor
import re, sys, urllib.request

def pv(s): return tuple(int(x) for x in s.split("."))
def caret_upper(v):
    t = list(v) + [0, 0]; return (t[0], t[1] + 1)

inv = {}
for l in open(sys.argv[1]).read().splitlines():
    if not l.strip(): continue
    n, v, p, ahead, onh, haslib, latest = l.split("\t")
    inv[n] = (v, p, ahead, onh, haslib, latest)

non_major = {}
for l in open(sys.argv[2]).read().splitlines():
    if not l.strip(): continue
    n, v, latest = l.split("\t")
    non_major[n] = (v, latest)

rel_pkgs = set()
for l in sys.stdin.read().splitlines():
    if not l.strip(): continue
    n, _v, _p = l.split("\t")
    rel_pkgs.add(n)

EXCLUDE = {"dataframe-arrow", "dataframe-fusion"}
candidates = []
for n in sorted(rel_pkgs):
    if n in non_major or n in EXCLUDE or n not in inv:
        continue
    _, _, _, onh, haslib, latest = inv[n]
    if onh == "yes" and haslib == "yes" and latest != "-":
        candidates.append((n, latest))

dep_re = re.compile(
    r'(dataframe(?:-[a-z0-9-]+)?)(?::[a-z-]+)?\s*(\^>=|>=)\s*([0-9.]+)(?:\s*&&\s*<\s*([0-9.]+))?'
)

def admits_any_non_major(item):
    n, latest = item
    url = f"https://hackage.haskell.org/package/{n}-{latest}/{n}.cabal"
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            text = r.read().decode("utf-8", errors="replace")
    except Exception:
        return None
    for raw in text.splitlines():
        code = raw.split("--")[0]
        for m in dep_re.finditer(code):
            dep, op, lo, hi = m.groups()
            if dep not in non_major:
                continue
            new_v = pv(non_major[dep][0])
            lobound = pv(lo)
            hibound = caret_upper(pv(lo)) if op == "^>=" else (pv(hi) if hi else None)
            if new_v >= lobound and (hibound is None or new_v < hibound):
                return f"{n} == {latest}"
    return None

matched = []
with ThreadPoolExecutor(max_workers=8) as pool:
    for res in pool.map(admits_any_non_major, candidates):
        if res:
            matched.append(res)

print(", ".join(matched))
PY

cat > "$WORK/topo.py" <<'PY'
# argv[1] = RELEASE_SET text; argv[2:] = all cabal paths. Print upload order.
import re, sys
rel = {}
for line in sys.argv[1].strip().splitlines():
    n, v, p = line.split("\t"); rel[n] = (v, p)
dep_re = re.compile(r'(dataframe[-a-z]*)(?::[a-z-]+)?\s*\^?>=')
deps = {n: set() for n in rel}
for n, (v, p) in rel.items():
    for m in dep_re.finditer(open(p).read()):
        d = m.group(1)
        if d in rel and d != n: deps[n].add(d)
order, seen = [], set()
def visit(n):
    if n in seen: return
    seen.add(n)
    for d in sorted(deps[n]): visit(d)
    order.append(n)
for n in sorted(rel): visit(n)
print()
for n in order:
    print(f"    cabal upload --publish dist-newstyle/sdist/{n}-{rel[n][0]}.tar.gz")
PY

# ---------------------------------------------------------------------------
# 1. Determine the release set.
#    No args   -> print pending packages (local version ahead of Hackage), stop.
#    --pending -> release every package whose local version is ahead of Hackage.
#    Args      -> release exactly those packages.
# ---------------------------------------------------------------------------
note "1. Determining release set"
INVENTORY="$(python3 "$WORK/inventory.py" "${CABALS[@]}")"
printf '%s\n' "$INVENTORY" > "$WORK/inventory.tsv"

if [ "$#" -eq 0 ]; then
    printf '\nNo release set given. Pending packages (local version ahead of Hackage):\n\n'
    echo "$INVENTORY" | awk -F'\t' '$4=="yes" && $5=="yes"{printf "    %-26s %s   (update to published package)\n",$1,$2}'
    echo "$INVENTORY" | awk -F'\t' '$4=="yes" && $5=="no" {printf "    %-26s %s   (NEVER published — first upload)\n",$1,$2}'
    printf '\nRe-run with --pending or the explicit set you intend to release, e.g.:\n'
    printf '    scripts/release.sh --pending\n'
    printf '    scripts/release.sh dataframe-operations dataframe-parquet dataframe-th dataframe\n\n'
    exit 0
fi

RELEASE_SET=""
if [ "$#" -eq 1 ] && [ "$1" = "--pending" ]; then
    RELEASE_SET="$(echo "$INVENTORY" | awk -F'\t' '$4=="yes"{print $1"\t"$2"\t"$3}')"
    [ -n "$RELEASE_SET" ] || die "no pending packages (all local versions are already on Hackage)"
elif [ "$#" -eq 1 ] && [ "$1" = "--if-pending" ]; then
    RELEASE_SET="$(echo "$INVENTORY" | awk -F'\t' '$4=="yes"{print $1"\t"$2"\t"$3}')"
    if [ -z "$RELEASE_SET" ]; then
        ok "no pending packages ahead of Hackage; skipping post-publish resolution check"
        exit 0
    fi
else
    for want in "$@"; do
        line="$(echo "$INVENTORY" | awk -F'\t' -v n="$want" '$1==n{print $1"\t"$2"\t"$3}')"
        [ -n "$line" ] || die "unknown package '$want' (not a local dataframe package)"
        RELEASE_SET="${RELEASE_SET}${line}
"
    done
fi
RELEASE_SET="$(printf '%s' "$RELEASE_SET" | sed '/^[[:space:]]*$/d')"
echo "$RELEASE_SET" | while IFS=$'\t' read -r n v _; do printf '    release: %-26s %s\n' "$n" "$v"; done

# ---------------------------------------------------------------------------
# 2. Static invariants (fast, runs before anything slow).
# ---------------------------------------------------------------------------
note "2a. Checking inter-package version-bound consistency"
python3 "$WORK/bounds.py" "${CABALS[@]}" || die "bound invariants violated (see above)"
ok "bound invariants hold"

note "2b. Checking reexported-modules across public libraries"
python3 "$WORK/reexports.py" "${CABALS[@]}" || die "reexported-modules check failed (see above)"
ok "reexported-modules valid"

note "2c. Checking PVP exposed-modules against Hackage (non-major bumps)"
printf '%s\n' "$RELEASE_SET" | python3 "$WORK/pvp.py" "$WORK/inventory.tsv" "$WORK/non_major.tsv" \
    || die "PVP exposed-modules check failed (see above)"
ok "PVP exposed-modules check passed"

# ---------------------------------------------------------------------------
# 3. Clean build + full test suite (proves the new local set compiles & is green).
# ---------------------------------------------------------------------------
if [ -n "${SKIP_BUILD:-}" ]; then
    note "3. Build + test  (SKIPPED via SKIP_BUILD)"
else
    note "3. Clean build + test  (--project-file=$PROJECT)"
    cabal --project-file="$PROJECT" build all 2>&1 | tail -3 || die "build failed"
    cabal --project-file="$PROJECT" test  all 2>&1 | tail -8 || die "tests failed"
    ok "build + tests green"
fi

# ---------------------------------------------------------------------------
# 4/5. cabal check + sdist for each release-set package.
# ---------------------------------------------------------------------------
note "4/5. cabal check + sdist for each release-set package"
SDIST_DIR="$WORK/sdist"
mkdir -p "$SDIST_DIR"
SDIST_TARGETS=()
while IFS=$'\t' read -r name ver path; do
    [ -n "$name" ] || continue
    ( cd "$(dirname "$path")" && cabal check ) || die "cabal check failed for $name"
    if [ "$name" = "dataframe" ]; then
        SDIST_TARGETS+=( "." )
    else
        SDIST_TARGETS+=( "$name" )
    fi
done <<<"$RELEASE_SET"

cabal sdist --project-file=cabal.project --output-directory "$SDIST_DIR" "${SDIST_TARGETS[@]}" >/dev/null 2>&1 \
    || die "cabal sdist failed"

while IFS=$'\t' read -r name ver _; do
    [ -n "$name" ] || continue
    [ -f "$SDIST_DIR/${name}-${ver}.tar.gz" ] \
        || die "sdist ${name}-${ver}.tar.gz not produced — is $name listed in cabal.project?"
    ok "checked + sdist'd $name-$ver"
done <<<"$RELEASE_SET"

# ---------------------------------------------------------------------------
# 6. Post-publish Stackage-style resolution & sdist build simulation.
#    Release-set packages come from the freshly built sdists; every other
#    published dataframe-* sibling resolves from the live Hackage index.
#    `--enable-tests` ensures test-suite bounds & compilation are checked too.
# ---------------------------------------------------------------------------
if [ -z "${SKIP_UPDATE:-}" ]; then
    note "6. Updating Hackage index (cabal update)"
    cabal update >/dev/null 2>&1 || die "cabal update failed"
    ok "Hackage index up to date"
fi

note "6a. Post-publish Stackage-style resolution simulation (with --enable-tests)"
SIM="$WORK/sim"
mkdir -p "$SIM/pkgs"
PKG_LINES=""
SIM_BUILD_PKGS=()
while IFS=$'\t' read -r name ver _; do
    [ -n "$name" ] || continue
    tar -xzf "$SDIST_DIR/${name}-${ver}.tar.gz" -C "$SIM/pkgs"
    PKG_LINES="${PKG_LINES}    pkgs/${name}-${ver}/
"
    # Skip packages requiring external C/Rust libs during local sdist build
    case "$name" in
        dataframe-arrow|dataframe-fusion) ;;
        *) SIM_BUILD_PKGS+=( "${name}" ) ;;
    esac
done <<<"$RELEASE_SET"

PROBE_DEPS="$(printf '%s\n' "$RELEASE_SET" | python3 "$WORK/probedeps.py" "$WORK/inventory.tsv")"
PROBE_BUILD_DEPS="$(printf '%s\n' "$RELEASE_SET" | python3 "$WORK/probedeps.py" "$WORK/inventory.tsv" --build)"
cat > "$SIM/probe.cabal" <<EOF
cabal-version: 3.0
name: probe
version: 0
build-type: Simple
library
  default-language: Haskell2010
  build-depends: base, $PROBE_DEPS
library probe-build
  default-language: Haskell2010
  build-depends: base, $PROBE_BUILD_DEPS
EOF
cat > "$SIM/cabal.project" <<EOF
packages: .
$PKG_LINES
-- Workaround for GHC 9.12.2 bug #25771 (cmmMachOpFoldM: MO_WF_Bitcast W64)
-- triggered when compiling geometry-simple (transitive dep of duckdb-simple)
-- with optimizations enabled.
package geometry-simple
    optimization: False
EOF

( cd "$SIM" && cabal build --dry-run --enable-tests all 2>&1 ) | tee "$SIM/plan.txt" | grep -E "dataframe|Error|Could not" || true
if grep -qiE "could not resolve|Error:|rejecting:" "$SIM/plan.txt"; then
    die "post-publish resolution FAILED — publishing this set would break Hackage/Stackage"
fi
ok "post-publish world resolves cleanly (including all published siblings & tests)"

if [ -n "${SKIP_BUILD:-}" ]; then
    note "6b. Post-publish sdist + Hackage sibling compile  (SKIPPED via SKIP_BUILD)"
else
    note "6b. Compiling unpacked release sdists + all published Hackage siblings"
    if ! ( cd "$SIM" && cabal build --enable-tests probe:lib:probe-build "${SIM_BUILD_PKGS[@]}" >"$SIM/build.log" 2>&1 ); then
        tail -60 "$SIM/build.log" >&2
        die "post-publish build FAILED — unpacked sdists or published Hackage siblings do not compile together"
    fi
    ok "all unpacked release sdists + published Hackage siblings compile cleanly"

    # 6c. Reverse-compatibility check for non-major bumps: even if a sibling is
    # also in RELEASE_SET, its previously published Hackage version still has
    # bounds admitting a non-major bump and must still compile against it.
    if [ -s "$WORK/non_major.tsv" ]; then
        REV_SIBLINGS="$(printf '%s\n' "$RELEASE_SET" | python3 "$WORK/revcompat.py" "$WORK/inventory.tsv" "$WORK/non_major.tsv")"
        if [ -n "$REV_SIBLINGS" ]; then
            note "6c. Reverse-compat build: Hackage siblings vs non-major-bumped sdists"
            REV="$WORK/revcompat"
            mkdir -p "$REV/pkgs"
            REV_PKG_LINES=""
            REV_PIN_DEPS=""
            while IFS=$'\t' read -r name ver _; do
                [ -n "$name" ] || continue
                tar -xzf "$SDIST_DIR/${name}-${ver}.tar.gz" -C "$REV/pkgs"
                REV_PKG_LINES="${REV_PKG_LINES}    pkgs/${name}-${ver}/
"
                REV_PIN_DEPS="${REV_PIN_DEPS}, ${name} == ${ver}"
            done < "$WORK/non_major.tsv"
            cat > "$REV/revcompat.cabal" <<EOF
cabal-version: 3.0
name: revcompat
version: 0
build-type: Simple
library
  default-language: Haskell2010
  build-depends: base${REV_PIN_DEPS}, ${REV_SIBLINGS}
EOF
            cat > "$REV/cabal.project" <<EOF
packages: .
$REV_PKG_LINES
EOF
            echo "    checking Hackage siblings: $REV_SIBLINGS"
            if ! ( cd "$REV" && cabal build revcompat >"$REV/build.log" 2>&1 ); then
                tail -60 "$REV/build.log" >&2
                die "reverse-compat build FAILED — a non-major bump breaks already-published Hackage siblings (bump A.B major version instead)"
            fi
            ok "already-published Hackage siblings compile against non-major-bumped sdists"
        fi
    fi
fi

# ---------------------------------------------------------------------------
# 7. Topological upload order + commands. STOP here (no upload).
# ---------------------------------------------------------------------------
note "7. Upload order (dependencies first) — run these yourself, then tag the release"
python3 "$WORK/topo.py" "$RELEASE_SET" "${CABALS[@]}"
printf '\n    (sdists are regenerated by `cabal sdist all`; the paths above are under dist-newstyle/sdist/)\n'

note "Verification complete. Nothing was uploaded."
