#!/usr/bin/env bash
# Fast (<0.2s, offline) static integrity checks for the multi-package
# dataframe workspace:
#   1. Inter-package version bounds admit the local sibling versions.
#   2. Every `reexported-modules` entry resolves to an `exposed-modules`
#      entry in a declared dependency.
#   3. Every publishable `dataframe*` package is listed in upload-hackage.sh.
set -euo pipefail

cd "$(dirname "$0")/.."

python3 - <<'PY'
import glob, re, sys

cabals = sorted(glob.glob("dataframe.cabal") + glob.glob("dataframe-*/dataframe-*.cabal"))

def pv(s):
    return tuple(int(x) for x in s.split("."))

def caret_upper(v):
    t = list(v) + [0, 0]
    return (t[0], t[1] + 1)

# 1. Collect local package versions and public exposed-modules
local = {}
exposed_by = {}
for path in cabals:
    text = open(path).read()
    m_name = re.search(r"^\s*name\s*:\s*(\S+)", text, re.M | re.I)
    m_ver = re.search(r"^\s*version\s*:\s*(\S+)", text, re.M | re.I)
    if not m_name or not m_ver:
        continue
    pkg, ver = m_name.group(1), m_ver.group(1)
    local[pkg] = ver

    stanzas = re.split(
        r"(?m)^(?=(?:library|foreign-library|executable|test-suite|benchmark|common|flag)\b)",
        text,
    )
    for st in stanzas:
        first = st.splitlines()[0].strip() if st.splitlines() else ""
        if first == "library":
            m = re.search(r"exposed-modules:(.*?)(?:\n\s+[a-z-]+:|\n\s+if\b|\Z)", st, re.S)
            if m:
                mods = set(re.findall(r"[A-Z][A-Za-z0-9_.]*", m.group(1)))
                exposed_by[pkg] = exposed_by.get(pkg, set()) | mods

errors = []

# Check 1: Inter-package version bounds
dep_re = re.compile(
    r"(dataframe(?:-[a-z0-9-]+)?)(?::[a-z-]+)?\s*(\^>=|>=)\s*([0-9.]+)(?:\s*&&\s*<\s*([0-9.]+))?"
)
for path in cabals:
    for lineno, raw in enumerate(open(path), 1):
        code = raw.split("--")[0]
        for m in dep_re.finditer(code):
            dep, op, lo, hi = m.groups()
            if dep not in local:
                continue
            v = pv(local[dep])
            if op == "^>=":
                lobound, hibound = pv(lo), caret_upper(pv(lo))
            else:
                lobound, hibound = pv(lo), (pv(hi) if hi else None)
            if v < lobound or (hibound and v >= hibound):
                bound = m.group(0).split(dep, 1)[1].strip()
                errors.append(
                    f"[bounds] {path}:{lineno}: requires {dep} {bound}, "
                    f"but local {dep} is {local[dep]}"
                )

# Check 2: reexported-modules resolve to exposed-modules in declared dependencies
for path in cabals:
    text = open(path).read()
    m_name = re.search(r"^\s*name\s*:\s*(\S+)", text, re.M | re.I)
    if not m_name:
        continue
    pkg = m_name.group(1)
    stanzas = re.split(
        r"(?m)^(?=(?:library|foreign-library|executable|test-suite|benchmark|common|flag)\b)",
        text,
    )
    for st in stanzas:
        first = st.splitlines()[0].strip() if st.splitlines() else ""
        if first != "library":
            continue
        deps = set(re.findall(r"\b(dataframe(?:-[a-z0-9-]+)?)\b", st))
        avail = set(exposed_by.get(pkg, set()))
        for d in deps:
            avail |= exposed_by.get(d, set())
        for m in re.finditer(
            r"reexported-modules:(.*?)(?:\n\s+[a-z-]+:|\n\s+if\b|\Z)", st, re.S
        ):
            for mod in re.findall(r"[A-Z][A-Za-z0-9_.]*", m.group(1)):
                if mod not in avail:
                    errors.append(
                        f"[reexports] {path}: reexported-module '{mod}' is not "
                        f"exported by any declared dependency"
                    )

# Check 3: upload-hackage.sh lists every publishable dataframe* package
upload_text = open("upload-hackage.sh").read()
m_pkgs = re.search(r"ALL_PKGS=\((.*?)\)", upload_text, re.S)
if m_pkgs:
    listed = set(re.findall(r"\bdataframe(?:-[a-z0-9-]+)?\b", m_pkgs.group(1)))
    missing = sorted(set(local.keys()) - listed)
    for p in missing:
        errors.append(f"[upload-hackage.sh] publishable package '{p}' missing from ALL_PKGS")

if errors:
    print("Cabal coherence check FAILED:", file=sys.stderr)
    for e in errors:
        print(f"  {e}", file=sys.stderr)
    sys.exit(1)

print(f"ok: checked {len(local)} packages (bounds, reexported-modules, upload-hackage.sh)")
PY
