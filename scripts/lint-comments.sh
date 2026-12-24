#!/usr/bin/env bash
set -euo pipefail

# Fail if a `--` comment runs longer than MAX_LINES, any comment is wider than
# WIDTH, or a {- -} block comment (Haddock included) is used.
# Usage: ./scripts/lint-comments.sh [--fix] [--max-lines N] [--width W] [paths...]
# Haddock counts like any comment. Only pragmas and `-- *` headings are
# exempt. Section banners (`-- -----` rulers, `-- Title -----`) are errors.

MAX_LINES=1
WIDTH=80
FIX_MODE=false
PATHS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --fix) FIX_MODE=true; shift ;;
    --max-lines) MAX_LINES="$2"; shift 2 ;;
    --width) WIDTH="$2"; shift 2 ;;
    *) PATHS+=("$1"); shift ;;
  esac
done

cd "$(dirname "$0")/.."

if [[ ${#PATHS[@]} -eq 0 ]]; then
  PATHS=(src app tests benchmark examples dataframe-*)
fi

mapfile -t files < <(find "${PATHS[@]}" -name dist-newstyle -prune -o -name '*.hs' -print | sort)

check() {
  # C locale: count bytes so the UTF-8 continuation-byte regex below is valid
  # (gawk in a UTF-8 locale rejects it as an invalid collation character).
  LC_ALL=C awk -v max="$MAX_LINES" -v width="$WIDTH" -v gha="${GITHUB_ACTIONS:-}" '
    # One finding: location, what is wrong, the source line, how to fix it.
    function report(line, last, title, msg, src, fix,   loc) {
      loc = (last > line) ? line "-" last : line
      printf "%s:%s: %s\n", FILENAME, loc, msg
      if (src != "") printf "    | %s\n", src
      printf "    fix: %s\n\n", fix
      if (gha == "true")
        printf "::error file=%s,line=%d,endLine=%d,title=%s::%s. Fix: %s\n", \
          FILENAME, line, (last > line ? last : line), title, msg, fix
      problems++
      if (!(FILENAME in seen)) { seen[FILENAME] = 1; nfiles++ }
    }
    function flush() {
      if (lines > 0 && !(haddock == 2) && lines > max)
        report(start, start + span - 1, "Multi-line comment", \
          sprintf("%d-line -- comment; comments must fit on %d line(s)", lines, max), \
          first, "condense it to one line, or delete it if the code says it already")
      lines = 0; haddock = 0
    }
    FNR == 1 { flush(); depth = 0 }
    {
      code = $0; gsub(/"([^"\\]|\\.)*"/, "\"\"", code)
      chars = $0; gsub(/[\200-\277]/, "", chars)
      if (length(chars) > width && code ~ /--|\{-/)
        report(FNR, FNR, "Comment too wide", \
          sprintf("comment line is %d columns; the limit is %d", length(chars), width), \
          $0, sprintf("shorten the text so the line ends by column %d", width))
    }
    # Section banners: rulers like `-- -----` or titles like `-- Name -----`.
    /^[ \t]*--[ \t]*[-=][-=][-=][-=]+[ \t]*$/ || /^[ \t]*--[ \t]+[^-= \t].*[ \t][-=][-=][-=][-=]+[ \t]*$/ {
      report(FNR, FNR, "Section banner", "section banner comments are not allowed", \
        $0, "delete it, or use a Haddock heading: -- * Title")
    }
    # Inside a {- -} block: track nesting, report when it closes.
    depth > 0 {
      n = gsub(/\{-/, "&"); m = gsub(/-\}/, "&"); depth += n - m
      if (depth <= 0) {
        depth = 0
        if (!pragma)
          report(bstart, FNR, "Block comment", \
            sprintf("%d-line {- -} block comment; only one-line -- comments are allowed", FNR - bstart + 1), \
            bfirst, (bhaddock ? "replace it with a single -- | line" : "replace it with a single -- line"))
      }
      next
    }
    # Block comment opens on this line (ignore ones that also close on it).
    /\{-/ {
      flush()
      line = $0
      n = gsub(/\{-/, "&", line); m = gsub(/-\}/, "&", line)
      if (n > m) {
        depth = n - m; bstart = FNR; bfirst = $0
        bhaddock = ($0 ~ /\{-[ \t]*[|^$*]/); pragma = ($0 ~ /\{-#/)
      } else if ($0 !~ /\{-#/) {
        report(FNR, FNR, "Block comment", \
          "{- -} block comment; only one-line -- comments are allowed", \
          $0, "rewrite it as a -- comment (on its own line, or at the end of the line)")
      }
      next
    }
    # `--` line comments: consecutive comment-only lines form one comment.
    /^[ \t]*--/ {
      if (lines == 0) {
        start = FNR; span = 0; first = $0
        haddock = ($0 ~ /^[ \t]*--[ \t]*\*/) ? 2 : 0
      }
      span = FNR - start + 1
      if ($0 !~ /^[ \t]*--[-= \t]*$/) lines++
      next
    }
    { flush() }
    END {
      flush()
      if (problems) printf "%d problem(s) in %d file(s).\n", problems, nfiles
      exit (problems > 0)
    }
  ' "$@"
}

fix_files() {
  python3 - "$MAX_LINES" "$WIDTH" "$@" <<'PY'
import re, sys

max_lines = int(sys.argv[1])
width = int(sys.argv[2])
files = sys.argv[3:]

BANNER_RULER = re.compile(r'^[ \t]*--[ \t]*[-=]{4,}[ \t]*$')
BANNER_TITLE = re.compile(r'^([ \t]*--[ \t]+)(.+?)[ \t]+[-=]{4,}[ \t]*$')
COMMENT_ONLY = re.compile(r'^([ \t]*)--(.*)$')
HADDOCK_HEAD = re.compile(r'^[ \t]*--[ \t]*\*')

def trim_to_width(prefix, text, limit):
    text = re.sub(r'\s+', ' ', text).strip()
    if not text:
        return prefix.rstrip()
    full = prefix + text
    if len(full) <= limit:
        return full
    avail = limit - len(prefix)
    if avail <= 0:
        return prefix.rstrip()
    cut = text[:avail].rstrip()
    if ' ' in cut and len(text) > avail and text[avail] != ' ':
        cand = cut.rsplit(' ', 1)[0].rstrip(' ,;:-')
        if cand:
            cut = cand
    return prefix + cut

def strip_strings(s):
    return re.sub(r'"([^"\\]|\\.)*"', lambda m: '"' + ' ' * (len(m.group(0)) - 2) + '"', s)

def find_inline_comment(line):
    masked = strip_strings(line)
    idx = masked.find('--')
    return idx if idx >= 0 else None

def fix_one(path):
    with open(path, 'r', encoding='utf-8') as f:
        orig = f.read()
    lines = orig.splitlines()
    out = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]

        # 1. Section banners
        if BANNER_RULER.match(line):
            i += 1
            continue
        m_title = BANNER_TITLE.match(line)
        if m_title:
            out.append(trim_to_width(m_title.group(1), m_title.group(2), width))
            i += 1
            continue

        # 2. Block comments {- ... -} (skip pragmas {-# ... #-})
        masked = strip_strings(line)
        if '{-' in masked and '{-#' not in masked:
            opens = masked.count('{-')
            closes = masked.count('-}')
            if opens > closes:
                depth = opens - closes
                start_line = line
                indent = re.match(r'^([ \t]*)', start_line).group(1)
                bhaddock = bool(re.search(r'\{-[ \t]*[|^$*]', start_line))
                hprefix = '-- | ' if bhaddock else '-- '
                chunks = [re.sub(r'^.*?\{-[ \t]*[|^$*]?', '', start_line)]
                i += 1
                while i < n and depth > 0:
                    cur = lines[i]
                    cm = strip_strings(cur)
                    depth += cm.count('{-') - cm.count('-}')
                    if depth <= 0:
                        chunks.append(re.sub(r'-\}.*$', '', cur))
                    else:
                        chunks.append(cur)
                    i += 1
                body = ' '.join(c.strip().lstrip('*- ').strip() for c in chunks if c.strip())
                if body:
                    out.append(trim_to_width(indent + hprefix, body, width))
                continue
            else:
                # Single-line {- ... -}
                m_sole = re.match(r'^([ \t]*)\{-[ \t]*([|^$*]?)[ \t]*(.*?)[ \t]*-\}[ \t]*$', line)
                if m_sole:
                    indent, hmark, body = m_sole.groups()
                    pref = f"{indent}-- {hmark} " if hmark else f"{indent}-- "
                    out.append(trim_to_width(pref, body, width))
                else:
                    # Inline {- ... -}: move to trailing -- if at end, else remove
                    m_end = re.match(r'^(.*?)[ \t]*\{-[ \t]*(.*?)[ \t]*-\}[ \t]*$', line)
                    if m_end and '{-' not in strip_strings(m_end.group(1)):
                        code_part, body = m_end.group(1).rstrip(), m_end.group(2)
                        if len(code_part) + 4 <= width:
                            out.append(trim_to_width(code_part + ' -- ', body, width))
                        else:
                            out.append(code_part)
                    else:
                        cleaned = re.sub(r'[ \t]*\{-.*?-\}[ \t]*', ' ', line).rstrip()
                        out.append(cleaned)
                i += 1
                continue

        # 3. Consecutive standalone `--` comment lines
        m_comm = COMMENT_ONLY.match(line)
        if m_comm:
            if HADDOCK_HEAD.match(line):
                # Separate from any preceding non-heading `--` comment line so
                # the checker doesn't merge them into a multi-line comment.
                if out and COMMENT_ONLY.match(out[-1]) and not HADDOCK_HEAD.match(out[-1]):
                    out.append('')
                # Exempt heading, still enforce width
                if len(line) > width:
                    m_h = re.match(r'^([ \t]*--[ \t]*\*+[ \t]*)(.*)$', line)
                    out.append(trim_to_width(m_h.group(1), m_h.group(2), width) if m_h else line[:width].rstrip())
                else:
                    out.append(line)
                i += 1
                continue

            indent = m_comm.group(1)
            block = []
            while i < n and COMMENT_ONLY.match(lines[i]) and not HADDOCK_HEAD.match(lines[i]):
                if BANNER_RULER.match(lines[i]):
                    i += 1
                    continue
                m_bt = BANNER_TITLE.match(lines[i])
                if m_bt:
                    block.append(m_bt.group(2).strip())
                else:
                    block.append(COMMENT_ONLY.match(lines[i]).group(2))
                i += 1

            non_empty = [b for b in block if b.strip() and not re.match(r'^[-= \t]+$', b)]
            if not non_empty:
                continue

            if len(non_empty) <= max_lines:
                for raw_body in non_empty:
                    m_pref = re.match(r'^([ \t]*[|^$][ \t]+|[ \t]*)(.*)$', raw_body)
                    sub_pref, body = m_pref.group(1), m_pref.group(2)
                    full_pref = indent + '--' + (sub_pref if sub_pref else ' ')
                    out.append(trim_to_width(full_pref, body, width))
            else:
                first = non_empty[0]
                m_h = re.match(r'^[ \t]*([|^$])[ \t]*(.*)$', first)
                if m_h:
                    pref = f"{indent}-- {m_h.group(1)} "
                    parts = [m_h.group(2).strip()] + [b.strip() for b in non_empty[1:]]
                else:
                    pref = f"{indent}-- "
                    parts = [b.strip() for b in non_empty]
                joined = ' '.join(p for p in parts if p)
                out.append(trim_to_width(pref, joined, width))
            continue

        # 4. Inline `--` comment on a code line exceeding width
        if len(line) > width and '{-#' not in masked:
            idx = find_inline_comment(line)
            if idx is not None:
                code_part = line[:idx].rstrip()
                body = line[idx + 2:].strip()
                if len(code_part) + 4 <= width:
                    out.append(trim_to_width(code_part + ' -- ', body, width))
                else:
                    out.append(code_part)
                i += 1
                continue

        out.append(line)
        i += 1

    new_text = '\n'.join(out) + ('\n' if orig.endswith('\n') else '')
    if new_text != orig:
        with open(path, 'w', encoding='utf-8') as f:
            f.write(new_text)
        return True
    return False

changed = 0
for p in files:
    if fix_one(p):
        changed += 1
        print(f"  fixed comments: {p}")
print(f"Comment auto-fix updated {changed} file(s).")
PY
}

if [[ "$FIX_MODE" == true ]]; then
  if [[ ${#files[@]} -gt 0 ]]; then
    fix_files "${files[@]}"
  fi
fi

rc=0
check "${files[@]}" || rc=$?
if [[ $rc -eq 0 ]]; then
  echo "✓ Comments OK (max ${MAX_LINES} line(s), ${WIDTH} cols) in ${#files[@]} files."
elif [[ $rc -eq 1 ]]; then
  {
    echo "✗ Comment lint failed."
    echo "  Rules: comments are one line, at most ${WIDTH} columns, and use --"
    echo "  (not {- -}). Pragmas and '-- * Heading' lines are exempt."
    echo "  Re-run locally: ./scripts/lint-comments.sh [paths...]"
  } >&2
  exit 1
else
  echo "✗ lint-comments.sh crashed (awk exit $rc); this is a script bug, not a" >&2
  echo "  comment problem. See the awk error above." >&2
  exit "$rc"
fi
