#!/usr/bin/env bash
# bump-extension-version.sh: move one of this repository's pgrx extensions to a new version.
#
# pgrx ships an extension under the `default_version` in its .control, while the crate carries its
# own `version` in Cargo.toml (and Cargo.lock). Only the control is read by the server and by
# scripts/package-extension.sh, so the Cargo number is the one that silently goes stale: pg_keyspace
# sat at 0.1.0 through five releases. scripts/check-extension-versions.sh fails when the two
# disagree, and this is the one command that writes them together.
#
# It does not add the `--old--new.sql` upgrade script. That file is the migration itself, and
# whether an upgrade is possible at all is a database question, not a version question.
#
# Usage: scripts/bump-extension-version.sh <extension> <version>

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
# shellcheck source=scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

[[ $# -eq 2 ]] || die "usage: $(basename "$0") <extension> <version>"
EXT="$1"
VERSION="$2"

[[ "${VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "'${VERSION}' is not a release version (x.y.z)."

EXT_DIR="${REPO_ROOT}/extensions/${EXT}"
CONTROL="${EXT_DIR}/extension/${EXT}.control"
MANIFEST="${EXT_DIR}/extension/Cargo.toml"
LOCK="${EXT_DIR}/extension/Cargo.lock"

[[ -f "${CONTROL}" ]] || die "no control file at ${CONTROL}"
[[ -f "${MANIFEST}" ]] || die "no Cargo.toml at ${MANIFEST}"

old="$(sed -n "s/^default_version *= *'\([^']*\)'.*/\1/p" "${CONTROL}")"
[[ -n "${old}" ]] || die "${CONTROL} has no default_version"
old_cargo="$(sed -n '/^\[package\]/,/^\[/s/^version *= *"\([^"]*\)".*/\1/p' "${MANIFEST}" | head -1)"

# Each file is rewritten through a temporary beside it and moved into place, so a failure part way
# through leaves the file it was writing untouched. `sed -i ''` differs between GNU and BSD sed, so
# sed is not what writes them.
rewrite() {
  local file=$1
  shift
  local tmp
  tmp="$(mktemp "${file}.XXXXXX")"
  if "$@" <"${file}" >"${tmp}"; then
    cat "${tmp}" >"${file}"
    rm -f "${tmp}"
    return 0
  fi
  rm -f "${tmp}"
  return 1
}

rewrite "${CONTROL}" awk -v v="${VERSION}" -v q="'" '
  /^default_version[ \t]*=/ { sub(/default_version[ \t]*=.*/, "default_version = " q v q); found = 1 }
  { print }
  END { if (!found) exit 3 }
' || die "no default_version line in ${CONTROL}"

rewrite "${MANIFEST}" awk -v v="${VERSION}" '
  /^\[/ { in_package = ($0 == "[package]") }
  !found && in_package && /^version[ \t]*=/ { sub(/version[ \t]*= *"[^"]*"/, "version = \"" v "\""); found = 1 }
  { print }
  END { if (!found) exit 3 }
' || die "no [package] version line in ${MANIFEST}"

if [[ -f "${LOCK}" ]]; then
  rewrite "${LOCK}" awk -v v="${VERSION}" -v e="${EXT}" '
    /^\[\[package\]\]/ { mine = 0 }
    /^name = / { name = $0; sub(/^name = "/, "", name); sub(/"$/, "", name); mine = (name == e) }
    mine && !found && /^version = / { sub(/version = "[^"]*"/, "version = \"" v "\""); found = 1 }
    { print }
  '
fi

printf '%s %s -> %s\n' "${EXT}" "${old}" "${VERSION}"
printf '  %s\n' "${CONTROL}"
printf '  %s (was %s)\n' "${MANIFEST}" "${old_cargo:-unknown}"
if [[ -f "${LOCK}" ]]; then printf '  %s\n' "${LOCK}"; fi
if [[ "${old}" != "${VERSION}" ]]; then
  printf 'Next: add extensions/%s/extension/sql/%s--%s--%s.sql if the shipped SQL changed.\n' \
    "${EXT}" "${EXT}" "${old}" "${VERSION}"
fi
