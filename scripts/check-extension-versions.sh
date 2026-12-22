#!/usr/bin/env bash
# check-extension-versions.sh: the two rules that keep an extension's version honest.
#
# 1. The .control's `default_version` and the crate's Cargo.toml `version` are the same number.
#    Only the control is read by the server and by scripts/package-extension.sh, so when the two
#    disagree nothing fails, and the Cargo number quietly stops meaning anything. pg_keyspace sat
#    at 0.1.0 through five released versions of 0.6.0 before this check existed.
#
# 2. Shipped source changed, so the version changed. Without it, a fix to a published extension
#    lands under a version number that was already published, and `apt` treats it as the package
#    the user already has: the deb from the new release never installs, silently. A version no
#    release tag carries yet is still open, so further changes can land under it.
#
# "Shipped" is what goes into the package: extension/ (the pgrx crate, its SQL and its control),
# core/ when the crate compiles it in, and plugin/ when a PGXS companion is built beside it.
# Benchmarks, tests, test data and Markdown do not ship, and a change to one of those alone does not
# need a bump.
#
# Usage: scripts/check-extension-versions.sh [--base <git-ref>]
# With --base, rule 2 runs against that ref. Without it, or when the ref is unusable, only rule 1.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
# shellcheck source=scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

BASE=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --base) [[ $# -ge 2 ]] || die "--base needs a value"; BASE="$2"; shift 2 ;;
    -h|--help) sed -n '2,22p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

cd "${REPO_ROOT}"

# Reads a .control from stdin and prints its default_version.
control_version_text() { sed -n "s/^default_version *= *'\([^']*\)'.*/\1/p"; }
control_version() { control_version_text <"$1"; }
# Reads a Cargo.toml from stdin and prints the [package] version.
cargo_version_text() { sed -n '/^\[package\]/,/^\[/s/^version *= *"\([^"]*\)".*/\1/p' | head -1; }
cargo_version() { cargo_version_text <"$1"; }

# Every pgrx extension: a control file with a crate beside it. pg_guard and supatype_mask are PGXS
# extensions with no Cargo.toml and no version of their own, so they are not in this check.
extensions=()
for control in extensions/*/extension/*.control; do
  dir="$(dirname "${control}")"
  if [[ -f "${dir}/Cargo.toml" ]]; then extensions+=("$(basename "$(dirname "${dir}")")"); fi
done
[[ ${#extensions[@]} -gt 0 ]] || die "found no pgrx extensions under extensions/"

failed=0

for ext in "${extensions[@]}"; do
  control="extensions/${ext}/extension/${ext}.control"
  manifest="extensions/${ext}/extension/Cargo.toml"
  in_control="$(control_version "${control}")"
  in_cargo="$(cargo_version "${manifest}")"
  if [[ -z "${in_control}" ]]; then
    echo "FAIL ${ext}: ${control} has no default_version" >&2
    failed=1
  elif [[ "${in_control}" != "${in_cargo}" ]]; then
    echo "FAIL ${ext}: ${control} says ${in_control}, ${manifest} says ${in_cargo:-nothing}" >&2
    echo "     scripts/bump-extension-version.sh ${ext} ${in_control}" >&2
    failed=1
  fi
done

# Rule 2. A brand-new branch, a shallow fetch or a push with no ancestor all leave BASE unusable;
# the checks that need it then say so and the rest of the suite still runs.
if [[ -n "${BASE}" ]]; then
  if [[ "${BASE}" == 0000000000000000000000000000000000000000 ]] || ! git cat-file -e "${BASE}^{commit}" 2>/dev/null; then
    echo "no usable base ref (${BASE}); not checking whether the version moved"
    BASE=""
  fi
fi

if [[ -n "${BASE}" ]]; then
  changed="$(git diff --name-only "${BASE}" HEAD)"
  for ext in "${extensions[@]}"; do
    control="extensions/${ext}/extension/${ext}.control"
    manifest="extensions/${ext}/extension/Cargo.toml"
    shipped_changed=false
    while IFS= read -r file; do
      [[ -n "${file}" ]] || continue
      case "${file}" in
        extensions/"${ext}"/extension/*|extensions/"${ext}"/core/*|extensions/"${ext}"/plugin/*) ;;
        *) continue ;;
      esac
      case "${file}" in
        */tests/*|*/test/*|*/testdata/*|*.md) continue ;;
      esac
      shipped_changed=true
      echo "changed: ${file}"
    done <<<"${changed}"

    [[ "${shipped_changed}" == true ]] || continue

    before_control="$(git show "${BASE}:${control}" 2>/dev/null | control_version_text || true)"
    after_control="$(control_version "${control}")"
    before_cargo="$(git show "${BASE}:${manifest}" 2>/dev/null | cargo_version_text || true)"
    after_cargo="$(cargo_version "${manifest}")"
    # Either number moving counts as the bump. Only the control is canonical, but the one time the
    # crate was the thing that moved is the one time it was wrong, and that is a repair, not a
    # release: pg_keyspace's crate said 0.1.0 while the extension had been 0.6.0 for five releases.
    # A version the base already carries but no release has shipped is still open: a second change
    # can land under it, and the next release publishes both. Only a version some release tag
    # carries is closed. Without this, every unreleased change to an extension needed its own bump.
    released_tag="$(git describe --tags --abbrev=0 --match 'v[0-9]*' "${BASE}" 2>/dev/null || true)"
    released_control=""
    if [[ -n "${released_tag}" ]]; then
      released_control="$(git show "${released_tag}:${control}" 2>/dev/null | control_version_text || true)"
    fi
    if [[ -n "${released_control}" && "${released_control}" != "${after_control}" ]]; then
      echo "${ext} ${after_control} is not released yet (${released_tag} ships ${released_control})"
    elif [[ -n "${before_control}" && "${before_control}" == "${after_control}" ]] \
       && [[ "${before_cargo}" == "${after_cargo}" ]]; then
      echo "FAIL ${ext}: shipped source changed but the version is still ${after_control}" >&2
      echo "     scripts/bump-extension-version.sh ${ext} <new version>" >&2
      failed=1
    fi
  done
fi

if [[ "${failed}" -ne 0 ]]; then exit 1; fi
echo "extension versions OK (${extensions[*]})"
