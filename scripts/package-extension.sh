#!/usr/bin/env bash
# package-extension.sh: assemble a standalone installable package (.deb + portable .tar.gz) for one
# of this repository's pgrx extensions, for one PostgreSQL major and one architecture.
#
# These are the packages someone installs onto their own PostgreSQL, as opposed to the native
# archives, which carry a whole server. The build-native.sh rule applies: CI and a local run go
# through this same script, so a local package cannot differ from a published one.
#
# The version is the extension's own, read from `default_version` in its .control, not the
# release's version. The two used to be the same because a release was a PostgreSQL patch, and
# they are not any more: one release ships several PostgreSQL majors, and a fix to an extension
# does not move the product's version.
#
# The package NAME carries the PostgreSQL major (`pg-keyspace-17`) and the VERSION does not.
# dpkg holds exactly one version of a package name, so a single `pg-keyspace` built for 17 and for
# 18 would replace each other on a machine running both, and a `~pg17` suffix would only decide
# which of the two wins that replacement. PGDG names its own packages this way
# (`postgresql-17-postgis-3`) for the same reason.
#
# Usage: scripts/package-extension.sh <extension> <pg-major> <arch> <out-dir>
#
# Environment overrides:
#   PG_CONFIG        pg_config of the target PostgreSQL (default: /usr/lib/postgresql/<major>/bin/pg_config)
#   MAINTAINER       Maintainer field (default: Supatype <nic@titanacademy.io>)
#   HOMEPAGE         Homepage field (default: https://github.com/supatype/postgres)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
# shellcheck source=scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

[[ $# -eq 4 ]] || die "usage: $(basename "$0") <extension> <pg-major> <arch> <out-dir>"
EXT="$1"
PG_MAJOR="$2"
ARCH="$3"
OUT_DIR="$4"

EXT_DIR="${REPO_ROOT}/extensions/${EXT}"
CONTROL="${EXT_DIR}/extension/${EXT}.control"
PG_CONFIG="${PG_CONFIG:-/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config}"
MAINTAINER="${MAINTAINER:-Supatype <nic@titanacademy.io>}"
HOMEPAGE="${HOMEPAGE:-https://github.com/supatype/postgres}"

[[ -f "${CONTROL}" ]] || die "no control file at ${CONTROL}"
[[ -x "${PG_CONFIG}" ]] || die "no pg_config at ${PG_CONFIG}"

# default_version is the extension's own version and the only place it is stated. Cargo.toml
# repeats it for the crate, and scripts/check-extension-versions.sh fails when the two disagree.
VERSION="$(sed -n "s/^default_version *= *'\([^']*\)'.*/\1/p" "${CONTROL}")"
[[ -n "${VERSION}" ]] || die "${CONTROL} has no default_version"
COMMENT="$(sed -n "s/^comment *= *'\([^']*\)'.*/\1/p" "${CONTROL}")"
# The synopsis is the control's comment without a leading "<extension>: ", which every one of them
# starts with and which dpkg prints after the package name anyway.
COMMENT="${COMMENT#"${EXT}: "}"

# `cargo pgrx package` lays the tree under the crate's target directory at the paths pg_config
# reports; a workspace root above the crate moves that directory up one level, so both are tried.
TREE=""
for candidate in \
  "${EXT_DIR}/extension/target/release/${EXT}-pg${PG_MAJOR}/usr" \
  "${EXT_DIR}/target/release/${EXT}-pg${PG_MAJOR}/usr"; do
  if [[ -d "${candidate}" ]]; then TREE="${candidate}"; break; fi
done
[[ -n "${TREE}" ]] \
  || die "no pgrx package tree for ${EXT} pg${PG_MAJOR}; run cargo pgrx package in ${EXT_DIR}/extension first."

PKGLIBDIR="$("${PG_CONFIG}" --pkglibdir)"
STAGE="$(mktemp -d)"
trap 'rm -rf "${STAGE}"' EXIT
# mktemp makes it 0700, and dpkg-deb records the staging directory itself as the package's "./".
# 0755 keeps that entry from saying anything about the filesystem root when it is installed.
chmod 755 "${STAGE}"

cp -a "${TREE}" "${STAGE}/"

# A pgrx crate can carry a plain PGXS companion beside it (pg_keyspace ships its keys-only
# logical-decoding module that way). Anything built in plugin/ goes next to the extension library,
# which is where the server loads it from. A Makefile with nothing built is a failure rather than a
# smaller package: the module would be missing from a published deb, and nothing would say so.
if [[ -f "${EXT_DIR}/plugin/Makefile" ]]; then
  shopt -s nullglob
  plugins=("${EXT_DIR}"/plugin/*.so)
  (( ${#plugins[@]} > 0 )) \
    || die "${EXT_DIR}/plugin/Makefile exists but no .so was built there; run make in ${EXT_DIR}/plugin first."
  for so in "${plugins[@]}"; do
    install -Dm755 "${so}" "${STAGE}${PKGLIBDIR}/$(basename "${so}")"
  done
  shopt -u nullglob
fi

NAME="${EXT}-${VERSION}-pg${PG_MAJOR}-${ARCH}-linux-gnu"
mkdir -p "${OUT_DIR}"
tar czf "${OUT_DIR}/${NAME}.tar.gz" -C "${STAGE}" usr

# The package name gained the PostgreSQL major, so a machine that installed the old
# `pg-keyspace` (built for one major, named without it) now gets a package with a different name
# that owns the same files. dpkg refuses to overwrite files another package owns unless this one
# says it replaces it, and a rename is Conflicts + Replaces rather than Breaks + Replaces: Breaks
# leaves the old package installed and `dpkg -i` stops to say so, while Conflicts has dpkg remove
# it as part of the install, which is what a user running `dpkg -i` expects.
OLD_NAME="$(printf '%s' "${EXT}" | tr '_' '-')"
mkdir -p "${STAGE}/DEBIAN"
cat > "${STAGE}/DEBIAN/control" <<EOF
Package: ${OLD_NAME}-${PG_MAJOR}
Version: ${VERSION}
Architecture: ${ARCH}
Maintainer: ${MAINTAINER}
Depends: postgresql-${PG_MAJOR}
Replaces: ${OLD_NAME}
Conflicts: ${OLD_NAME}
Section: database
Priority: optional
Homepage: ${HOMEPAGE}
Description: ${COMMENT}
 A PostgreSQL extension built from the ${EXT} source in this repository, for
 PostgreSQL ${PG_MAJOR}. Install it with dpkg, or untar the tarball at /, then
 CREATE EXTENSION.
EOF
dpkg-deb --build --root-owner-group "${STAGE}" "${OUT_DIR}/${NAME}.deb" >/dev/null

echo "${OUT_DIR}/${NAME}.deb"
echo "${OUT_DIR}/${NAME}.tar.gz"
