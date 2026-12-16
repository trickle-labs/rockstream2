#!/bin/sh
set -eu

version=0.62.4
sha256=8ac8488422c30d552735bae11b92a2d014d8e02e8608702acc08f9a2d8a9abb2
home=${QUINT_HOME:-${XDG_CACHE_HOME:-${HOME:?}/.cache}/rockstream/quint}
archive_url="https://github.com/apalache-mc/apalache/releases/download/v$version/apalache.tgz"
dest="$home/apalache-dist-$version"
marker="$home/.apalache-dist-$version.archive-sha256"
executable="$dest/apalache/bin/apalache-mc"

if [ -f "$marker" ] && [ "$(cat "$marker")" = "$sha256" ] && [ -x "$executable" ]; then
    exit 0
fi

mkdir -p "$home"
work=$(mktemp -d "$home/.apalache-install.XXXXXXXX")
cleanup() { rm -rf "$work"; }
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
archive="$work/apalache.tgz"
curl --fail --location --silent --show-error --max-time 90 --max-filesize 200000000 \
    --output "$archive" "$archive_url"
python3 - "$archive" "$sha256" <<'PY'
import hashlib
from pathlib import Path
import sys

actual = hashlib.sha256(Path(sys.argv[1]).read_bytes()).hexdigest()
if actual != sys.argv[2]:
    raise SystemExit(f"Apalache archive SHA-256 mismatch: {actual}")
PY

stage="$work/apalache-dist-$version"
mkdir "$stage"
tar -xzf "$archive" -C "$stage"
test -x "$stage/apalache/bin/apalache-mc"
if [ -e "$dest" ] || [ -L "$dest" ]; then
    rm -rf "$dest"
fi
mv "$stage" "$dest"
printf '%s\n' "$sha256" > "$work/verified.sha256"
mv "$work/verified.sha256" "$marker"
