#!/bin/sh
set -eu

version=${APALACHE_VERSION:-0.62.4}
case "$version" in
    0.62.4) sha256=8ac8488422c30d552735bae11b92a2d014d8e02e8608702acc08f9a2d8a9abb2 ;;
    0.63.0) sha256=0d135c7a5756a0bb47174a6767ca05dbebbc6ad3e2254f0f19fa574ea86d4da8 ;;
    *) echo "unsupported Apalache version: $version" >&2; exit 2 ;;
esac
home=${QUINT_HOME:-${XDG_CACHE_HOME:-${HOME:?}/.cache}/rockstream/quint}
archive_url="https://github.com/apalache-mc/apalache/releases/download/v$version/apalache.tgz"
dest="$home/apalache-dist-$version"
marker="$home/.apalache-dist-$version.archive-sha256"
executable="$dest/apalache/bin/apalache-mc"
lock="$home/.apalache-dist-$version.lock"
work=
owns_lock=0

cache_valid() {
    [ -f "$marker" ] && [ "$(cat "$marker")" = "$sha256" ] && [ -x "$executable" ]
}

cleanup() {
    [ -z "$work" ] || rm -rf "$work"
    [ "$owns_lock" -eq 0 ] || rm -rf "$lock"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

if cache_valid; then
    exit 0
fi

mkdir -p "$home"
attempt=0
while ! mkdir "$lock" 2>/dev/null; do
    if cache_valid; then
        exit 0
    fi
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 180 ]; then
        echo "timed out waiting for Apalache cache lock; remove $lock if no check is running" >&2
        exit 1
    fi
    sleep 1
done
owns_lock=1
if cache_valid; then
    exit 0
fi
work=$(mktemp -d "$home/.apalache-install.XXXXXXXX")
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
