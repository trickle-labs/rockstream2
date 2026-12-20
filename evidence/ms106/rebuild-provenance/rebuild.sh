#!/bin/bash
set -u
set -o pipefail
root="$(mktemp -d /private/tmp/ms106-provenance.XXXXXXXX)"
mkdir -p "$root/output" "$root/targets"
printf '%s\n' "$root"
{
  date -u '+%Y-%m-%dT%H:%M:%SZ'
  uname -a
  rustc -vV
  cargo -Vv
  rustup show active-toolchain
  printf '\nSelected environment variables (unset values reported):\n'
  for name in PATH RUSTUP_HOME CARGO_HOME CARGO_TARGET_DIR RUSTC RUSTFLAGS CARGO_ENCODED_RUSTFLAGS RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER CARGO_BUILD_RUSTFLAGS CARGO_BUILD_TARGET CARGO_PROFILE_RELEASE_DEBUG; do
    value="${!name-<unset>}"
    printf '%s=%s\n' "$name" "$value"
  done
  printf '\nOnly the variables above are recorded; other inherited variables are unknown.\n'
  printf '\nTool locations:\n'
  command -v rustc
  command -v cargo
  command -v cc
  cc --version
  for config in "${CARGO_HOME:-$HOME/.cargo}/config" "${CARGO_HOME:-$HOME/.cargo}/config.toml"; do
    if [ -f "$config" ]; then shasum -a 256 "$config"; fi
  done
} > "$root/output/environment.txt" 2>&1

rebuild() {
  local label="$1" source="$2" revision="$3" expected_tree="$4" flags="$5" expected_hash="$6"
  local checkout="$root/$label" target="$root/targets/$label" output="$root/output/$label"
  mkdir -p "$target"
  if ! git clone --no-hardlinks --quiet "$source" "$checkout" > "$output.clone.log" 2>&1; then
    echo 'clone failed' > "$output.status"; return 1
  fi
  if ! git -C "$checkout" checkout --quiet --detach "$revision" > "$output.checkout.log" 2>&1; then
    echo 'checkout failed' > "$output.status"; return 1
  fi
  {
    git -C "$checkout" rev-parse HEAD 'HEAD^{tree}'
    git -C "$checkout" status --porcelain=v1 --untracked-files=all
    git -C "$checkout" diff --exit-code
    git -C "$checkout" diff --cached --exit-code
    shasum -a 256 "$checkout/Cargo.lock" "$checkout/Cargo.toml" "$checkout/rust-toolchain.toml"
  } > "$output.before.txt" 2>&1
  if [ "$(git -C "$checkout" rev-parse HEAD)" != "$revision" ] || [ "$(git -C "$checkout" rev-parse 'HEAD^{tree}')" != "$expected_tree" ] || [ -n "$(git -C "$checkout" status --porcelain=v1 --untracked-files=all)" ]; then
    echo 'source mismatch or dirty checkout' > "$output.status"; return 1
  fi
  if ! (cd "$checkout" && rustc -vV && cargo -Vv && rustup show active-toolchain) > "$output.toolchain.txt" 2>&1; then
    echo 'toolchain capture failed' > "$output.status"; return 1
  fi
  printf '%s\n' "Working directory: $checkout" "CARGO_TARGET_DIR=$target" "RUSTFLAGS=$flags" "unset RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER CARGO_ENCODED_RUSTFLAGS CARGO_BUILD_RUSTFLAGS" 'cargo build -p rock-cli --release --locked --offline' > "$output.command.txt"
  date -u '+build_start=%Y-%m-%dT%H:%M:%SZ' > "$output.times.txt"
  (cd "$checkout" && env -u RUSTC_WRAPPER -u RUSTC_WORKSPACE_WRAPPER -u CARGO_ENCODED_RUSTFLAGS -u CARGO_BUILD_RUSTFLAGS CARGO_TARGET_DIR="$target" RUSTFLAGS="$flags" cargo build -p rock-cli --release --locked --offline) > "$output.build.log" 2>&1
  local result=$?
  date -u '+build_finish=%Y-%m-%dT%H:%M:%SZ' >> "$output.times.txt"
  printf 'build_exit=%s\n' "$result" > "$output.status"
  {
    git -C "$checkout" rev-parse HEAD 'HEAD^{tree}'
    git -C "$checkout" status --porcelain=v1 --untracked-files=all
    git -C "$checkout" diff --exit-code
    git -C "$checkout" diff --cached --exit-code
    shasum -a 256 "$checkout/Cargo.lock" "$checkout/Cargo.toml" "$checkout/rust-toolchain.toml"
  } > "$output.after.txt" 2>&1
  if [ "$(git -C "$checkout" rev-parse HEAD)" != "$revision" ] || [ "$(git -C "$checkout" rev-parse 'HEAD^{tree}')" != "$expected_tree" ] || [ -n "$(git -C "$checkout" status --porcelain=v1 --untracked-files=all)" ]; then
    echo 'source changed during build' >> "$output.status"; return 1
  fi
  if [ "$result" -eq 0 ] && [ ! -f "$target/release/rockstream" ]; then
    echo 'expected release artifact missing' >> "$output.status"; return 1
  fi
  if [ "$result" -eq 0 ] && [ -f "$target/release/rockstream" ]; then
    shasum -a 256 "$target/release/rockstream" > "$output.sha256"
    if [ "$(cut -d' ' -f1 "$output.sha256")" = "$expected_hash" ]; then
      echo 'historical_hash_match=yes' >> "$output.status"
    else
      echo 'historical_hash_match=no (indeterminate; original build inputs unknown)' >> "$output.status"
    fi
    if file "$target/release/rockstream" > "$output.file.txt" 2>&1; then
      echo 'file_inspection=ok' >> "$output.status"
    else
      echo 'file_inspection=unavailable' >> "$output.status"
    fi
    if otool -L "$target/release/rockstream" > "$output.libraries.txt" 2>&1; then
      echo 'library_inspection=ok' >> "$output.status"
    else
      echo 'library_inspection=unavailable' >> "$output.status"
    fi
    if otool -l "$target/release/rockstream" > "$output.load-commands.txt" 2>&1; then
      echo 'load_commands_inspection=ok' >> "$output.status"
    else
      echo 'load_commands_inspection=unavailable' >> "$output.status"
    fi
  fi
  return "$result"
}
rebuild ordinary /private/tmp/ms106-merged 183ef21b6c4ae0c9b14582019e2576d2390a0b46 8201814bc206fc71e274ea796e99123ad31f3ccb '' 07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e
ordinary_status=$?
rebuild instrumented /private/tmp/ms106-f0a-source f0a47a9fda73331f54ad135092b0d9fcafd4c3aa 0ef5b93dd159a669829a6c4cb2b45fdcf69e6020 '--cfg rockstream_w1_ladder' a355f1329a29e24f0be0479cda7441cf83d774d879ef7f28a59c2f8cfddfc4d6
instrumented_status=$?
printf 'ordinary_exit=%s\ninstrumented_exit=%s\n' "$ordinary_status" "$instrumented_status" > "$root/output/summary.txt"
printf 'Expected ordinary SHA-256: 07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e\nExpected instrumented SHA-256: a355f1329a29e24f0be0479cda7441cf83d774d879ef7f28a59c2f8cfddfc4d6\n' >> "$root/output/summary.txt"
if [ "$ordinary_status" -ne 0 ] || [ "$instrumented_status" -ne 0 ]; then exit 1; fi
