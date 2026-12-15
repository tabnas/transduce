#!/usr/bin/env bash
# Rust gate. Kept in one script so local and hosted validation cannot
# quietly drift apart: .github/workflows/rust.yml runs this file, and so can
# you. `make test` is the fast inner loop; this is the full gate.
#
# Every dependency comes from crates.io, at the version rs/Cargo.lock
# records: alchemy's shared types and the engine (`tabnas-parser`), and for
# the tests the grammars the suites run and the fixture runner the shared
# fixtures in test/spec run through. The grammars' own corpora, which the
# prune suite reads, are vendored in test/fixtures/ at the same releases
# (tools/vendor-fixtures.sh). No checkout beside this one is read. The
# crate is built and tested against what a consumer of it gets.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT/rs"

# Run through the MSRV toolchain when one is available; loud when it is
# not, because a newer toolchain accepts what the MSRV rejects.
MSRV=$(awk -F'"' '/^rust-version = /{print $2; exit}' Cargo.toml)
CARGO=(cargo)
if [[ -n "$MSRV" ]] && command -v rustup >/dev/null 2>&1; then
  # The INSTALLED toolchain's full name (`1.85.1-x86_64-...`), not the
  # `1.85` channel: `cargo +1.85` names a release channel, which rustup
  # would try to synchronize over the network even when 1.85.1 is already
  # installed, and an offline checkout would fail before cargo ran.
  TOOLCHAIN=$(rustup toolchain list 2>/dev/null | awk -v m="$MSRV" 'index($1, m) == 1 { print $1; exit }')
  if [[ -n "$TOOLCHAIN" ]]; then
    CARGO=(cargo "+$TOOLCHAIN")
  else
    echo "warning: MSRV $MSRV is not installed; running on $(rustc --version 2>/dev/null)" >&2
    echo "         install it with: rustup toolchain install $MSRV" >&2
  fi
elif [[ -n "$MSRV" ]]; then
  echo "warning: rustup is not installed; running on $(rustc --version 2>/dev/null)" >&2
  echo "         install rustup and toolchain $MSRV to validate the MSRV locally" >&2
fi

# `--locked` on every command that resolves. The committed rs/Cargo.lock is
# the resolution this gate tests, and cargo refuses to run where it would
# have to change it: a version bump, or a dependency added, removed or
# moved, without its lock fails here rather than passing on a lock the
# runner rewrote. Moving a dependency to a newer release is a commit of
# rs/Cargo.toml and rs/Cargo.lock together, never a side effect of a run.
echo "gate: fmt"
"${CARGO[@]}" fmt --check
echo "gate: build"
"${CARGO[@]}" build --locked --all-targets
echo "gate: test"
"${CARGO[@]}" test --locked --all-targets
echo "gate: doc tests"
"${CARGO[@]}" test --locked --doc
echo "gate: clippy"
"${CARGO[@]}" clippy --locked --all-targets --all-features -- -D warnings

echo "gate: green"
