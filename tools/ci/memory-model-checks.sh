#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Local-only checks. Missing tools/components fail; this script never installs them.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: tools/ci/memory-model-checks.sh --loom|--miri|--all
Runs locked, offline local memory protocol checks; not part of default CI.
MIRI_TOOLCHAIN optionally selects an already installed nightly (default: nightly).
No Rust toolchain, component or Cargo dependency is downloaded by this script.
EOF
}
fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}
mode="${1:-}"
if [[ "$mode" == --help || "$mode" == -h ]]; then
  usage
  exit 0
fi
if [[ $# != 1 || ( "$mode" != --loom && "$mode" != --miri && "$mode" != --all ) ]]; then
  usage >&2
  exit 2
fi
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"
source "$repo_root/tools/ci/lib/build_capabilities.sh"
ci_set_default_build_jobs
command -v cargo >/dev/null || fail 'cargo is unavailable; no toolchain will be installed.'
export CARGO_NET_OFFLINE=true
# Also prevent cargo's rustup proxy from fetching a selected missing toolchain.
export RUSTUP_AUTO_INSTALL=0

# Complete all requested prerequisites before starting any potentially long model.
miri_toolchain="${MIRI_TOOLCHAIN:-nightly}"
if [[ "$mode" == --miri || "$mode" == --all ]]; then
  command -v rustup >/dev/null || fail 'rustup is unavailable; no toolchain will be installed.'
  [[ "$miri_toolchain" == nightly || "$miri_toolchain" == nightly-* ]] || \
    fail "MIRI_TOOLCHAIN must select an installed nightly: $miri_toolchain"
  installed="$(rustup toolchain list)"
  found=false
  while IFS= read -r line; do
    name="${line%% *}"
    if [[ "$name" == "$miri_toolchain" || "$name" == "$miri_toolchain-"* ]]; then
      found=true
      break
    fi
  done <<< "$installed"
  [[ "$found" == true ]] || \
    fail "Miri toolchain $miri_toolchain is not installed; obtain authorization separately."
  components="$(rustup component list --installed --toolchain "$miri_toolchain")"
  for component in miri rust-src; do
    present=false
    while IFS= read -r line; do
      name="${line%% *}"
      if [[ "$name" == "$component" || "$name" == "$component-"* ]]; then
        present=true
        break
      fi
    done <<< "$components"
    [[ "$present" == true ]] || \
      fail "Miri requires installed $component for $miri_toolchain; obtain authorization separately."
  done
  # rustup run does not install an absent toolchain without its --install option.
  rustup run "$miri_toolchain" cargo miri --version
  # cargo-miri builds its sysroot from a temporary directory, where offline
  # resolution cannot see std's crates.io dependencies. rust-src ships them
  # vendored, with a Cargo source replacement under library/.cargo; preparing
  # the sysroot from inside that tree resolves std without fetching anything.
  miri_library="$(rustup run "$miri_toolchain" rustc --print sysroot)/lib/rustlib/src/rust/library"
  [[ -f "$miri_library/.cargo/config.toml" && -d "$miri_library/vendor" ]] || \
    fail "rust-src for $miri_toolchain lacks vendored std dependencies; cannot prepare an offline Miri sysroot."
  (cd "$miri_library" && rustup run "$miri_toolchain" cargo miri setup)
fi

# libtest exits successfully for an empty selection. Check every required
# family against the tests that actually passed, including combined filters.
require_passes() {
  local line i
  local -a prefixes=("$@") matched=()
  while IFS= read -r line; do
    printf '%s\n' "$line"
    for i in "${!prefixes[@]}"; do
      if [[ "$line" == "test ${prefixes[i]}"*" ... ok" ]]; then
        matched[i]=yes
      fi
    done
  done
  for i in "${!prefixes[@]}"; do
    [[ "${matched[i]:-}" == yes ]] || fail "No passing tests for ${prefixes[i]:-the selected target}"
  done
}

if [[ "$mode" == --loom || "$mode" == --all ]]; then
  for model in lane::loom_tests:: query_pool::; do
    printf 'Running bounded Loom models: %s\n' "$model"
    cases="$(RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }--cfg loom" \
      cargo test -p novarocks-memory --lib --release --locked --offline "$model" -- --list)"
    grep -q ': test$' <<< "$cases" || fail "No Loom tests matched $model"
    RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }--cfg loom" \
      cargo test -p novarocks-memory --lib --release --locked --offline \
      "$model" -- --test-threads=1 | require_passes "$model"
  done
fi
if [[ "$mode" == --miri || "$mode" == --all ]]; then
  # Tree Borrows: Stacked Borrows confines a pointer derived from a reference to
  # size_of::<T>(), and std's Box/Arc hand such pointers to dealloc, so it rejects
  # any allocator that reads in-band metadata past Layout::size through the
  # caller's pointer (even libtest's own Box). See ADR-0167.
  # Attribution readouts stamp samples with SystemTime. Isolation only gates host
  # access (clocks, environment, files); it does not relax any UB check.
  export MIRIFLAGS="${MIRIFLAGS:+$MIRIFLAGS }-Zmiri-tree-borrows -Zmiri-strict-provenance -Zmiri-symbolic-alignment-check -Zmiri-disable-isolation"
  miri_tests() {
    local target="$1"
    shift
    local -a selection=(--test "$target")
    if [[ "$target" == --lib ]]; then selection=(--lib); fi
    printf 'Running System-backend Miri checks: %s %s\n' "$target" "$*"
    rustup run "$miri_toolchain" cargo miri test -p novarocks-memory \
      "${selection[@]}" --locked --offline -- --test-threads=1 "$@"
  }

  # Miri cannot re-exec the test binary. Give each process-sensitive test
  # its own interpreter, and exclude it from the ordinary substring filters.
  shard=attribution::tls::shard_tests::sequential_threads_receive_distinct_stable_shards
  miri_tests --lib lane:: | require_passes lane::
  miri_tests --lib attribution:: --skip "$shard" | require_passes attribution::
  miri_tests --lib --exact "$shard" | require_passes "$shard"

  for target in allocator_observation hook_contract attribution_hook_contract; do
    miri_tests "$target" | require_passes ""
  done
  miri_tests attributing_allocator | require_passes explicit:: const_wrapper_is_available_without_runtime_initialization

  isolated=(
    isolated::reconcile::attribution_reconcile
    isolated::roles::registered_roles_route_unbound_and_shadowed_allocations_and_release_to_the_original_role
    attribution_lane_shards::thread_shards_are_stable_distinct_members_and_stop_as_one_group
    attribution_future_scope::construction_poll_migration_output_and_in_place_drop_keep_their_thread_shards
    attribution_shadow::unavailable_and_sealed_owners_shadow_service_and_other_query_through_future_lifetime
  )
  skip=()
  for name in "${isolated[@]}"; do
    miri_tests it --exact "$name" | require_passes "$name"
    skip+=(--skip "$name")
  done
  # A test can match multiple families. Run their union once.
  families=(query_context:: attribution_ owner_lifetime:: lane_observation:: availability::declined_optional counting:: attribution::format::)
  miri_tests it "${skip[@]}" "${families[@]}" | require_passes "${families[@]}"
fi
