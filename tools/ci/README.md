<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Rust test entry and retained execution materials

Project build/test entries default Cargo compilation to
`max(1, logical_cpu_count // 2)` jobs, computed on each host. For example, a
10-core host defaults to five jobs. An explicitly set `CARGO_BUILD_JOBS` is
preserved, and native Cargo `-j` / `--jobs` keeps its usual precedence. Set
`CARGO_BUILD_JOBS=8 tools/ci/dev-test.sh test` to override compilation jobs;
nextest's `--test-threads` / `-j` separately controls test execution. Bare Cargo
commands retain Cargo's own defaults. The development profile remains unchanged.

`tools/ci/dev-test.sh test` prepares the workspace's development graph and then
executes native nextest in the foreground. Nextest owns per-test processes,
parallel scheduling, TTY progress, input and job control. It requires nextest
**at least 0.9.148**, using the native `nextest-version.required` configuration.
`NOVA_CI_NEXTEST_BIN` can select an isolated `cargo-nextest` executable. Formal
tool preparation and the governance workflow pin **0.9.148**; ordinary development
also accepts compatible newer versions.

```bash
tools/ci/dev-test.sh test
tools/ci/dev-test.sh list -E 'package(novarocks-test-support)'
tools/ci/dev-test.sh test -E 'package(=novarocks-test-support) & binary(=it) & test(=process_monitor::caller_death_is_cleaned_by_an_independent_monitor_with_original_record)'
tools/ci/dev-test.sh test -E 'package(=novarocks-test-support) & binary(=it) & test(/^process_monitor::/)'
tools/ci/dev-test.sh test -E 'rdeps(novarocks-test-support)' --test-threads 2
tools/ci/dev-test.sh doc
tools/ci/dev-test.sh check --target-dir target/ide
```

`package()`, `binary()`, `test()` and `rdeps()` retain nextest's native meaning.
Package, feature, target and Cargo profile switches cannot replace the prepared
workspace graph; use runtime filters for selection. `cargo test -p ...` and bare
`cargo nextest run` remain useful local debugging paths. They do not establish
that the entry's last joint preparation was performed. Pure tests do not create
test-support material roots or retention guards. The first managed operation in
an ordinary nextest call lazily establishes its Rust-owned run lease; this does
not require Python. Nested runners must inherit the context after their outer
test explicitly ensures the lease.

Preparation saves the source state, build settings, native Cargo and nextest
metadata, joint Cargo artifact JSONL, executable paths and actual program
self-reports. Bindings match package ID, target name and kind, test profile, host
and executable path against Cargo's output. Selection and execution reuse these
inputs. Each batch owns its selection, tool config, JUnit, exit and cleanup.

The default configuration has four slots, no retries, no fail-fast, a failing
one-second leaked-handle deadline, and a five-minute watchdog with ten-second
termination grace. Server smoke and cluster targets consume two slots with
a two-test group limit and a ten-minute watchdog. Process-monitor mechanics use
their own two-test group. These limits prevent runaway tests; they are not
performance requirements and do not extend functional operation deadlines.
Doctests remain a separate Cargo command.

## Formal execution

`tools/ci/local-full-ci.sh --cargo-only` runs the dependency/lint stages described
below and invokes `test-run.py batch`. The same wrapper can be invoked explicitly:

```bash
python3 tools/ci/test-run.py batch --output /absolute/local/unique-attempt
python3 tools/ci/test-run.py batch --output /absolute/local/another-attempt -- \
  -E 'package(novarocks-test-support)'
```

The destination must not exist. The containing filesystem must be local APFS,
ext, XFS, Btrfs or tmpfs. Containers must bind-mount a supported local state
directory; overlay root filesystems are rejected. The Python wrapper uses
capability checks, `os.posix_spawn(setpgroup=0, file_actions=..., setsigdef=...,
setsigmask=())` and `flock`; it supports system Python 3.9.6 without a Python
3.11 version gate. It does not require Python pidfd/kqueue APIs.

The batch retains distinct `rust-run/` and `doctest-run/` formal registration
contexts. Each contains `.formal`, `.pin`, `.gate`, the `closing`/`Closed` facts,
and its own monitor records. Closing a context never reopens it. The nextest
context is closed and checked before admitting independent doctests. An ordinary
nextest assertion failure (exit 100) still runs doctests. Cancellation,
execution/environment failure, missing JUnit or incomplete/violated cleanup
gates later stages and records them as not started. A new final joint build and
build-info capture refresh the program bindings after doctest's Cargo command.
Its receipt is separate from the inputs describing what actually ran.

Each executor remains in the wrapper's session with an independent process
group. Nextest receives each observed INT/TERM/HUP/QUIT event exactly once at
its actual Child PID; Cargo/doctest receives group signals. TSTP is forwarded
to nextest; TTIN/TTOU normalize to TSTP. The wrapper stops itself only after
observing the child's stopped wait status. CONT resumes the actual executor;
cancellation while paused first resumes it. Pause confirmation has a five-second
deadline. Independently hosted payload monitors continue while the wrapper and
nextest are stopped. An already stopped wrapper requires CONT before Python can
process a pending HUP/TERM. SIGKILL/OOM/power loss cannot promise user-space
summarization; incomplete materials remain for the platform containment owner.

The local-full stage preserves the wrapper's inherited terminal descriptors.
Its `rust-batch.log` is an execution-index pointer and wrapper exit record;
executor raw output is already retained inside the batch. It does not redirect
display into that pointer log or add a second tee/capture layer. Closed inherited
stdio is reserved with owned null descriptors before record opens; spawn sources
are always separate CLOEXEC descriptors above 2. A post-spawn record/display
failure retains the original control error, cancels and actually waits the exact
executor, then still attempts normal registration sealing and summarization.
A pre-spawn failure also seals its domain independently, records `started=false`
with the original error, and retains any additional cleanup error.

Batch stdout/stderr go directly to exclusive raw files. Bounded daemon raw-FD
writers display incremental copies without blocking signal handling, wait or
cleanup. A broken/backpressured terminal does not change the raw result or
require a display flush at exit. The executor record reports display byte counts
and errors; the complete raw files remain authoritative. Cleanup uses one
thirty-second deadline from observed executor exit or handled cancellation,
covering gate closure and every record lock/read. It never kills payloads by
historical PID; test-support's independent monitors own those children.

## G15 interface: `execution-index.json`, schema 2

The batch root contains the schema-2 index from startup, initially
`complete=false`. Index updates are atomic. Monitor record inodes are never
replaced. Consumers use these declared references and producer formats, rather
than human log layout or an invented test-result classification.

| Index field | Meaning |
| --- | --- |
| `schema` | `2`. |
| `run_id`, `attempt_id`, `batch_id`, `preparation` | Verification ownership and the actual preparation reference. |
| `source` | Exact source commit, dirty flag and scoped Git status; no full environment dump. |
| `arguments`, `cargo_profile`, `nextest_profile`, `nextest_version` | Original nextest selection arguments, actual profiles and raw tool self-report. |
| `materials` | Relative `path`, `format`, existence/readability facts for metadata, selection, configuration, bindings, JUnit and both cleanup summaries. |
| `stages` | Preparation, manifest prerequisite, nextest and doctest. An adopted preparation references its producer. Executed stages record actual start and exit. |
| Executor stage | Actual argv/cwd, `material_root`, local stdout/stderr names, native wait status/exit, signal events, observed stopped/continued events and display completeness. The same facts are in that stage's `executor.json`. |
| `cancelled`, `error`, `exit_code` | Original cancellation events, stage failure explanation and wrapper outcome. |
| `complete` | Required execution/report/cleanup facts were collected. It does not mean tests passed; nonzero command exits remain nonzero. |

Shared preparation inputs include `cargo-metadata.json`, `binaries-metadata.json`,
`artifacts.json.cargo.jsonl`, `artifacts.json`, `test-artifacts.json`,
`prepared.json` and raw `build-info/`. Subsequent SQL and System executions use
this preparation's program receipt. Each batch writes `selected-tests.json` and
owns a private JUnit store. Missing or truncated JUnit remains incomplete.
Doctest retains native Cargo/rustdoc output and exit.

Each domain's `cleanup-summary.json` schema 1 declares `registration_closed`,
`complete`, `ok`, `records`, `late_registrations` and `errors`. Each record entry
references `monitor/<launch>/record.jsonl`, stdout/stderr, the original `native`
identity map, its `Final`, completeness and violations. A separate caller
diagnostic may be retained at
`monitor/<launch>/caller-drop-error.txt`. If this regular file exists, the entry's
`caller_drop_error` references its relative path and `violations` records the
caller cleanup failure, even when the monitor later publishes a successful
`Final`. The wrapper retains the original file without reading, parsing or
copying its text. A symlink or another nonregular diagnostic is an explicit
incomplete-material error. The producer's JSONL
events all use schema 1: `Pending`, `Spawned`, optional nonterminal `Liveness`,
`ExitObserved`, and `Final`; `CleanupIncomplete` or a missing/partial Final stays
incomplete. `Final` preserves nullable `status_raw`/`startup_error`, `owner_lost`,
`errors` and `cleanup_complete`. A payload's nonzero exit alone is not a cleanup
violation. Owner loss/startup failure/cleanup errors remain distinct from the
test's result. Shared flock descriptions are only closed, never unlocked.
Formal contexts are excluded from ordinary release/retention GC.

The ownership ruling is recorded in
[ADR-0184](../../docs/adr/ADR-0184-native-test-execution-and-process-monitor-ownership.md).

Verification stores derived selection and composition beside these inputs. It must not
write its conclusions into native results or this G6a-owned index. A path on one
machine is local evidence until the full referenced materials have an explicit
shared retention owner.

## Development selection and evidence composition

`dev-verify.sh` uses Cargo ownership, runtime inputs, native `rdeps()` and
named stages to resolve Workspace obligations. Workspace mapping gaps can expand
to an owner domain or the full Workspace. SQL and System use the plan's declared
functionality plus exact members selected by changed native inputs and explicit
container explanations. The native runners list every selection reason and retain
paused members. Use the version 1 `novarocks-verification` declaration format in
the [test governance guide](../../docs/guides/zh/developer-guide/testing/test-governance.md#功能声明发现与开发入口).

Manual default regression uses the regular collection. Joint full verification owns regression discovery outside the declared
development scope. Its scheduling and shared registration remain separate deliveries.

```bash
tools/ci/dev-verify.sh plan --base origin/main --root "$evidence" --declaration "$decl"
tools/ci/dev-verify.sh run --base origin/main --root "$evidence" --declaration "$decl"
tools/ci/dev-verify.sh resume --root /absolute/local/task-evidence
tools/ci/dev-verify.sh compose --root /absolute/local/task-evidence
tools/ci/dev-verify.sh check-declarations --root /absolute/local/declaration-evidence
tools/ci/dev-verify.sh confirm-cleanup /absolute/local/task-evidence/runs/RUN/attempts/ATTEMPT
```

By default `plan`, `run` and `check-declarations` each prepare the workspace.
`--prepared /absolute/path/to/inputs` adopts the worktree's latest successful
preparation when its recorded source matches the current checkout.
`plan` previews selection, reasons and requirements without fixture configuration.
`run` freezes the resolved base, declaration, members, modes and settings under
`runs/<run-id>/`. Each selected runner checks its effective inputs in read-only
preflight before either runner or a cluster-owning stage starts. Each side with
active members executes one invocation in compatible batches. The System selection saves the
original feature and input matches, including paused members, and independently
records the active dispatch arguments. Preflight, execution and resume use the
same frozen dispatch arguments and batch order.


On a dedicated local-full CI machine, `--reset-exclusive-fixture` enables one
exclusive Compose reset before an invocation whose native declarations include
an MV isolation member. The SQL loop uses the actual selection arguments once per suite. Other invocations consume the supplied endpoints. The shared
project uses ordinary `up -d --wait --no-recreate` and persists across runs.
See the [fixture setup](../../docker/iceberg-rest/README.md).

`resume` reads the frozen selection while its run and preparation are current.
It retains a completed side. After the old invocation and resources settle, it
reruns the entire incomplete side. `compose` reads the saved run and can address
an older run using `--run-id`. A successful nonempty verification reports
`PASS`. An empty Workspace, SQL and System selection reports `NO_OBLIGATIONS`
with exit 0. Read the result status to claim verification. Record joint full
verification as `NOT_RUN` until its own results are available.

Development and regular nextest skip embedded Loom tests. Development
records model matches as deferred to full regression after expanding the impact
selection. Non-model heavy items still participate. The frozen selection is
schema 8. Interpret older records with their original version.

System discovery reports default, explicit, and paused scenarios. The full and
development entrypoints launch selected scenarios with the bound Server via a
single `--binary` argument. Each role and replacement launch uses that Server
and captures its own build-information and runtime identity.

Actual SQL execution requires a config through `--sql-config` or
`NOVAROCKS_SQL_TEST_CONFIG`, plus the selected fixture publication and dataset
inputs. Keep the target and prepared programs stable during execution.

Development selection retains individual Rust test and workspace doctest
obligations. The `workspace nextest and doctests` stage remains in the
inventory as a manual regression obligation. Development defers the aggregate before reading results. Deferred stage failures
and unresolved cleanup remain visible in `deferred_scopes` and can still block
the development conclusion. Individual passes never manufacture a stage PASS.

When only workspace doctest remains, resume may run one batch with an already
satisfied regular nextest scope from that run.
Before launch, `selection.json.resume_exception` records the reason, pending and
repeated scopes, prior qualifying execution, exact filterset and batch output.
The derived composition retains this reference. New failures in the repeated
scope enter the normal conflict rules; old cancellation and cleanup facts remain.
With no eligible regular scope, or another unmet target, the gap stays `not_run`.
This exception never uses helpers/manual/heavy tests to fill an empty selection,
creates no doctest executor/index, and does not retry the batch in a loop.
System invocations use `--role-template-dir` with the repository's
`tools/ci/fixtures/system-scenarios-base` FE/BE template by default. Development
verification can select another template with `--system-role-template-dir`.
The frozen selection records the resolved directory and tree SHA-256. A
subsequent invocation checks its actual template against those inputs.

### G15 retained materials

| Material | Owner facts and consumer boundary |
|---|---|
| `run.json`, `source-start.json`, `source-end.json` | The run references its preparation. Source observations retain HEAD, dirty state and full Git porcelain. |
| `execution-index.json` | Native batch checkpoints preserve execution, exits and cleanup. A closed domain can contribute even if a later domain is interrupted. |
| `invocations/*.started.json`, final `*.json` | Run and attempt ownership, frozen selected members, argv/cwd, declared environment facts and program paths. Development-side starts also retain planned batches and native material paths. The final record adds the observed exit and cleanup references. |
| System `system-invocation.json` | One journal per nonempty System invocation with ordered batches, effective budget, and native members marked not started, started or finished. Scenario evidence, teardown and the monitored process exit provide separate facts. |
| System `scenario-evidence.json`, `scenario-effective-launch-config.json` | Schema 6 binds the role-template directory and tree digest to the invocation. The exact schema 4 effective launch artifact supplies both recorded digests and contains a schema 2 product report for every role. |
| System `scenario-teardown.json` | Schema 1 fixture/cluster cleanup facts, partial startup monitor responsibility and external resources, separate from scenario evidence. Total process exit is not cleanup proof. |
| External resource registration | Atomic pre-side-effect owner/id/label/PID fact and released/cleanup_failed settlement; recursive collection preserves unsettled or corrupt records. Registration is no deletion authority. See [System owner rule](../../tests/system-test-runner/README.md#声明与收束材料). |
| SQL `--results-file` | Schema 2 JSONL run, selected members and per-batch profiles, terminal case, suite lifecycle and one common end. Case identity, actual oracles, verification policy, failure fingerprints and snapshots remain native producer facts. Missing end or cleanup leaves the side incomplete. |
| `selection.json`, `compositions/*/composition.json` | Native units and scopes selected before execution; derived source/result/completeness/applicability/disposition, retained counterexamples, deferrals and cleanup obligations. They never modify JUnit, SQL records, scenario evidence or the G6a index. |
| `cleanup-confirmation.json` | Independent observation of exact recorded resources or monitor facts. `confirm-cleanup` queries containers, networks and volumes with the recorded Compose label; it performs no cleanup. `--observation` preserves supplemental manual material but does not itself discharge obligations. |
| Registration delta | `verification/registration.py` derives new/still-failing/last-pass-open/closed/infrastructure/quarantine states. A later pass alone does not close a failure; closure needs a linked fix and qualifying revalidation. No shared issue service is created. |

[dispositions.json](baselines/dispositions.json) supplies expiring, owned exact SQL
failure fingerprints and quarantine records. It does not rewrite raw failures or
excuse missing execution, diagnostic-only verification or cleanup violations.
See the [workflow guide](../../docs/guides/zh/developer-guide/testing/workflow.md)
for inputs, examples and result interpretation.

## PR checks and manual regression

The [PR workflow](../../.github/workflows/admission.yml) runs `precheck` (formatting)
and `rust-checks` (locked metadata, dependency policy, unused dependencies,
Clippy). Each cancels previous jobs of its own kind on the same PR. Tool caches
are separate from Cargo downloads. Both tool versions are checked on hits and
misses. The [documentation workflow](../../.github/workflows/docs-links.yml) has its own
triggers. `docs-links` checks committed Markdown. `docs-reference` builds the
product and runs `docs-reference.sh check` against its declarations.

```bash
tools/ci/local-full-ci.sh --scope default
tools/ci/local-full-ci.sh --scope default --collect-all
tools/ci/local-full-ci.sh --scope full --sql-config "$NOVAROCKS_SQL_TEST_CONFIG"
tools/ci/local-full-ci.sh --scope full --sql-config "$NOVAROCKS_SQL_TEST_CONFIG" --collect-all
```

Before either full command, load the prepared roles, endpoints and
[HMS environment](../../tests/sql/fixtures/iceberg-hms/README.md). Use a fresh
namespace pair and a TOML file with its receipt. Specifying the file explicitly
authorizes this run to consume and clean up that pair. Paths inside it stay
relative to the TOML. This skips local provisioning and config generation.
System uses the original environment. Without the flag, ordinary preparation
runs and the HMS suite stops even if an old receipt is readable.

Default is implicit for whole runs. Keep cross-process 1FE+3BE and native
profiles. For partial diagnostics omit scope and collection. `--cargo-only`
ends after regular Rust and declaration checks. Both scopes reuse the same
run's preparation for `check-declarations`. Full also runs the ignored Loom
selection with that preparation and dedicated Loom and Miri stages with their
own toolchains. Unset external `LOOM_*` controls. Prepare offline dependencies,
nightly, Miri, rust-src and its offline standard library first.

Read `logs/ci-full/<run>/summary.md`, `declarations.json`, `invocations/`,
`collection/` and the native results together. Collection continues only after
complete, safely terminated assertions. Applicable default dispositions retain
the original failure. Full blocks on every raw failure. A connected scope in
`request.json` identifies available dispatch support. Only the original
`outcome.json` and same-run member records establish completion. `--from <run-directory>` writes only a fresh SQL report under
`logs/ci-reclassify/`. Preserve the original directory for triage.

The manual System stage selects the native default or, for full, every
unpaused scenario in registration order. Check `system/dispatch.json` for the
ordered plan, profile batches and individual calls. A single read-only
`--check-run-inputs` must bind the entire selection before the first child.
Inspect `system/input-issues.json` on refusal. Supply the prepared images,
receipts and mounts described in the [System guide](../../tests/system-test-runner/README.md).
Each child receives its own bindings and one `--only` under
`test-run.py functional-side`. Inspect the journal, original failure sources,
executor wait, wrapper exit, registration closure and teardown together.
Only confirmed assertions with successful cleanup can continue collection.
A later cleanup retry cannot erase the initial failure.

History rechecks the raw attachment and invocation materials under the saved
run. It compares the separate harness `history_sha256`, template, declared
environment, platform and member inputs. Fixed endpoints, role connections,
image identities and client versions remain significant. Retain the original
tree privately. Unknown conditions cannot establish a passing ancestor.

The SQL loop checks discovery and each invocation against the unfiltered
declaration. Default includes regular cases. Full includes every active case
once, with HMS serialized. See `sql/dispatch.json` for finished calls and
`sql/input-issues/` for refusals. In a dedicated window only, an explicit
`--reset-exclusive-fixture` allows one reset for each selected MV invocation
after native preflight confirms the exclusive project. A changed binding
stops execution. Resolve missing Spark files, local Trino images, and READY
publications with the input owner before retrying. If HMS cleanup did not
finish, the preparer must reconcile the original names before another run.

### Reading a manual run

Start with the printed `summary.md` and its link to `coverage.json`. The latter
joins `inventory/`, `declarations.json`, native invocation records and the
original decisions. For a unit in `members`, check `required`, `selected`,
`state` and each observation. Follow its `invocation_id` into `calls` for the
exit, batch plan, completion and relative `refs`. An unknown count means
enumeration was unavailable. A failed assertion can have complete evidence.
Setup failures can leave many failed rows without executing any of those tests.
The workspace doctest is one batch. Missing coverage output is reported
separately and leaves the manual exit unchanged.

Service and preparation failures leave coverage gaps and stop collection.
Read the first assertion failure separately from the final stop and cleanup.
History checks the original effective config and native evidence before
comparing member inputs, sessions and expected assertions. Query IDs, observed
row counts and temporary READY schemas are observations. Missing bindings
or unknown failure origins cannot establish a first product failure.

Keep the complete directory and its access restrictions. SQL row differences
are registered under the failing observation's `attachments`. Explicit external
directories need separate handling. Logs, queries and actual rows can contain
sensitive data. Never publish the raw tree just because the summary is safe.

```bash
# Supply paths to retained runs. The output directory must be new.
tools/ci/regression-report.sh --run "$original" --output "$new_directory"
tools/ci/regression-report.sh --run "$original" --history "$earlier" \
  --history "$archive" --retest "$rerun" --fix "$fix_commit"
```

Read the independent `summary.md` and `comparison.json`. Only supply histories
you intend to inspect. The command checks same-name observations against
recorded definitions, inputs, effective conditions and native evidence. Run
from a checkout containing the commits for ancestry checks. Without local
Git objects it can still display observations. The interval excludes the last
comparable passing commit and includes the first visible failing commit on
the target ancestry. A retest preserves the original failure. A successful
report command only confirms reading and writing the report.

## Dependency and lint policy

Dependency direction belongs to crate structure and review, following the
[SPI](../../docs/guides/zh/developer-guide/development/spi-boundary.md) and
[Memory](../../docs/guides/zh/developer-guide/development/memory-boundary.md) guides and
[ADR-0190](../../docs/adr/ADR-0190-dependency-direction-by-structure-and-review.md). CI does not add dependency-boundary,
source-shape or product-prerequisite checks.

`Cargo dependency policy` runs `cargo deny --locked check bans licenses sources`
under the root `deny.toml`. It also runs in the fail-fast
`--cargo-only` chain. It does not fetch the advisory database or check registry
index yanked status. Versions remain owned by the root manifest and `Cargo.lock`.
This supply-chain policy does not establish architectural direction, reject local
path replacements or prove product compatibility; source requirements outside
its coverage need review and behavioral evidence.

Advisory discovery is a manual local check. A maintainer runs it on a regular
cadence. It is not a PR check, not a dev-verify
selection, and not part of any verification layer. See
[ADR-0240](../../docs/adr/ADR-0240-advisory-discovery-is-a-manual-local-check.md).

```bash
python3 tools/ci/dependency-advisories.py [--output DIR] [--repo DIR]
```

`--repo` defaults to the repository that contains the script. `--output`
defaults to `<repo>/logs/dependency-advisories/<UTC yyyymmddTHHMMSSZ>/`. The
directory is created if absent. A nonempty directory is rejected (exit 2) and
previous results are never overwritten. `logs/` is gitignored.

The command writes `cargo-update.stdout`, `cargo-update.stderr`,
`cargo-deny.stdout`, `cargo-deny.stderr`, `exit`, `summary.json` and
`summary.md`. `summary.md` is also printed to stdout.

It checks `cargo deny --version` against the single
`NOVA_CI_CARGO_DENY_VERSION` declaration in `.github/workflows/admission.yml`,
refreshes the index with `cargo update --dry-run`, then runs
`cargo deny --format json --locked check advisories`. A version mismatch, a
missing or duplicate declaration, or a failed refresh is exit 2 and does not
run the check.

Exit codes: `0` is pass; when the check ran, the process exit code is
cargo-deny's; `2` is a command-level input error. The exit code is not
rewritten to match the summary label.

Outcomes are `pass`, `findings` (vulnerability, unsound, unmaintained, notice,
yanked) and `input-error`. Removable exceptions (`advisory-not-detected`,
`yanked-not-detected`) are listed separately. Input errors stay visible when
findings are also present.

Each finding includes the direct inbound crate names and a fix class.
`compatible` means a candidate version from the dry-run satisfies patched or
unaffected, or a yanked crate has a compatible candidate.
`major-or-exception` means there is no newer compatible version, or the
candidate is still affected. `unknown` means ranges or the advisory database
could not be read. Apply the candidate and run the command again to confirm
it; the dry-run candidate can differ from `cargo update -p`.

Provenance is recorded per field: advisory database URL, full commit, commit
time, fetch time, index refresh, declared and actual cargo-deny version, and
start time. One unreadable field does not blank the others.

The command records whether `Cargo.lock` and `deny.toml` were unchanged. It
does not modify them, and it does not restore them.

A fix is an ordinary PR. Use `cargo update -p <crate>` for a compatible
candidate. When a major bump or an exception is required, add an exact
`deny.toml` exception that names the inbound edge, the owner and the exit
path. Delete exceptions the summary lists as removable. Put the before and
after summaries in the PR description. Run advisory discovery manually.

The next two stages, in order, are `unused dependencies` and
`unused dependencies tests`. Manual regression runs both. PR checks run the first. The first uses **cargo-machete 0.9.2** with `--with-metadata`,
scanning only top-level directories containing root-workspace members derived
from locked Cargo metadata. The virtual root and `vendor/` packages with
independent workspaces/locks are excluded. The stage checks that `Cargo.lock`
remains unchanged. Nonzero tool exits fail the stage. Any stderr line beginning
`error when handling ` also fails it, because this version can return 0 after a
manifest analysis error. The second stage tests the integration, including that
partial-analysis case. Stage logs are `cargo-machete.log` and
`cargo-machete-test.log`.

Remove unused dependencies. For a genuine false positive, use the owning
package's `[package.metadata.cargo-machete] ignored` with a TOML comment
explaining the macro/generated-code use or required feature activation. Use
`renamed` when the dependency and imported crate names differ. Do not remove a
feature-activating dependency without checking feature resolution.

Install the pinned local tool with:

```bash
cargo install cargo-machete --version 0.9.2 --locked
```

The `cargo clippy` stage is strict for workspace members:
`ci_main_cargo clippy --all-targets -- -D warnings`. The wrapper fixes
`--workspace --profile dev --locked` and the worktree `target/`. Its effective
Cargo command is:

```bash
cargo clippy --workspace --profile dev --locked --target-dir target --all-targets -- -D warnings
```

Strictness is scoped to this CI stage, not a workspace-wide
`warnings = "deny"`, `#![deny(warnings)]`, or `RUSTFLAGS` policy. The arguments
after `--` are passed to Clippy; dependencies outside the workspace are not
thereby made Clippy targets.

The shared baseline follows only the relaxations common to Databend and
RisingWave: `[workspace.lints.clippy] result_large_err = "allow"` and the root
`clippy.toml` value `too-many-arguments-threshold = 10`. `large_enum_variant`
and `type_complexity` retain Clippy's defaults; project-specific relaxations
from only one comparison project are not adopted. New local exceptions use
`#[expect(lint, reason = "...")]`, not `#[allow]`, so an obsolete exception
becomes visible. A `rust-toolchain.toml` upgrade must fix newly emitted lints
or justify a baseline adjustment under the same alignment rule.

`novarocks-rpc-trust` separately denies `clippy::disallowed_methods` and
`clippy::disallowed_types` at the crate root; its local `clippy.toml` forbids
configuration-source/filesystem APIs and direct Tonic endpoint connections.
Clippy reads the nearest `clippy.toml`; configurations do not merge. The root
file sets the argument threshold to 10, and rpc-trust's nearer file repeats
that value alongside its local restrictions. If the root configuration changes,
copy its shared entries into rpc-trust's configuration too.

## Focused verification

```bash
bash tools/ci/tests/local-full-ci-classification-test.sh
bash tools/ci/tests/system-scenarios-stage-test.sh
python3 tools/ci/tests/test-run-test.py
```

The Python suite uses controlled executors for lifecycle/control-flow checks and,
when nextest is installed, a dependency-free real Rust fixture with its own
target. Mocked scripts prove command/selection control flow, not NovaRocks product
execution. Native Linux x86_64 remains a separate required validation target;
Linux arm64, QEMU or cross-compilation does not satisfy that requirement.
Set `NOVA_CI_TEST_EVIDENCE_ROOT` to a unique directory to retain generated fixture
sources, actual commands, raw outputs and indices; rebuildable fixture target
caches stay in the worktree and are removed after verification. The governance
entry retains these regression materials under its own run directory.

When simple Rust tests are unexpectedly slow on macOS, follow the official
[nextest macOS Developer Tools guidance](https://nexte.st/docs/installation/macos/)
and inspect actual executions as needed. The entry does not automatically change
system authorization or treat a microbenchmark as a performance gate.
