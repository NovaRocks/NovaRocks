// SPDX-License-Identifier: Apache-2.0
//! Per-node JOIN budgets fixed before submission. The workload envelopes
//! below are acceptance conditions. The original query peak up to first
//! build custody checks them, including bookkeeping and concurrent Tasks.
//! A larger prefix fails the run. Neither limit uses a measured peak.
use super::{
    BACKENDS, JOIN_CONSUMER, JoinCase, QueryLifecycleFailureSite, QueryLifecycleStructuredSnapshot,
    ScenarioContext, ScenarioLaunchConfig, SqlSession, StatementSpec, TestClusterOwner,
    observed_statement, write_artifact,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_execution_types::QueryId;
use novarocks_observation_markers::{
    EXCHANGE_CUSTODY_COMMITTED, EXCHANGE_SNAPSHOT, ObservationAction, QUERY_MEMORY_RELEASED,
    WRITER_DIAGNOSTIC,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

pub(super) const INPUT: &str = file!();
// A file is one split. Choose the largest power-of-two partition of
// the 2048-row load that leaves a gap even with both Exchange edges.
// The Parquet read setting has a separate lower bound of 128 rows.
pub(super) const FILE_ROWS: u64 = 32;
const WIDTH: u64 = 2048;
const PAYLOAD: u64 = FILE_ROWS * WIDTH;
const FOOTER: u64 = 64 * 1024; // fs::SMALL_FILE_PROBE_MAX_BYTES
const FILE: u64 = PAYLOAD + FOOTER; // checked against each actual file below
const DOP: u64 = 4;
const ENGINE_ROWS: u64 = 8192; // ENGINE_OUTPUT_POLICY
const ROOT: u64 = ENGINE_ROWS * (8 + 8); // both BIGINT aggregate outputs
const KEY_COUNT: u64 = 393_216;

#[derive(Clone, Copy)]
pub(super) struct Budget {
    pub(super) prefix: u64,
    pub(super) build: u64,
}

impl Budget {
    pub(super) fn limit(self) -> Result<u64> {
        ensure!(
            self.build.saturating_sub(self.prefix) >= 2,
            "JOIN has no integral limit strictly between prefix {} and build {}",
            self.prefix,
            self.build
        );
        Ok(self.prefix + (self.build - self.prefix) / 2)
    }
}

// Two sets of scan Drivers. Include raw file, dictionary, converted page
// and the edge already offered to the downstream admission. An unordered
// receiver may take one oversize head only when empty (exchange_slots).
// Account separately for encoding scratch, already admitted publishers
// beyond the sink watermark and the receiver's dequeued pages.
const fn wide_prefix(rows: u64) -> u64 {
    let payload = rows * WIDTH;
    let file = payload + FOOTER;
    let page = payload + rows * (8 + 16 + 8);
    let scans = 2 * DOP * (file + payload + 2 * page);
    // One shared partitioning budget and one sink watermark per edge.
    let sending = 2 * payload + DOP * (file + file);
    let receiving = file + DOP * (file + page);
    scans + 2 * (sending + receiving) + ROOT
}
const BUILD_ROWS: u64 = 6 * 2048;
pub(super) const WIDE: Budget = Budget {
    prefix: wide_prefix(FILE_ROWS),
    // A partitioned join must have at least one Worker with this many
    // distinct payloads before publishing its table. No per-Worker
    // even split, particular rejecting Worker or probe memory assumed.
    build: BUILD_ROWS.div_ceil(BACKENDS as u64) * WIDTH,
};

pub(super) fn check_partitions(rows: &[u64]) -> Result<()> {
    ensure!(
        rows.len() == BACKENDS
            && rows.iter().all(|&n| (1..=BUILD_ROWS).contains(&n))
            && rows.iter().sum::<u64>() == BUILD_ROWS,
        "partitioned JOIN did not retain the complete build: {rows:?}"
    );
    Ok(())
}

// Each singleton source produces up to one 8192-row BIGINT page per turn.
// Charge both entire input columns, both send and receive windows on each
// side, and the original, encoded and decoded page in each direction.
const KEYS_PAGE: u64 = ENGINE_ROWS * 8;
const KEYS_UNIT: u64 = KEYS_PAGE + FOOTER;
const WORD: u64 = size_of::<usize>() as u64;
pub(super) const KEYS: Budget = Budget {
    prefix: 2 * (KEY_COUNT * 8 + 2 * PAYLOAD + 2 * KEYS_PAGE + KEYS_UNIT) + ROOT,
    // build_projection keeps BulkAssignments (partition and KeyId)
    // alongside build_csr's 3 cells per class and one scatter row per
    // occurrence. The Direct directory has an ID and presence bit per
    // slot. Hash Class alone stores two words per distinct key, even
    // before charging Directory buckets. N is a multiple of 64.
    build: KEY_COUNT * (2 + 3 + 1 + 1) * WORD + KEY_COUNT / 8,
};

fn work_dir(root: &Path, index: usize) -> PathBuf {
    root.join("join-work").join(format!("be-{index}"))
}

pub(super) fn launch(root: &Path) -> Result<ScenarioLaunchConfig> {
    let mut config = ScenarioLaunchConfig::default();
    let overlay = &mut config.config_overlay;
    for (key, bytes) in [
        ("exchange.max-buffer-size", PAYLOAD),
        ("sink.max-buffer-size", PAYLOAD),
        // group_output_policy divides this across distinct streams.
        ("driver.max-page-partitioning-buffer-size", PAYLOAD),
    ] {
        overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            key,
            format!("{bytes}B"),
        );
    }
    // Defer speculative split reads. Unstarted Parquet preparation needs
    // the eight-byte footer trailer, independent of the active scan.
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Sidecar,
        "novarocks.runtime.prefetch-input-bytes-per-stream",
        "7",
    );
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Sidecar,
        "novarocks.runtime.prefetch-max-candidates",
        "1",
    );
    for index in 0..BACKENDS {
        let dir = work_dir(root, index);
        fs::create_dir_all(&dir)?;
        let path = dir.canonicalize()?.join("novarocks.log");
        overlay.set(
            RoleTarget::Be(index),
            RoleFile::Config,
            "log.path",
            path.to_string_lossy().into_owned(),
        );
        overlay.set(RoleTarget::Be(index), RoleFile::Log, "", "INFO");
        overlay.set(
            RoleTarget::Be(index),
            RoleFile::Log,
            "novarocks::query_memory",
            "DEBUG",
        );
    }
    Ok(config)
}

pub(super) fn statement(sql: &str) -> StatementSpec {
    let mut spec = observed_statement(sql);
    spec.observations.extend(
        (0..BACKENDS).map(|index| (index, ObservationAction::ExchangeSnapshot.as_str(), None)),
    );
    spec
}

pub(super) fn check_files(context: &mut ScenarioContext, session: &mut SqlSession) -> Result<()> {
    let result = session.execute(
        "SELECT content,file_path,file_format,record_count,file_size_in_bytes
         FROM capacity.geometry.\"samples$files\" ORDER BY file_path",
    )?;
    let files = crate::scenarios::exchange_flow::file_geometry(&result)?;
    write_artifact(context, "rejection-join-files.json", &json!(files))?;
    ensure!(
        files
            .iter()
            .all(|(content, _, format, rows, bytes)| *content == 0
                && format == "PARQUET"
                && (1..=FILE_ROWS as i64).contains(rows)
                && (1..=FILE as i64).contains(bytes))
            && files.iter().map(|row| row.3).sum::<i64>() == 12_288,
        "JOIN inputs exceed the declared independent Parquet scan geometry"
    );
    Ok(())
}

fn value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace().find_map(|token| {
        let (name, value) = token.split_once('=')?;
        (name == key).then_some(value.trim_matches('"'))
    })
}

fn number(line: &str, key: &str) -> Result<u64> {
    value(line, key)
        .with_context(|| format!("missing {key}: {line}"))?
        .parse()
        .with_context(|| format!("invalid {key}: {line}"))
}

struct Capture<'a> {
    prepared: &'a BTreeSet<String>,
    generation: u64,
    limit: u64,
    case: &'a JoinCase,
}

#[derive(Default)]
struct Build {
    task: String,
    node: u64,
    prefix: Option<u64>,
    retained_bytes: u64,
    retained_before_limit: u64,
    closed: BTreeMap<u64, u64>,
}

impl Build {
    fn observe(&mut self, line: &str, original: &Capture<'_>) -> Result<()> {
        let task = value(line, "task").context("JOIN input omitted its Task")?;
        let node = number(line, "node")?;
        let rows = number(line, "retained_rows")?;
        let peak = number(line, "peak_bytes")?;
        let slot = number(line, "slot")?;
        let inputs = number(line, "input_slots")?;
        ensure!(
            original.prepared.contains(task)
                && rows > 0
                && slot < inputs
                && number(line, "query_generation")? == original.generation
                && number(line, "query_memory_limit_per_node")? == original.limit
                && value(line, "consumer") == Some(JOIN_CONSUMER)
                && (original.case.narrow_keys || value(line, "retained_text") == Some("true")),
            "JOIN capture did not identify the original retained build: {line}"
        );
        if self.prefix.is_none() {
            self.task = task.to_owned();
            self.node = node;
        }
        ensure!(
            task == self.task && node == self.node,
            "multiple JOIN builds cannot share one retention witness"
        );
        // Concurrent drivers may publish in a different order. The query
        // high-water mark is monotone across all of their original samples.
        self.prefix = Some(self.prefix.map_or(peak, |current| current.min(peak)));
        let bytes = value(line, "builder_bytes")
            .context("missing build memory")?
            .parse::<i64>()?;
        let bytes = bytes.max(0) as u64;
        self.retained_bytes = self.retained_bytes.max(bytes);
        if peak < original.limit && value(line, "closing") == Some("false") {
            self.retained_before_limit = self.retained_before_limit.max(bytes);
        }
        if value(line, "closing") == Some("true") {
            ensure!(
                self.closed.insert(slot, rows).is_none(),
                "duplicate closed JOIN input slot"
            );
        }
        Ok(())
    }

    fn check(&self, case: &JoinCase, peak: u64, failed: Option<&str>, healthy: bool) -> Result<()> {
        let before = self.prefix.unwrap_or(peak);
        ensure!(
            before <= peak && before <= case.budget.prefix,
            "JOIN prefix peak {before} exceeds its declared envelope {} or final peak {peak}",
            case.budget.prefix
        );
        if let Some(identity) = failed {
            ensure!(
                // The wide partitioned JOIN shares a per-node account with
                // both scan Tasks. Whichever next allocates can report the
                // refusal. Require positive original build custody *before*
                // crossing the limit, never just a closing sample. The
                // narrow index case additionally targets the builder Task.
                (!case.narrow_keys || self.task == identity) && self.retained_before_limit > 0,
                "rejecting Task {identity} lacks original pre-limit {JOIN_CONSUMER} custody on this Worker"
            );
        }
        if healthy && self.prefix.is_some() {
            let rows = self.closed.values().sum::<u64>();
            let complete = if case.narrow_keys {
                rows == case.expected.0 as u64 && peak >= case.budget.build
            } else {
                (1..=BUILD_ROWS).contains(&rows) && peak >= rows * WIDTH
            };
            ensure!(
                complete,
                "successful JOIN did not retain its local build on {}: {:?}",
                self.task,
                self.closed
            );
        }
        Ok(())
    }
}

pub(super) fn failure_task(terminal: &QueryLifecycleStructuredSnapshot) -> Result<Option<String>> {
    if terminal.failure_fact.is_none() {
        return Ok(None);
    }
    match &terminal.failure_site {
        Some(
            QueryLifecycleFailureSite::Task { identity, .. }
            | QueryLifecycleFailureSite::TaskControl { identity },
        ) => Ok(Some(identity.to_string())),
        site => anyhow::bail!("JOIN memory refusal did not identify an original Task: {site:?}"),
    }
}

pub(super) struct Evidence {
    pub(super) role: Value,
    pub(super) captured: bool,
    pub(super) retained_bytes: u64,
    pub(super) closed_rows: u64,
}

pub(super) struct Original<'a> {
    pub(super) case: &'a JoinCase,
    pub(super) limit: u64,
    pub(super) terminal: &'a QueryLifecycleStructuredSnapshot,
    pub(super) failed: Option<&'a str>,
}

impl Original<'_> {
    pub(super) fn verify(
        &self,
        context: &mut ScenarioContext,
        index: usize,
        process: &str,
        tasks: &BTreeSet<(u32, u32)>,
    ) -> Result<Evidence> {
        let query = QueryId::new(
            self.terminal.process_namespace as i64,
            self.terminal.local_sequence as i64,
        )
        .to_string();
        let attempt = self.terminal.attempt_id.to_string();
        let path = work_dir(context.scenario_root(), index).join("novarocks.log");
        let release = loop {
            let log = fs::read_to_string(&path)
                .with_context(|| format!("read JOIN Work {}", path.display()))?;
            if let Some(line) = log.lines().find(|line| {
                line.contains(QUERY_MEMORY_RELEASED)
                    && value(line, "query") == Some(query.as_str())
                    && value(line, "attempt") == Some(attempt.as_str())
                    && value(line, "backend") == Some(process)
            }) {
                break line.to_owned();
            }
            std::thread::park_timeout(
                context
                    .remaining("await exact JOIN Work retirement")?
                    .min(std::time::Duration::from_millis(20)),
            );
        };
        let generation = number(&release, "query_generation")?;
        let peak = number(&release, "peak_bytes")?;
        ensure!(
            generation > 0 && number(&release, "limit_bytes")? == self.limit,
            "JOIN effective node limit differs from its original statement: {release}"
        );
        let prepared = tasks
            .iter()
            .map(|(stage, id)| format!("{query}/stage-{stage}/task-{id}@{process}"))
            .collect::<BTreeSet<_>>();
        if let Some(failed) = self.failed {
            ensure!(
                prepared.contains(failed),
                "rejecting Task {failed} was not prepared for this execution on {process}"
            );
        }
        let original = Capture {
            prepared: &prepared,
            generation,
            limit: self.limit,
            case: self.case,
        };
        let managed = context.handle().be_log_contents(index)?;
        let mut build = Build::default();
        let prefix = format!("{query}/");
        let mut lines = Vec::new();
        for line in managed.lines().filter(|line| {
            line.contains(WRITER_DIAGNOSTIC)
                && value(line, "event") == Some("inner_join_build_keys_retained")
                && value(line, "attempt") == Some(attempt.as_str())
                && value(line, "task").is_some_and(|task| task.starts_with(&prefix))
        }) {
            build.observe(line, &original)?;
            lines.push(line);
        }
        build.check(
            self.case,
            peak,
            self.failed,
            self.terminal.failure_fact.is_none(),
        )?;
        let execution = self
            .terminal
            .execution_id
            .as_deref()
            .context("missing JOIN execution")?;
        let mut largest_unit = 0;
        for line in managed.lines().filter(|line| {
            line.contains(EXCHANGE_SNAPSHOT)
                && value(line, "event") == Some(EXCHANGE_CUSTODY_COMMITTED)
                && value(line, "execution_id") == Some(execution)
        }) {
            let stage = number(line, "destination_stage")?;
            let task = number(line, "destination_task")?;
            if build.task == format!("{query}/stage-{stage}/task-{task}@{process}") {
                largest_unit = largest_unit.max(number(line, "wire_bytes")?);
            }
        }
        let unit_bound = if self.case.narrow_keys {
            KEYS_UNIT
        } else {
            FILE
        };
        ensure!(
            largest_unit <= unit_bound,
            "JOIN Exchange unit {largest_unit} exceeds declared {unit_bound} bytes"
        );
        if !self.case.narrow_keys && build.prefix.is_some() {
            ensure!(
                largest_unit > 0,
                "partitioned build lacks original Exchange delivery"
            );
        }
        Ok(Evidence {
            role: json!({"work_release":release,"rejecting_task":self.failed,"build_task":build.task,"builder_bytes_before_limit":build.retained_before_limit,"build_captures":lines,"prefix_peak_bytes":build.prefix.unwrap_or(peak),"largest_build_unit_bytes":largest_unit}),
            captured: build.prefix.is_some(),
            retained_bytes: if self.failed.is_some() {
                build.retained_before_limit
            } else {
                build.retained_bytes
            },
            closed_rows: build.closed.values().sum(),
        })
    }
}

// Compare the original untrimmed Trino response to the structured failure.
// Stage numbers are the FE's presentation of the execution's own stage IDs.
fn display_size(bytes: u64) -> String {
    let unit = bytes.checked_ilog2().unwrap_or(0) / 10;
    let scale = 1_u64 << (10 * unit);
    let suffix = ["B", "kB", "MB", "GB", "TB", "PB", "EB"][unit as usize];
    if bytes.is_multiple_of(scale) {
        format!("{}{suffix}", bytes / scale)
    } else {
        let rounded = (u128::from(bytes) * 100 + u128::from(scale / 2)) / u128::from(scale);
        format!("{}.{:02}{suffix}", rounded / 100, rounded % 100)
    }
}

pub(super) fn check_client(
    terminal: &QueryLifecycleStructuredSnapshot,
    error: &super::TrinoError,
) -> Result<()> {
    let detail = terminal
        .failure_detail
        .as_deref()
        .context("JOIN rejection omitted its consumer detail")?;
    check_message(
        terminal.failure_fact.context("missing JOIN failure")?,
        detail,
        &error.message,
    )
}

pub(super) fn check_message(fact: super::FailureFact, detail: &str, message: &str) -> Result<()> {
    use novarocks_execution_types::local_memory::{
        LocalMemoryConsumer, LocalMemoryConsumers, LocalMemoryLimitFacts,
    };
    let facts =
        LocalMemoryLimitFacts::from_failure(fact, detail).context("invalid JOIN limit facts")?;
    let header = format!(
        "Query exceeded per-node memory limit of {} [Allocated: {}{}, Delta: {}",
        display_size(facts.limit_bytes),
        if facts.allocated_bytes < 0 { "-" } else { "" },
        display_size(facts.allocated_bytes.unsigned_abs()),
        display_size(facts.delta_bytes)
    );
    let tail = message
        .strip_prefix(&header)
        .and_then(|tail| tail.strip_suffix(']'))
        .context("JOIN client memory quantities differ from the original failure")?;
    let consumers = LocalMemoryConsumers::decode(detail).context("invalid JOIN consumer facts")?;
    if consumers.is_empty() {
        ensure!(tail.is_empty(), "client invented JOIN consumers");
        return Ok(());
    }
    let mut rendered = tail
        .strip_prefix(", Top Consumers: {")
        .and_then(|list| list.strip_suffix('}'))
        .context("missing complete JOIN consumer list")?
        .split(", ");
    let mut named = BTreeSet::new();
    for entry in consumers {
        let (name, amount) = rendered
            .next()
            .and_then(|text| text.split_once('='))
            .context("incomplete JOIN consumer")?;
        let matches = match entry.consumer {
            LocalMemoryConsumer::Stage(_) => name
                .strip_prefix("Stage ")
                .is_some_and(|n| n.parse::<u32>().is_ok()),
            LocalMemoryConsumer::Named(expected) => name == expected,
        };
        ensure!(
            matches && entry.bytes > 0 && amount == display_size(entry.bytes) && named.insert(name),
            "client JOIN consumer disagrees with the original ranking: {name}={amount}"
        );
    }
    ensure!(rendered.next().is_none(), "unexpected JOIN consumers");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_build_covers_skew_without_assuming_balanced_partitions() {
        check_partitions(&[1, 2, BUILD_ROWS - 3]).unwrap();
        assert!(check_partitions(&[4096, 4096, 4095]).is_err());
        assert!(check_partitions(&[BUILD_ROWS]).is_err());
        assert!(check_partitions(&[1, BUILD_ROWS - 1, 0]).is_err());
        assert!(wide_prefix(2 * FILE_ROWS) >= WIDE.build);
    }

    #[test]
    fn join_budget_requires_original_custody_and_rejects_an_oversized_prefix() {
        let case = &super::super::JOIN_CASES[0];
        let prepared = BTreeSet::from(["original".to_string(), "peer".to_string()]);
        let source = Capture {
            prepared: &prepared,
            generation: 12,
            limit: case.high_limit,
            case,
        };
        let line = format!(
            "task=original node=3 slot=0 input_slots=4 query_generation=12 query_memory_limit_per_node={} retained_text=true retained_rows=4096 consumer={JOIN_CONSUMER} peak_bytes=100 builder_bytes=70 closing=true",
            case.high_limit
        );
        let mut build = Build::default();
        build.observe(&line, &source).unwrap();
        build.check(case, case.budget.build, None, true).unwrap();
        assert!(
            build
                .check(case, case.budget.build, Some("original"), false)
                .is_err()
        );
        let active = line.replace("closing=true", "closing=false");
        build.observe(&active, &source).unwrap();
        build
            .check(case, case.budget.build, Some("original"), false)
            .unwrap();
        build
            .check(case, case.budget.build, Some("peer"), false)
            .unwrap();
        let narrow = &super::super::JOIN_CASES[1];
        assert!(
            build
                .check(narrow, narrow.budget.build, Some("peer"), false)
                .is_err()
        );
        let mut late = Build::default();
        late.observe(
            &active.replace("peak_bytes=100", &format!("peak_bytes={}", case.high_limit)),
            &source,
        )
        .unwrap();
        assert_eq!(late.retained_before_limit, 0);
        for invalid in [
            line.replace("generation=12", "generation=99"),
            line.replace("original", "outsider"),
            line.replace("retained_text=true", "retained_text=false"),
            line.replace(JOIN_CONSUMER, "other"),
        ] {
            assert!(Build::default().observe(&invalid, &source).is_err());
        }
        build.prefix = Some(case.budget.prefix + 1);
        assert!(
            build
                .check(case, case.budget.build, Some("original"), false)
                .is_err()
        );
        assert!(
            Build::default()
                .check(case, case.budget.prefix + 1, None, false)
                .is_err()
        );
    }
}
