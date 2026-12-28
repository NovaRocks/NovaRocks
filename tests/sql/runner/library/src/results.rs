// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::types::*;
use anyhow::{Context, Result};
use regex::Regex;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Escape a single TSV cell value so it can be safely written to a TSV file.
///
/// Characters that would break TSV row / column framing are backslash-escaped:
///   `\` → `\\`,  `\n` → `\n`,  `\r` → `\r`,  `\t` → `\t`
///
/// The escape sequences use the traditional two-character backslash forms so
/// the result is always a single printable line.
pub fn escape_cell(cell: &str) -> String {
    let mut out = String::with_capacity(cell.len());
    for ch in cell.chars() {
        match ch {
            '\\' => out.push_str(r"\\"),
            '\n' => out.push_str(r"\n"),
            '\r' => out.push_str(r"\r"),
            '\t' => out.push_str(r"\t"),
            c => out.push(c),
        }
    }
    out
}

/// Unescape a single TSV cell value that was written by [`escape_cell`].
pub fn unescape_cell(cell: &str) -> String {
    let mut out = String::with_capacity(cell.len());
    let mut chars = cell.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some(c) => {
                    // Unknown escape: preserve both characters verbatim.
                    out.push('\\');
                    out.push(c);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
pub fn split_row(line: &str) -> Vec<String> {
    line.split('\t').map(unescape_cell).collect()
}

/// The expected file is expanded before canonical cell validation. Keep both
/// projections so conversion can retain the original placeholder author.
pub fn load_expected_results_with_variables(
    path: &Path,
    variables: &HashMap<String, String>,
) -> Result<BTreeMap<usize, ResultSet>> {
    let source =
        fs::read_to_string(path).with_context(|| format!("read golden {}", path.display()))?;
    let expanded = crate::fixture_context::render_expected(&source, variables);
    let template = crate::golden::GoldenFile::parse_template(&source, &expanded)?;
    let mut sets = BTreeMap::new();
    for (source, expanded) in template
        .source()
        .sections
        .iter()
        .zip(&template.expanded().sections)
    {
        let mut set = project_golden_blocks(&expanded.blocks)?;
        set.golden = Some(GoldenSection {
            source: source.clone(),
            expanded: expanded.clone(),
        });
        sets.insert(expanded.step, set);
    }
    Ok(sets)
}
#[cfg(test)]
pub fn load_expected_results(
    path: &Path,
    _multi_step: bool,
    _marker: &Regex,
    _single_step: Option<usize>,
) -> Option<BTreeMap<usize, ResultSet>> {
    match load_expected_results_with_variables(path, &HashMap::new()) {
        Ok(sets) => Some(sets),
        Err(error) => {
            eprintln!(
                "failed to load canonical golden {}: {error:#}",
                path.display()
            );
            None
        }
    }
}

/// Flat views serve existing EXPLAIN, metadata and textual assertions only.
/// Golden equality always compares the original typed blocks separately.
pub fn project_golden_blocks(blocks: &[crate::golden::Block]) -> Result<ResultSet> {
    use crate::golden::Block;
    let mut result = ResultSet::default();
    for block in blocks {
        let (names, rows) = match block {
            Block::Typed { types, names, rows } => {
                let signatures = types
                    .iter()
                    .map(|ty| crate::golden::parse_type(ty))
                    .collect::<Result<Vec<_>>>()?;
                let contents = rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .zip(&signatures)
                            .map(|(cell, sig)| {
                                Ok(match crate::golden::parse_cell(sig, cell)? {
                                    novarocks_test_trino_client::TrinoValue::Text(value) => value,
                                    novarocks_test_trino_client::TrinoValue::Binary(_) => {
                                        crate::golden::parse_text(cell)?
                                    }
                                    _ => cell.clone(),
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                (names.clone(), contents)
            }
            Block::Shell { exit, lines } => (
                vec![exit.clone()],
                lines.iter().map(|line| vec![line.clone()]).collect(),
            ),
            Block::Legacy { .. } => {
                let old = crate::golden::legacy::read_legacy(block)?;
                (old.header, old.rows)
            }
        };
        if result.header.is_empty() {
            result.header = names;
        } else {
            result.rows.push(names);
        }
        result.rows.extend(rows);
    }
    Ok(result)
}

pub fn execution_golden(step: &SqlStep, execution: &QueryExecution) -> Result<GoldenSection> {
    let mut blocks = if crate::shell::is_shell_step(&step.sql) {
        vec![
            execution
                .shell_result
                .clone()
                .context("shell execution omitted its output block")?,
        ]
    } else {
        crate::golden::execution::blocks_from_results(&execution.typed_results)?
    };
    for block in &mut blocks {
        if let crate::golden::Block::Typed { rows, .. } = block {
            *rows = normalize_explain_output_rows(step, rows);
        }
    }
    let section = crate::golden::Section {
        step: step.query_number,
        blocks,
    };
    Ok(GoldenSection {
        source: section.clone(),
        expanded: section,
    })
}

pub fn write_result_file(
    path: &Path,
    sets: &BTreeMap<usize, ResultSet>,
    _multi_step: bool,
) -> Result<()> {
    let mut source = crate::golden::GoldenFile::default();
    let mut expanded = crate::golden::GoldenFile::default();
    for (number, set) in sets {
        let golden = set
            .golden
            .as_ref()
            .context("recorded result lacks typed golden blocks")?;
        anyhow::ensure!(
            golden.source.step == *number && golden.expanded.step == *number,
            "recorded section identity mismatch"
        );
        source.sections.push(golden.source.clone());
        expanded.sections.push(golden.expanded.clone());
    }
    let text = source.render_template(&expanded)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, text).with_context(|| format!("write canonical golden {}", path.display()))
}

#[cfg(test)]
pub fn parse_output(stdout: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let lines: Vec<&str> = stdout
        .lines()
        .map(|line| line.trim_end_matches('\r'))
        .filter(|line| !line.trim().is_empty())
        .collect();

    if lines.is_empty() {
        return (vec![], vec![]);
    }

    let header = split_row(lines[0]);
    let rows = lines[1..].iter().map(|line| split_row(line)).collect();
    (header, rows)
}

#[cfg(test)]
pub fn render_output(header: &[String], rows: &[Vec<String>]) -> String {
    let mut lines = Vec::new();
    if !header.is_empty() {
        lines.push(header.join("\t"));
    }
    lines.extend(rows.iter().map(|row| row.join("\t")));
    lines.join("\n")
}

pub fn verify_text_assertions(step: &SqlStep, execution: &QueryExecution) -> (bool, String) {
    let haystack = execution.text_output.as_str();
    for needle in &step.meta.result_contains {
        if !haystack.contains(needle) {
            return (
                false,
                format!("result missing required substring {:?}", needle),
            );
        }
    }
    if !step.meta.result_contains_any.is_empty()
        && !step
            .meta
            .result_contains_any
            .iter()
            .any(|needle| haystack.contains(needle))
    {
        return (
            false,
            format!(
                "result missing all required substrings {:?}",
                step.meta.result_contains_any
            ),
        );
    }
    for needle in &step.meta.result_not_contains {
        if haystack.contains(needle) {
            return (
                false,
                format!("result unexpectedly contains substring {:?}", needle),
            );
        }
    }
    if let Err(reason) = verify_result_rows(&step.meta, &execution.header, &execution.rows) {
        return (false, reason);
    }
    (true, String::new())
}

/// Selects the rows named by `@result_rows_where`, requires exactly
/// `@result_rows_count` of them, and requires each to carry every
/// `@result_rows_expect` cell. Failures print the selected rows in full, so a
/// job that reached the wrong terminal state reports its own error columns.
fn verify_result_rows(
    meta: &QueryMeta,
    header: &[String],
    rows: &[Vec<String>],
) -> std::result::Result<(), String> {
    let Some(expected_count) = meta.result_rows_count else {
        return Ok(());
    };
    let selector = resolve_row_cells(header, &meta.result_rows_where)?;
    let expectations = resolve_row_cells(header, &meta.result_rows_expect)?;
    let selector_text = describe_cells(&meta.result_rows_where);
    let selected = rows
        .iter()
        .filter(|row| {
            selector
                .iter()
                .all(|(index, _, value)| row.get(*index).map(String::as_str) == Some(*value))
        })
        .collect::<Vec<_>>();
    if selected.len() != expected_count {
        let listing = selected
            .iter()
            .map(|row| format!("[{}]", describe_row(header, row)))
            .collect::<Vec<_>>()
            .join(" ");
        return Err(format!(
            "expected {expected_count} result row(s) where {selector_text}, found {} of {} row(s) {listing}",
            selected.len(),
            rows.len(),
        ));
    }
    for row in selected {
        for (index, column, value) in &expectations {
            if row.get(*index).map(String::as_str) != Some(*value) {
                return Err(format!(
                    "result row where {selector_text} expected {column}={value:?}: [{}]",
                    describe_row(header, row)
                ));
            }
        }
    }
    Ok(())
}

/// Resolves each `column=value` cell to its header position; a column the
/// result does not have is a failure, never a cell that silently matches
/// nothing.
fn resolve_row_cells<'a>(
    header: &[String],
    cells: &'a [(String, String)],
) -> std::result::Result<Vec<(usize, &'a str, &'a str)>, String> {
    cells
        .iter()
        .map(|(column, value)| {
            header
                .iter()
                .position(|name| name == column)
                .map(|index| (index, column.as_str(), value.as_str()))
                .ok_or_else(|| format!("result header {header:?} has no column {column:?}"))
        })
        .collect()
}

fn describe_cells(cells: &[(String, String)]) -> String {
    cells
        .iter()
        .map(|(column, value)| format!("{column}={value:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn describe_row(header: &[String], row: &[String]) -> String {
    header
        .iter()
        .zip(row)
        .map(|(column, value)| format!("{column}={value:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn parse_float(cell: &str) -> Option<f64> {
    let value = cell.parse::<f64>().ok()?;
    if value.is_finite() { Some(value) } else { None }
}

pub fn cell_equal(expected: &str, actual: &str, epsilon: Option<f64>) -> bool {
    if expected == actual {
        return true;
    }
    let Some(eps) = epsilon else {
        return false;
    };

    let Some(left) = parse_float(expected) else {
        return false;
    };
    let Some(right) = parse_float(actual) else {
        return false;
    };

    (left - right).abs() <= eps
}

pub fn compare_headers(expected: &[String], actual: &[String]) -> (bool, String) {
    if expected == actual {
        (true, String::new())
    } else {
        (
            false,
            format!(
                "header mismatch (actual={:?}, expected={:?})",
                actual, expected
            ),
        )
    }
}

pub fn compare_rows_ordered(
    expected_rows: &[Vec<String>],
    actual_rows: &[Vec<String>],
    epsilon: Option<f64>,
) -> (bool, String) {
    if expected_rows.len() != actual_rows.len() {
        return (
            false,
            format!(
                "row count mismatch (actual={}, expected={})",
                actual_rows.len(),
                expected_rows.len()
            ),
        );
    }

    for (row_idx, (expected_row, actual_row)) in
        expected_rows.iter().zip(actual_rows.iter()).enumerate()
    {
        if expected_row.len() != actual_row.len() {
            return (
                false,
                format!(
                    "column count mismatch at row {} (actual={}, expected={})",
                    row_idx,
                    actual_row.len(),
                    expected_row.len()
                ),
            );
        }

        for (col_idx, (expected_cell, actual_cell)) in
            expected_row.iter().zip(actual_row.iter()).enumerate()
        {
            if !cell_equal(expected_cell, actual_cell, epsilon) {
                return (
                    false,
                    format!(
                        "value mismatch at row {}, col {} (actual={}, expected={})",
                        row_idx, col_idx, actual_cell, expected_cell
                    ),
                );
            }
        }
    }

    (true, String::new())
}

pub fn normalized_cell_for_sort(cell: &str, epsilon: Option<f64>) -> String {
    let Some(eps) = epsilon else {
        return format!("s:{}", cell);
    };

    let Some(value) = parse_float(cell) else {
        return format!("s:{}", cell);
    };

    let bucket = (value / eps).round() as i64;
    format!("f:{}", bucket)
}

pub fn compare_rows_unordered(
    expected_rows: &[Vec<String>],
    actual_rows: &[Vec<String>],
    epsilon: Option<f64>,
) -> (bool, String) {
    if expected_rows.len() != actual_rows.len() {
        return (
            false,
            format!(
                "row count mismatch (actual={}, expected={})",
                actual_rows.len(),
                expected_rows.len()
            ),
        );
    }

    if epsilon.is_none() {
        let mut expected_counter: HashMap<Vec<String>, usize> = HashMap::new();
        let mut actual_counter: HashMap<Vec<String>, usize> = HashMap::new();

        for row in expected_rows {
            *expected_counter.entry(row.clone()).or_insert(0) += 1;
        }
        for row in actual_rows {
            *actual_counter.entry(row.clone()).or_insert(0) += 1;
        }

        if expected_counter == actual_counter {
            return (true, String::new());
        }

        let mut missing_detail = None;
        for (row, count) in &expected_counter {
            let actual_count = actual_counter.get(row).copied().unwrap_or(0);
            if *count > actual_count {
                missing_detail = Some(format!("missing row x{}: {:?}", count - actual_count, row));
                break;
            }
        }

        let mut extra_detail = None;
        for (row, count) in &actual_counter {
            let expected_count = expected_counter.get(row).copied().unwrap_or(0);
            if *count > expected_count {
                extra_detail = Some(format!(
                    "unexpected row x{}: {:?}",
                    count - expected_count,
                    row
                ));
                break;
            }
        }

        let mut details = Vec::new();
        if let Some(d) = missing_detail {
            details.push(d);
        }
        if let Some(d) = extra_detail {
            details.push(d);
        }

        return (false, details.join("; "));
    }

    let mut expected_sorted = expected_rows.to_vec();
    let mut actual_sorted = actual_rows.to_vec();

    let sort_by_epsilon = |a: &Vec<String>, b: &Vec<String>| -> Ordering {
        let ka: Vec<String> = a
            .iter()
            .map(|cell| normalized_cell_for_sort(cell, epsilon))
            .collect();
        let kb: Vec<String> = b
            .iter()
            .map(|cell| normalized_cell_for_sort(cell, epsilon))
            .collect();
        ka.cmp(&kb)
    };

    expected_sorted.sort_by(sort_by_epsilon);
    actual_sorted.sort_by(sort_by_epsilon);
    compare_rows_ordered(&expected_sorted, &actual_sorted, epsilon)
}

pub fn compare_result_sets(
    expected_header: &[String],
    expected_rows: &[Vec<String>],
    actual_header: &[String],
    actual_rows: &[Vec<String>],
    order_sensitive: bool,
    epsilon: Option<f64>,
) -> (bool, String) {
    let (ok, msg) = compare_headers(expected_header, actual_header);
    if !ok {
        return (false, msg);
    }

    if order_sensitive {
        compare_rows_ordered(expected_rows, actual_rows, epsilon)
    } else {
        compare_rows_unordered(expected_rows, actual_rows, epsilon)
    }
}

pub fn case_result_path(result_dir: &Path, case_id: &str) -> PathBuf {
    result_dir.join(format!("{}.result", case_id))
}

pub fn find_legacy_result_paths(result_dir: &Path, case_id: &str) -> Result<Vec<PathBuf>> {
    let prefix = format!("{}-", case_id);
    let mut paths = Vec::new();
    for entry in fs::read_dir(result_dir)
        .with_context(|| format!("read dir failed: {}", result_dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if file_name.starts_with(&prefix) && file_name.ends_with(".result") {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

/// Replace timing values in the canonical EXPLAIN ANALYZE header line
/// with literal `<MS>` tokens. Only cells matching
/// `^Planning: \d+ ms / Execution: \d+ ms / Rows: (\d+)$` are rewritten;
/// row count is preserved. All other cells pass through verbatim.
///
/// Resist the urge to normalize more — silent normalization is how
/// plan-shape drift hides.
pub fn normalize_explain_timing_cell(cell: &str) -> String {
    use std::sync::OnceLock;
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"^Planning: \d+ ms / Execution: \d+ ms / Rows: (\d+)$")
            .expect("static regex compiles")
    });
    match re.captures(cell) {
        Some(caps) => format!(
            "Planning: <MS> ms / Execution: <MS> ms / Rows: {}",
            caps.get(1).unwrap().as_str(),
        ),
        None => cell.to_string(),
    }
}

/// Apply `normalize_explain_timing_cell` to every cell of every row.
pub fn normalize_explain_timing_rows(rows: &[Vec<String>]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|cell| normalize_explain_timing_cell(cell))
                .collect()
        })
        .collect()
}

/// Replace the sizes and costs of one plan estimate line with `<SIZE>` and
/// `<COST>`, keeping the row count and every `?`.
///
/// Row widths come from the data files a table was written with, and exchange
/// costs also depend on the number of nodes the plan is priced for, so these
/// numbers change with the environment while the plan stays the same. A line
/// that departs from the format in any way passes through verbatim, which
/// makes the comparison fail instead of hiding the change.
pub fn normalize_explain_estimates_cell(cell: &str) -> String {
    use std::sync::OnceLock;
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        let number = r"\d+(?:\.\d{2})?[kMGTPE]?";
        Regex::new(&format!(
            r"^(\s*(?:Estimates|Reorder joins cost ): \{{rows: (?:\?|\d+)) \((\?|{number}B)\), cpu: (\?|{number}), memory: (\?|{number}B), network: (\?|{number}B)\}}$"
        ))
        .expect("static regex compiles")
    });
    let Some(caps) = re.captures(cell) else {
        return cell.to_string();
    };
    let mask = |index: usize, token: &'static str| match &caps[index] {
        "?" => "?",
        _ => token,
    };
    format!(
        "{} ({}), cpu: {}, memory: {}, network: {}}}",
        &caps[1],
        mask(2, "<SIZE>"),
        mask(3, "<COST>"),
        mask(4, "<COST>"),
        mask(5, "<COST>"),
    )
}

/// The form of a step's own output that is recorded and compared.
///
/// Only actual output takes this path. A recorded result that still holds a
/// size or a cost must fail to compare.
pub fn normalize_explain_output_rows(step: &SqlStep, rows: &[Vec<String>]) -> Vec<Vec<String>> {
    let mut rows = rows.to_vec();
    if step.meta.normalize_explain_timing {
        rows = normalize_explain_timing_rows(&rows);
    }
    if !step.meta.exact_explain_estimates {
        for cell in rows.iter_mut().flatten() {
            *cell = normalize_explain_estimates_cell(cell);
        }
    }
    rows
}

/// The author declared an outcome that replaces recorded rows.
pub(crate) fn step_declares_no_recorded_result(meta: &QueryMeta) -> bool {
    meta.has_error_expectation()
        || meta.skip_result_check
        || !meta.result_contains.is_empty()
        || !meta.result_contains_any.is_empty()
        || !meta.result_not_contains.is_empty()
        || meta.result_rows_count.is_some()
}

pub fn step_allows_missing_expected_result(step: &SqlStep) -> bool {
    step_declares_no_recorded_result(&step.meta) || step_has_implicit_skip_result(step)
}

pub fn step_requires_recorded_result(step: &SqlStep) -> bool {
    !step_allows_missing_expected_result(step)
}

pub fn step_has_implicit_skip_result(step: &SqlStep) -> bool {
    let Ok(statements) =
        crate::session::split_trino_step_sql(&step.sql, step.meta.expect_trino_error.as_ref())
    else {
        // Invalid SQL must not silently waive the result assertion.
        return false;
    };
    statements
        .last()
        .is_some_and(|statement| statement_returns_no_rows(statement))
}

/// Whether the kind of one statement rules out a relation in its response.
pub(crate) fn statement_returns_no_rows(statement: &str) -> bool {
    // These table procedures return metric rows. Preserve the implicit
    // completion handling for the other table procedures.
    use novarocks_sql_parser::ast::TrinoStatement::*;
    match novarocks_sql_parser::parser::parse_statement(statement) {
        Ok(TableExecute(value)) => ![
            "add_files",
            "optimize",
            "optimize_manifests",
            "expire_snapshots",
            "remove_orphan_files",
        ]
        .iter()
        .any(|name| value.procedure_name.value.eq_ignore_ascii_case(name)),
        Ok(
            CreateCatalog(_)
            | DropCatalog(_)
            | CreateSchema(_)
            | DropSchema(_)
            | RenameSchema(_)
            | CreateTable(_)
            | CreateTableAsSelect(_)
            | DropTable(_)
            | RenameTable(_)
            | CreateView(_)
            | DropView(_)
            | RenameView(_)
            | RefreshView(_)
            | CreateMaterializedView(_)
            | DropMaterializedView(_)
            | RenameMaterializedView(_)
            | RefreshMaterializedView(_)
            | MaterializedViewExecute(_)
            | SetProperties(_)
            | CreateBranch(_)
            | DropBranch(_)
            | FastForwardBranch(_)
            | AddColumn(_)
            | RenameColumn(_)
            | DropColumn(_)
            | SetDefaultValue(_)
            | DropDefaultValue(_)
            | SetColumnType(_)
            | DropNotNullConstraint(_)
            | TruncateTable(_)
            | Insert(_)
            | Update(_)
            | Delete(_)
            | Merge(_)
            | SetSession(_)
            | SetRole(_)
            | SetPath(_)
            | SetTimeZone(_)
            | SetSessionAuthorization(_)
            | Use(_)
            | Analyze(_)
            | Grant(_)
            | GrantRoles(_)
            | Revoke(_)
            | RevokeRoles(_)
            | CreateRole(_)
            | DropRole(_)
            | CreateFunction(_)
            | DropFunction(_),
        ) => true,
        _ => false,
    }
}

pub fn step_retry_count(step: &SqlStep) -> usize {
    if step.meta.expect_trino_error.is_some() {
        1
    } else {
        step.meta.retry_count.unwrap_or(1)
    }
}

pub fn step_retry_interval(step: &SqlStep) -> Duration {
    Duration::from_millis(step.meta.retry_interval_ms.unwrap_or(1000))
}

pub struct MismatchArtifacts<'a> {
    pub root_dir: &'a Path,
    pub suite_name: &'a str,
    pub artifact_id: &'a str,
    pub expected: &'a crate::golden::Section,
    pub actual: &'a crate::golden::Section,
    pub reason: &'a str,
}
pub fn write_mismatch_artifacts(request: MismatchArtifacts<'_>) -> Result<PathBuf> {
    let suite_dir = request.root_dir.join(request.suite_name);
    fs::create_dir_all(&suite_dir)?;
    let out_dir = tempfile::Builder::new()
        .prefix(&format!("{}-", request.artifact_id))
        .tempdir_in(&suite_dir)?
        .keep();
    crate::golden::GoldenFile {
        sections: vec![request.expected.clone()],
    }
    .write(&out_dir.join("expected.result"))?;
    crate::golden::GoldenFile {
        sections: vec![request.actual.clone()],
    }
    .write(&out_dir.join("actual.result"))?;
    fs::write(out_dir.join("diff.txt"), format!("{}\n", request.reason))?;
    Ok(out_dir)
}
pub fn golden_actual_digest(
    section: &crate::golden::Section,
    order_sensitive: bool,
) -> Result<String> {
    let mut stable = section.clone();
    stable.step = 1;
    if !order_sensitive {
        for block in &mut stable.blocks {
            if let crate::golden::Block::Typed { rows, .. } = block {
                rows.sort();
            }
        }
    }
    let file = crate::golden::GoldenFile {
        sections: vec![stable],
    }
    .render()?;
    let (_, content) = file
        .split_once('\n')
        .context("golden digest section framing")?;
    Ok(crate::results_record::digest(content.as_bytes()))
}

#[cfg(test)]
mod cell_escape_tests {
    use super::*;

    #[test]
    fn round_trip_plain_string() {
        let s = "hello world";
        assert_eq!(unescape_cell(&escape_cell(s)), s);
    }

    #[test]
    fn round_trip_newline_in_cell() {
        let s = "line1\nline2";
        let escaped = escape_cell(s);
        // Escaped form must not contain a literal newline.
        assert!(
            !escaped.contains('\n'),
            "escaped cell must not contain newline"
        );
        assert_eq!(escaped, r"line1\nline2");
        assert_eq!(unescape_cell(&escaped), s);
    }

    #[test]
    fn round_trip_tab_in_cell() {
        let s = "col1\tcol2";
        let escaped = escape_cell(s);
        assert!(!escaped.contains('\t'), "escaped cell must not contain tab");
        assert_eq!(escaped, r"col1\tcol2");
        assert_eq!(unescape_cell(&escaped), s);
    }

    #[test]
    fn round_trip_backslash_in_cell() {
        let s = r"C:\path\file";
        let escaped = escape_cell(s);
        assert_eq!(escaped, r"C:\\path\\file");
        assert_eq!(unescape_cell(&escaped), s);
    }

    #[test]
    fn round_trip_mixed_special_chars() {
        let s = "a,b\nc\td\\e\r";
        let escaped = escape_cell(s);
        assert!(!escaped.contains('\n'));
        assert!(!escaped.contains('\r'));
        // tabs in this context are field separators; escaped tab must not be a real tab
        assert!(!escaped.contains('\t'));
        assert_eq!(unescape_cell(&escaped), s);
    }
}

#[cfg(test)]
mod normalize_explain_tests {
    use super::*;

    #[test]
    fn normalize_rewrites_only_header_cell() {
        let rows = vec![
            vec!["Planning: 12 ms / Execution: 345 ms / Rows: 7".to_string()],
            vec!["Some other line about Planning: 99 ms".to_string()],
            vec!["Planning: notdigits ms / Execution: 0 ms / Rows: 0".to_string()],
        ];
        let out = normalize_explain_timing_rows(&rows);
        assert_eq!(
            out[0][0],
            "Planning: <MS> ms / Execution: <MS> ms / Rows: 7"
        );
        assert_eq!(out[1][0], rows[1][0]); // non-header untouched
        assert_eq!(out[2][0], rows[2][0]); // header-shaped but non-digit, untouched
    }

    #[test]
    fn normalize_preserves_row_count() {
        let rows = vec![vec![
            "Planning: 1 ms / Execution: 2 ms / Rows: 42".to_string(),
        ]];
        let out = normalize_explain_timing_rows(&rows);
        assert_eq!(
            out[0][0],
            "Planning: <MS> ms / Execution: <MS> ms / Rows: 42"
        );
    }

    #[test]
    fn estimates_keep_rows_and_unknown_values() {
        for (actual, recorded) in [
            (
                "    Estimates: {rows: 1000 (9.77kB), cpu: 16M, memory: 500B, network: 9.77kB}",
                "    Estimates: {rows: 1000 (<SIZE>), cpu: <COST>, memory: <COST>, network: <COST>}",
            ),
            (
                "Estimates: {rows: ? (?), cpu: ?, memory: 0B, network: 0B}",
                "Estimates: {rows: ? (?), cpu: ?, memory: <COST>, network: <COST>}",
            ),
            (
                "  Reorder joins cost : {rows: 2 (18B), cpu: 1.50k, memory: 9B, network: ?}",
                "  Reorder joins cost : {rows: 2 (<SIZE>), cpu: <COST>, memory: <COST>, network: ?}",
            ),
        ] {
            assert_eq!(normalize_explain_estimates_cell(actual), recorded);
        }
    }

    #[test]
    fn estimates_of_another_format_stay_verbatim() {
        for cell in [
            "Estimates: {rows: 1000 (9.77kB), cpu: 16MB, memory: 500B, network: 9.77kB}",
            "Estimates: {rows: 1,000 (9.77kB), cpu: 16M, memory: 500B, network: 9.77kB}",
            "Estimates: {rows: 1000 (9.8kB), cpu: 16M, memory: 500B, network: 9.77kB}",
            "Estimates: {rows: 1000 (9.77kB), cpu: 16M, memory: 500B, network: 9.77kB} x",
            "SCAN Estimates: {rows: 1 (9B), cpu: 9, memory: 0B, network: 0B}",
            "Estimates : {rows: 1 (9B), cpu: 9, memory: 0B, network: 0B}",
            "Reorder joins cost: {rows: 1 (9B), cpu: 9, memory: 0B, network: 0B}",
        ] {
            assert_eq!(normalize_explain_estimates_cell(cell), cell);
        }
    }
}

#[cfg(test)]
mod implicit_skip_result_tests {
    use super::*;

    fn step(sql: &str) -> SqlStep {
        SqlStep {
            query_number: 1,
            sql: sql.to_string(),
            meta: QueryMeta::default(),
        }
    }

    #[test]
    fn queries_require_comparison_after_setup_statements() {
        for sql in [
            "SELECT 1",
            "USE x;\nselect 1;",
            "USE x; SET SESSION query_max_run_time = '60s'; SELECT 1;",
            "CREATE TABLE t (x INT); SELECT x FROM t;",
            "USE \"x;y\"; SELECT 'use x; set y=1'; -- trailing comment;",
            "USE x; /* setup; */ SELECT 1; /* trailing; */ ;",
            "USE x; WITH t AS (SELECT 1) SELECT * FROM t;",
            "USE x; SHOW TABLES;",
            "ALTER TABLE t EXECUTE optimize;",
            "ALTER TABLE t EXECUTE OPTIMIZE_MANIFESTS;",
            "SET SESSION iceberg.expire_snapshots_min_retention = '0s'; ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '0s');",
            "ALTER TABLE iceberg.db.t EXECUTE remove_orphan_files;",
            "ALTER TABLE t EXECUTE ADD_FILES(location => 's3://bucket/source', format => 'PARQUET');",
            "USE x; ALTER TABLE \"qualified\".\"table\" EXECUTE optimize;",
        ] {
            let step = step(sql);
            assert!(!step_has_implicit_skip_result(&step), "{sql}");
            assert!(step_requires_recorded_result(&step), "{sql}");
        }
    }

    #[test]
    fn final_non_rowset_statements_remain_implicitly_skipped() {
        for sql in [
            "USE x; SET SESSION query_max_run_time = '60s';",
            "USE x;",
            "CREATE TABLE t (x INT);",
            "USE x; INSERT INTO t VALUES (1);",
            "USE x; DROP TABLE t; -- trailing comment;",
            "USE x; REFRESH MATERIALIZED VIEW mv;",
            "ALTER TABLE t EXECUTE create_tag(name => 'tag');",
        ] {
            let step = step(sql);
            assert!(step_has_implicit_skip_result(&step), "{sql}");
            assert!(!step_requires_recorded_result(&step), "{sql}");
        }
    }

    #[test]
    fn malformed_batch_does_not_waive_comparison() {
        assert!(!step_has_implicit_skip_result(&step("USE x; SELECT '")));
    }
}

#[cfg(test)]
mod expected_error_code_result_classification_tests {
    use super::*;

    fn step_with_meta(meta: QueryMeta) -> SqlStep {
        SqlStep {
            query_number: 1,
            sql: "SELECT 1".to_string(),
            meta,
        }
    }

    #[test]
    fn step_allows_missing_expected_result_for_expect_error_code() {
        let step = step_with_meta(QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        });

        assert!(step_allows_missing_expected_result(&step));
    }

    #[test]
    fn step_requires_recorded_result_excludes_expect_error_code_steps() {
        let step = step_with_meta(QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        });

        assert!(!step_requires_recorded_result(&step));
    }

    #[test]
    fn sql_error_assertions_allow_missing_recorded_results() {
        for meta in [
            QueryMeta {
                expect_sql_code: Some("query.execution.unsupported".to_string()),
                ..QueryMeta::default()
            },
            QueryMeta {
                expect_sql_phase: Some(crate::sql_error_codes::SqlErrorPhase::Execution),
                ..QueryMeta::default()
            },
            QueryMeta {
                expect_error_at: Some(SqlErrorLocation { line: 2, column: 3 }),
                ..QueryMeta::default()
            },
        ] {
            let step = step_with_meta(meta);

            assert!(step.meta.has_error_expectation());
            assert!(step_allows_missing_expected_result(&step));
            assert!(!step_requires_recorded_result(&step));
        }
    }

    #[test]
    fn error_tier_alone_does_not_waive_a_recorded_result() {
        for tier in [SqlErrorTier::Drift, SqlErrorTier::Target] {
            let step = step_with_meta(QueryMeta {
                expect_error_tier: Some(tier),
                ..QueryMeta::default()
            });

            assert!(!step.meta.has_error_expectation());
            assert!(!step_allows_missing_expected_result(&step));
            assert!(step_requires_recorded_result(&step));
        }
    }

    fn analyze_jobs(rows: &[[&str; 4]]) -> QueryExecution {
        let header = ["job_id", "state", "table", "error_message"]
            .map(String::from)
            .to_vec();
        let rows = rows
            .iter()
            .map(|row| row.map(String::from).to_vec())
            .collect::<Vec<_>>();
        QueryExecution {
            shell_result: None,
            result_statements: Vec::new(),
            typed_results: Vec::new(),
            text_output: render_output(&header, &rows),
            header,
            rows,
            elapsed: Duration::ZERO,
        }
    }

    fn own_job_wait() -> SqlStep {
        step_with_meta(QueryMeta {
            skip_result_check: true,
            result_rows_where: vec![("table".to_string(), "own".to_string())],
            result_rows_count: Some(1),
            result_rows_expect: vec![("state".to_string(), "SUCCEEDED".to_string())],
            ..QueryMeta::default()
        })
    }

    #[test]
    fn result_rows_wait_is_not_satisfied_by_a_foreign_succeeded_job() {
        let pending = analyze_jobs(&[
            ["1", "SUCCEEDED", "foreign", ""],
            ["2", "COLLECTING", "own", ""],
        ]);
        // The whole-output wait this replaces passes on the foreign job.
        let substring = step_with_meta(QueryMeta {
            result_contains: vec!["SUCCEEDED".to_string()],
            ..QueryMeta::default()
        });
        assert!(verify_text_assertions(&substring, &pending).0);
        let (ok, reason) = verify_text_assertions(&own_job_wait(), &pending);
        assert!(!ok);
        assert!(reason.contains("expected state=\"SUCCEEDED\""), "{reason}");
        assert!(reason.contains("job_id=\"2\""), "{reason}");

        let done = analyze_jobs(&[
            ["1", "SUCCEEDED", "foreign", ""],
            ["2", "SUCCEEDED", "own", ""],
        ]);
        assert!(verify_text_assertions(&own_job_wait(), &done).0);
        assert!(step_allows_missing_expected_result(&own_job_wait()));
    }

    #[test]
    fn result_rows_wait_reports_its_own_terminal_failure() {
        let failed = analyze_jobs(&[
            ["1", "SUCCEEDED", "foreign", ""],
            ["2", "FAILED", "own", "publish rejected"],
        ]);
        let (ok, reason) = verify_text_assertions(&own_job_wait(), &failed);
        assert!(!ok);
        assert!(
            reason.contains("error_message=\"publish rejected\""),
            "{reason}"
        );
        assert!(!reason.contains("foreign"), "{reason}");
    }

    #[test]
    fn result_rows_wait_requires_the_exact_number_of_owned_rows() {
        for rows in [
            vec![["1", "SUCCEEDED", "foreign", ""]],
            vec![["1", "SUCCEEDED", "own", ""], ["2", "SUCCEEDED", "own", ""]],
        ] {
            let (ok, reason) = verify_text_assertions(&own_job_wait(), &analyze_jobs(&rows));
            assert!(!ok);
            assert!(
                reason.contains("expected 1 result row(s) where table=\"own\""),
                "{reason}"
            );
        }

        let misnamed = step_with_meta(QueryMeta {
            result_rows_where: vec![("tbl".to_string(), "own".to_string())],
            result_rows_count: Some(1),
            ..QueryMeta::default()
        });
        let (ok, reason) =
            verify_text_assertions(&misnamed, &analyze_jobs(&[["1", "SUCCEEDED", "own", ""]]));
        assert!(!ok);
        assert!(reason.contains("has no column \"tbl\""), "{reason}");
    }
}

#[cfg(test)]
mod mismatch_artifact_tests {
    #[test]
    fn mismatch_artifacts_retain_distinct_attempts() {
        let temp = tempfile::tempdir().unwrap();
        let mut attempts = Vec::new();
        for actual in ["wrong-one", "wrong-two"] {
            let path = super::write_mismatch_artifacts(super::MismatchArtifacts {
                root_dir: temp.path(),
                suite_name: "suite",
                artifact_id: "case-query1",
                expected: &crate::golden::Section {
                    step: 1,
                    blocks: vec![crate::golden::Block::Typed {
                        types: vec!["varchar".into()],
                        names: vec!["answer".into()],
                        rows: vec![vec!["42".into()]],
                    }],
                },
                actual: &crate::golden::Section {
                    step: 1,
                    blocks: vec![crate::golden::Block::Typed {
                        types: vec!["varchar".into()],
                        names: vec!["answer".into()],
                        rows: vec![vec![actual.into()]],
                    }],
                },
                reason: "different rows",
            })
            .unwrap();
            attempts.push((path, actual));
        }
        assert_ne!(attempts[0].0, attempts[1].0);
        for (path, actual) in attempts {
            assert_eq!(
                std::fs::read_to_string(path.join("actual.result")).unwrap(),
                format!("-- query 1\n-- types\tvarchar\nanswer\n{actual}\n")
            );
        }
    }
}
