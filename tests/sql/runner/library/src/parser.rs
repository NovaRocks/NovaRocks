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

use crate::config::{case_placeholder_variables, parse_bool, substitute_placeholders};
use crate::engine_error_codes::EngineErrorCode;
use crate::production_sql_error_descriptors;
use crate::sql_error_codes::{SqlErrorDescriptor, SqlErrorPhase, lookup_sql_error_descriptor};
use crate::statement_detail_directive::StatementDetailDirective;
use crate::statement_stats_directive::{StatementStatsDirective, StatementStatsScope};
use crate::types::*;
use anyhow::{Context, Result, bail, ensure};
use novarocks_dev_controls::{parse_runner_rfo_kind, runner_rfo_kind_names};
use regex::Regex;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

pub(crate) const MV_INDEX_FIRST_SCAN_HOLD_TAG: &str = "test-capability:mv-index-first-scan-hold";
pub(crate) const MV_DOCUMENT_OBSERVATION_TAG: &str = "test-capability:mv-document-observation";

pub(crate) fn validate_test_capability_tags(tags: &[String]) -> Result<()> {
    for tag in tags {
        if !tag.starts_with("test-capability:") {
            bail!(
                "ordinary @tags value {tag:?} is not supported; declare test features in suite.toml"
            );
        }
        if tag != MV_DOCUMENT_OBSERVATION_TAG && tag != MV_INDEX_FIRST_SCAN_HOLD_TAG {
            bail!("unknown reserved test capability tag: {tag}");
        }
    }
    Ok(())
}

/// Scan raw SQL content (before placeholder substitution) for `${case_db}` and
/// `${case_db_N}` references.  Returns the resolved database names in order.
/// Index 0 is the primary `${case_db}`, index 1 is `${case_db_2}`, etc.
pub fn detect_case_dbs(raw_content: &str, variables: &HashMap<String, String>) -> Vec<String> {
    let mut indices: BTreeSet<usize> = BTreeSet::new();

    if raw_content.contains("${case_db}") {
        indices.insert(0);
    }
    for n in 2..=9 {
        let placeholder = format!("${{case_db_{}}}", n);
        if raw_content.contains(&placeholder) {
            // Secondary database implies primary is also needed.
            indices.insert(0);
            indices.insert(n - 1);
        }
    }

    indices
        .into_iter()
        .filter_map(|idx| {
            let key = if idx == 0 {
                "case_db".to_string()
            } else {
                format!("case_db_{}", idx + 1)
            };
            variables.get(&key).cloned()
        })
        .collect()
}

pub fn parse_meta_line(line: &str, meta_re: &Regex) -> Option<(String, String)> {
    let captures = match meta_re.captures(line.trim()) {
        Some(captures) => captures,
        None => {
            // The legacy metadata regex skips empty values. This explicit
            // finite declaration must reach its validator even when empty.
            let body = line
                .trim()
                .strip_prefix("--")?
                .trim_start()
                .strip_prefix('@')?;
            let leading_key = body
                .split(|ch: char| ch == '=' || ch.is_whitespace())
                .next()?
                .to_ascii_lowercase();
            if leading_key == StatementDetailDirective::NAME
                || StatementStatsScope::from_directive_name(&leading_key).is_some()
            {
                return Some((leading_key, String::new()));
            }
            let bare_key = body.trim().to_ascii_lowercase();
            if matches!(
                bare_key.as_str(),
                "expect_trino_error"
                    | "expect_update_count"
                    | "iceberg_view_fixture"
                    | "iceberg_view_fixture_unchanged"
                    | "non_trino"
                    | "skip_trino"
                    | "only_trino"
            ) {
                return Some((bare_key, String::new()));
            }
            let (key, value) = body.split_once('=')?;
            return (matches!(
                key.trim().to_ascii_lowercase().as_str(),
                "expect_trino_error"
                    | "expect_update_count"
                    | "iceberg_view_fixture"
                    | "iceberg_view_fixture_unchanged"
                    | "native_observation_attempts"
                    | "non_trino"
                    | "skip_trino"
                    | "only_trino"
                    | "publication_catalog_fault_target"
                    | "publication_catalog_fault_timing"
                    | "be_log_contains"
                    | "be_log_not_contains"
                    | "be_log_count_at_least"
                    | "be_log_be_count_at_least"
                    | "cancel_query_after_be_log_contains"
                    | "kill_fe_after_be_log_contains"
                    | "kill_be_after_be_log_contains"
                    | "tags"
            ) && value.trim().is_empty())
            .then(|| (key.trim().to_ascii_lowercase(), String::new()));
        }
    };
    let key = captures.get(1)?.as_str().to_lowercase();
    let value = captures.get(2)?.as_str().trim().to_string();
    Some((key, value))
}

fn legacy_name_line_has_sequential_tag(line: &str) -> bool {
    let Some(body) = line.trim().strip_prefix("--").map(str::trim_start) else {
        return false;
    };
    if !body
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("name:"))
    {
        return false;
    }
    body.split_whitespace()
        .any(|token| token.eq_ignore_ascii_case("@sequential"))
}

fn parse_imv_stateless_rebuild(raw: &str) -> anyhow::Result<ImvStatelessDirective> {
    let mut parts = raw.split(',').map(str::trim).filter(|s| !s.is_empty());
    let mv = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("@imv_stateless_rebuild requires an MV name"))?
        .to_string();
    let mut level = ImvStatelessLevel::Package;
    let mut catalog = None;
    for part in parts {
        if let Some(value) = part.strip_prefix("level=") {
            level = match value {
                "baseline" => ImvStatelessLevel::Baseline,
                "package" => ImvStatelessLevel::Package,
                "provenance" => ImvStatelessLevel::Provenance,
                other => anyhow::bail!("unknown @imv_stateless_rebuild level `{other}`"),
            };
        } else if let Some(value) = part.strip_prefix("catalog=") {
            catalog = Some(value.to_string());
        } else {
            anyhow::bail!("unknown @imv_stateless_rebuild option `{part}`");
        }
    }
    Ok(ImvStatelessDirective { mv, level, catalog })
}

fn parse_publication_service_hold(raw: &str) -> anyhow::Result<PublicationServiceHoldDirective> {
    let mut parts = raw.split(',').map(str::trim);
    let table = parts.next().unwrap_or_default();
    if table.is_empty() {
        bail!("publication_service_hold must name namespace.table");
    }
    let actor = match parts.next() {
        None | Some("actor=sql") => PublicationServiceActor::Sql,
        Some("actor=shell") => PublicationServiceActor::Shell,
        Some(other) => bail!("invalid publication_service_hold actor `{other}`"),
    };
    if parts.next().is_some() {
        bail!("publication_service_hold has too many options");
    }
    Ok(PublicationServiceHoldDirective {
        table: table.to_string(),
        actor,
    })
}

#[derive(Clone, Copy)]
enum MetadataNameBinding {
    Bound,
    LiteralDefinition,
}

fn view_fixture_names(value: &str, binding: MetadataNameBinding) -> Option<regex::Captures<'_>> {
    if matches!(binding, MetadataNameBinding::Bound) && value.contains('$') {
        return None;
    }
    static NAMES: LazyLock<Regex> = LazyLock::new(|| {
        let ident = r"(?:[a-zA-Z0-9_]|\$\{[a-zA-Z0-9_.-]+\})+";
        Regex::new(&format!(r"^(?:(?:({ident})\.)?({ident})\.)?({ident})$"))
            .expect("view fixture name pattern")
    });
    NAMES.captures(value)
}

fn parse_view_fixture_target(
    value: &str,
    binding: MetadataNameBinding,
) -> Result<IcebergViewFixtureTarget> {
    let captures = view_fixture_names(value, binding)
        .filter(|names| names.get(2).is_some())
        .context("Iceberg view fixture target requires plain [catalog.]namespace.view names")?;
    Ok(IcebergViewFixtureTarget {
        catalog: captures.get(1).map(|value| value.as_str().to_string()),
        namespace: captures[2].to_string(),
        view: captures[3].to_string(),
    })
}

fn parse_view_fixture(
    raw: &str,
    binding: MetadataNameBinding,
) -> Result<IcebergViewFixtureDirective> {
    let parts = raw.split(':').map(str::trim).collect::<Vec<_>>();
    let (endpoint, target, sample, storage_table) = match parts.as_slice() {
        [endpoint, target, sample] => (*endpoint, *target, *sample, None),
        [endpoint, target, sample, storage_table] => {
            (*endpoint, *target, *sample, Some(*storage_table))
        }
        _ => bail!(
            "@iceberg_view_fixture requires endpoint:[catalog.]namespace.view:sample[:storage-table-name]"
        ),
    };
    let endpoint = match endpoint {
        "rest" => IcebergViewFixtureEndpoint::Rest,
        "rest-mv" => IcebergViewFixtureEndpoint::RestMv,
        _ => bail!("@iceberg_view_fixture endpoint must be rest or rest-mv"),
    };
    let sample = match sample {
        "trino-mv" => IcebergViewFixtureSample::TrinoMv,
        "spark-mv" => IcebergViewFixtureSample::SparkMv,
        _ => bail!("@iceberg_view_fixture sample must be trino-mv or spark-mv"),
    };
    let storage_table = storage_table
        .map(|name| {
            ensure!(
                view_fixture_names(name, binding).is_some_and(|names| names.get(2).is_none()),
                "@iceberg_view_fixture storage table requires a plain name"
            );
            Ok::<_, anyhow::Error>(name.to_owned())
        })
        .transpose()?;
    Ok(IcebergViewFixtureDirective {
        endpoint,
        target: parse_view_fixture_target(target, binding)?,
        sample,
        storage_table,
    })
}

/// A definition retains placeholder spelling; it grants no executable target.
/// Only the preserving-placeholder source loader selects this path. Concrete
/// names and every surrounding directive still use the ordinary SQL grammar.
fn parse_definition_publication_catalog_fault_target(
    raw: &str,
) -> Result<PublicationCatalogFaultTarget> {
    let template = Regex::new(
        r"^(?:[A-Za-z_]|\$\{[A-Za-z0-9_.-]+\})(?:[A-Za-z0-9_]|\$\{[A-Za-z0-9_.-]+\})*$",
    )?;
    let mut parts = Vec::new();
    for part in raw.split(',') {
        let (key, value) = part.trim().split_once('=').context(
            "publication_catalog_fault_target requires namespace=<namespace> and exactly one of table=<table> or view=<view>",
        )?;
        let value = value.trim();
        // Already quoted identifiers retain their original SQL grammar. Quote
        // an unquoted identifier template only as a literal definition name,
        // never by replacing a placeholder with a fabricated concrete value.
        let value = if value.contains("${") && !value.starts_with('"') {
            if !template.is_match(value) {
                bail!("invalid publication_catalog_fault_target identifier template");
            }
            format!(r#""{value}""#)
        } else {
            value.to_string()
        };
        parts.push(format!("{}={value}", key.trim()));
    }
    parse_publication_catalog_fault_target(&parts.join(","))
}

fn parse_publication_catalog_fault_target(raw: &str) -> Result<PublicationCatalogFaultTarget> {
    let mut namespace = None;
    let mut relation = None;
    let mut view_storage = false;
    for part in raw.split(',') {
        let (key, value) = part.trim().split_once('=').context(
            "publication_catalog_fault_target requires namespace=<namespace> and exactly one of table=<table> or view=<view>",
        )?;
        let slot = match key.trim() {
            "namespace" => &mut namespace,
            "table" => &mut relation,
            "view" => {
                view_storage = true;
                &mut relation
            }
            _ => bail!("unknown publication_catalog_fault_target key"),
        };
        if slot.is_some() || value.trim().is_empty() {
            bail!("publication_catalog_fault_target has an empty or duplicate name");
        }
        *slot = Some(value.trim());
    }
    let namespace = namespace.context("publication_catalog_fault_target requires namespace")?;
    let name = relation.context("publication_catalog_fault_target requires table or view")?;
    // Reuse the SQL object-name grammar, never a wildcard or inferred session scope.
    let command = format!("DROP TABLE {namespace}.{name}");
    let statement = novarocks_sql_parser::parser::parse_statement(&command)
        .map_err(|_| anyhow::anyhow!("invalid publication_catalog_fault_target SQL names"))?;
    let novarocks_sql_parser::ast::TrinoStatement::DropTable(drop) = statement else {
        bail!("publication_catalog_fault_target must name exactly one namespace.table");
    };
    let [namespace, table] = drop.table_name.parts.as_slice() else {
        bail!("publication_catalog_fault_target must name exactly one namespace.table");
    };
    if drop.exists
        || drop.table_name.span.start() != "DROP TABLE ".len()
        || drop.table_name.span.end() != command.len()
        || [namespace, table]
            .iter()
            .any(|part| part.value.is_empty() || part.value.contains('/'))
    {
        bail!("publication_catalog_fault_target must name an exact REST namespace.table");
    }
    let namespace = namespace.value.clone();
    let name = table.value.clone();
    Ok(if view_storage {
        PublicationCatalogFaultTarget::MaterializedViewStorage(IcebergViewFixtureTarget {
            catalog: None,
            namespace,
            view: name,
        })
    } else {
        PublicationCatalogFaultTarget::Table {
            namespace,
            table: name,
        }
    })
}

fn parse_publication_catalog_fault(raw: &str) -> anyhow::Result<PublicationCatalogFaultDirective> {
    let (action, fault) = raw
        .split_once(',')
        .ok_or_else(|| anyhow::anyhow!("@publication_catalog_fault requires <action>,<fault>"))?;
    let action = match action.trim() {
        "stage-create" => PublicationCatalogAction::StageCreate,
        "table-commit" => PublicationCatalogAction::TableCommit,
        "namespace-list" => PublicationCatalogAction::NamespaceList,
        "table-load" => PublicationCatalogAction::TableLoad,
        other => anyhow::bail!(
            "invalid @publication_catalog_fault action `{other}`; expected stage-create, table-commit, namespace-list, table-load"
        ),
    };
    let fault = match fault.trim() {
        "before-dispatch" => PublicationCatalogFault::BeforeDispatch,
        "before-dispatch-forbidden" => PublicationCatalogFault::BeforeDispatchForbidden,
        "before-dispatch-hold-for-concurrent-shell" => {
            PublicationCatalogFault::BeforeDispatchHoldForConcurrentShell
        }
        "before-requirement-check-hold-for-concurrent-shell" => {
            PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell
        }
        "after-commit-before-response" => PublicationCatalogFault::AfterCommitBeforeResponse,
        "after-commit-before-response-hide-table-load" => {
            PublicationCatalogFault::AfterCommitBeforeResponseHideTableLoad
        }
        "after-commit-hold-for-coordinator-kill" => {
            PublicationCatalogFault::AfterCommitHoldForCoordinatorKill
        }
        "incomplete-discovery" => PublicationCatalogFault::IncompleteDiscovery,
        "corrupt-package" => PublicationCatalogFault::CorruptPackage,
        other => anyhow::bail!(
            "invalid @publication_catalog_fault fault `{other}`; expected before-dispatch, before-dispatch-forbidden, before-dispatch-hold-for-concurrent-shell, before-requirement-check-hold-for-concurrent-shell, after-commit-before-response, after-commit-before-response-hide-table-load, after-commit-hold-for-coordinator-kill, incomplete-discovery, corrupt-package"
        ),
    };
    let compatible = matches!(
        (action, fault),
        (
            PublicationCatalogAction::StageCreate | PublicationCatalogAction::TableCommit,
            PublicationCatalogFault::BeforeDispatch
                | PublicationCatalogFault::BeforeDispatchForbidden
                | PublicationCatalogFault::AfterCommitBeforeResponse
                | PublicationCatalogFault::AfterCommitHoldForCoordinatorKill
        ) | (
            PublicationCatalogAction::TableCommit,
            PublicationCatalogFault::BeforeDispatchHoldForConcurrentShell
                | PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell
                | PublicationCatalogFault::AfterCommitBeforeResponseHideTableLoad
        ) | (
            PublicationCatalogAction::NamespaceList,
            PublicationCatalogFault::IncompleteDiscovery
        ) | (
            PublicationCatalogAction::TableLoad,
            PublicationCatalogFault::CorruptPackage
        )
    );
    if !compatible {
        anyhow::bail!(
            "invalid @publication_catalog_fault action/fault combination `{}` / `{}`",
            action.as_str(),
            fault.as_str()
        );
    }
    Ok(PublicationCatalogFaultDirective { action, fault })
}

fn parse_query_lifecycle_fault(raw: &str) -> anyhow::Result<QueryLifecycleFaultDirective> {
    let (kind, index) = raw.split_once(',').ok_or_else(|| {
        anyhow::anyhow!("@query_lifecycle_fault requires <kind>,<be_index>; received {raw:?}")
    })?;
    let kind = parse_runner_rfo_kind(kind.trim()).ok_or_else(|| {
        anyhow::anyhow!(
            "invalid query_lifecycle_fault kind {:?}; expected one of {}",
            kind.trim(),
            runner_rfo_kind_names().collect::<Vec<_>>().join(", ")
        )
    })?;
    let be_index = index
        .trim()
        .parse::<usize>()
        .with_context(|| format!("invalid query_lifecycle_fault BE index {:?}", index.trim()))?;
    Ok(QueryLifecycleFaultDirective { kind, be_index })
}

/// Resolve the exact registered log marker and validate any field filters.
/// SQL case loading calls this before observation grants can be planned.
pub(crate) fn parse_observation_marker(
    pattern: &str,
) -> Result<&'static novarocks_observation_markers::ObservationMarker> {
    let mut fields = pattern.split_whitespace();
    let name = fields.next().unwrap_or_default();
    let marker = novarocks_observation_markers::lookup(name)
        .ok_or_else(|| anyhow::anyhow!("unregistered marker {name:?} in pattern {pattern:?}"))?;
    for field in fields {
        if let Some((key, _)) = field.split_once('=')
            && !marker.keys.contains(&key)
        {
            bail!("unregistered field {key:?} for marker {name}");
        }
    }
    Ok(marker)
}

fn parse_kill_be_after_be_log_directive(raw: &str) -> anyhow::Result<KillBeAfterBeLogDirective> {
    let (be_index, pattern) = raw.split_once(',').ok_or_else(|| {
        anyhow::anyhow!(
            "@kill_be_after_be_log_contains requires <be_index>,<pattern>; received {raw:?}"
        )
    })?;
    let be_index = be_index
        .trim()
        .parse::<usize>()
        .with_context(|| format!("invalid kill_be_after_be_log_contains BE index {be_index:?}"))?;
    let pattern = pattern.trim();
    if pattern.is_empty() {
        bail!("@kill_be_after_be_log_contains pattern must not be empty");
    }
    Ok(KillBeAfterBeLogDirective {
        be_index,
        pattern: pattern.to_string(),
    })
}

fn parse_runtime_filter_total_at_least(
    raw: &str,
) -> anyhow::Result<RuntimeFilterTotalAtLeastExpectation> {
    let (metric, value) = raw.split_once(',').ok_or_else(|| {
        anyhow::anyhow!(
            "@expect_runtime_filter_total_at_least requires <metric>,<positive-value>; received {raw:?}"
        )
    })?;
    let metric = RuntimeFilterTotalMetric::parse(metric.trim()).ok_or_else(|| {
        anyhow::anyhow!(
            "invalid runtime-filter total metric {:?}; expected one of {}",
            metric.trim(),
            RuntimeFilterTotalMetric::valid_names()
        )
    })?;
    let value = value.trim().parse::<u64>().with_context(|| {
        format!(
            "invalid runtime-filter total lower bound {:?}",
            value.trim()
        )
    })?;
    if value == 0 {
        bail!("runtime-filter total lower bound must be positive");
    }
    Ok(RuntimeFilterTotalAtLeastExpectation { metric, value })
}

fn structured_assertion_mut(meta: &mut QueryMeta) -> &mut QueryLifecycleStructuredAssertion {
    meta.query_lifecycle_structured_assertion
        .get_or_insert_with(|| QueryLifecycleStructuredAssertion {
            runtime_filter_availability: None,
            runtime_filter_details: Vec::new(),
            runtime_filter_totals_at_least: Vec::new(),
        })
}

fn is_sequential_metadata(line: &str, meta_re: &Regex) -> bool {
    parse_meta_line(line.trim(), meta_re)
        .is_some_and(|(key, value)| key == "sequential" && parse_bool(&value).unwrap_or(false))
}

fn detect_case_sequential(lines: &[String], file_meta_lines: &[String], meta_re: &Regex) -> bool {
    file_meta_lines
        .iter()
        .any(|line| is_sequential_metadata(line, meta_re))
        || lines
            .iter()
            .any(|line| legacy_name_line_has_sequential_tag(line))
}

#[cfg(test)]
pub fn parse_meta(lines: &[String], meta_re: &Regex) -> Result<QueryMeta> {
    parse_meta_with_sql_error_descriptors(lines, meta_re, production_sql_error_descriptors())
}

#[cfg(test)]
fn parse_meta_with_sql_error_descriptors(
    lines: &[String],
    meta_re: &Regex,
    sql_error_descriptors: &[SqlErrorDescriptor],
) -> Result<QueryMeta> {
    parse_meta_with_name_binding(
        lines,
        meta_re,
        sql_error_descriptors,
        MetadataNameBinding::Bound,
        None,
    )
}

fn parse_meta_with_name_binding(
    lines: &[String],
    meta_re: &Regex,
    sql_error_descriptors: &[SqlErrorDescriptor],
    name_binding: MetadataNameBinding,
    first_line: Option<usize>,
) -> Result<QueryMeta> {
    let mut meta = QueryMeta::default();
    for (index, line) in lines.iter().enumerate() {
        let Some((key, raw_value)) = parse_meta_line(line, meta_re) else {
            continue;
        };
        match key.as_str() {
            "order_sensitive" => {
                meta.order_sensitive = Some(parse_bool(&raw_value)?);
            }
            "non_trino" | "skip_trino" => {
                ensure!(!raw_value.is_empty(), "@{key} requires a nonempty reason");
                if key == "non_trino" {
                    meta.non_trino = Some(raw_value);
                } else {
                    meta.skip_trino = Some(raw_value);
                }
            }
            "only_trino" => {
                meta.only_trino =
                    Some(parse_bool(&raw_value).context("@only_trino expects true or false")?);
            }
            "float_epsilon" => {
                let value: f64 = raw_value
                    .parse()
                    .with_context(|| format!("invalid float_epsilon: {}", raw_value))?;
                if value <= 0.0 {
                    bail!("float_epsilon must be > 0, got {}", value);
                }
                meta.float_epsilon = Some(value);
            }
            "db" => {
                meta.db = Some(raw_value);
            }
            "expect_trino_error" => {
                let mut parts = raw_value.split(',').map(str::trim);
                let name = parts.next().unwrap_or_default();
                let error_type = parts.next().unwrap_or_default();
                if name.is_empty() || error_type.is_empty() {
                    bail!("@expect_trino_error requires nonempty errorName and errorType");
                }
                let statement_ordinal = parts
                    .next()
                    .map(str::parse)
                    .transpose()
                    .context("@expect_trino_error expects a positive statement ordinal")?;
                ensure!(
                    parts.next().is_none(),
                    "@expect_trino_error requires <errorName>,<errorType>[,<statementOrdinal>]"
                );
                meta.expect_trino_error = Some(TrinoErrorExpectation {
                    name: name.to_string(),
                    error_type: error_type.to_string(),
                    statement_ordinal,
                });
            }
            "expect_update_count" => {
                ensure!(
                    meta.expect_update_count.is_none(),
                    "@expect_update_count may be specified only once per metadata block"
                );
                let expected = if raw_value.eq_ignore_ascii_case("NULL") {
                    UpdateCountExpectation::NoCount
                } else {
                    ensure!(
                        !raw_value.is_empty()
                            && raw_value.bytes().all(|byte| byte.is_ascii_digit()),
                        "@expect_update_count requires a nonnegative integer or NULL"
                    );
                    UpdateCountExpectation::Counted(
                        raw_value
                            .parse()
                            .context("invalid @expect_update_count integer")?,
                    )
                };
                meta.expect_update_count = Some(expected);
            }
            "expect_error" => {
                meta.expect_error = Some(raw_value);
            }
            "expect_error_code" => {
                if EngineErrorCode::parse(&raw_value).is_none() {
                    bail!("unknown expect_error_code: {}", raw_value);
                }
                meta.expect_error_code = Some(raw_value);
            }
            "expect_sql_code" => {
                if lookup_sql_error_descriptor(sql_error_descriptors, &raw_value).is_none() {
                    bail!("unknown expect_sql_code: {}", raw_value);
                }
                meta.expect_sql_code = Some(raw_value);
            }
            "expect_sql_phase" => {
                meta.expect_sql_phase = Some(SqlErrorPhase::parse(&raw_value).ok_or_else(|| {
                    anyhow::anyhow!(
                        "invalid expect_sql_phase: {raw_value}; expected Lex, Parse, Validate, Analyze, Admit, or Execution"
                    )
                })?);
            }
            "expect_error_at" => {
                meta.expect_error_at =
                    Some(SqlErrorLocation::parse(&raw_value).ok_or_else(|| {
                        anyhow::anyhow!(
                            "invalid expect_error_at: {raw_value}; expected positive <line>:<col>"
                        )
                    })?);
            }
            "expect_error_tier" => {
                meta.expect_error_tier =
                    Some(SqlErrorTier::parse(&raw_value).ok_or_else(|| {
                        anyhow::anyhow!(
                            "invalid expect_error_tier: {raw_value}; expected drift or target"
                        )
                    })?);
            }
            "nova_extension" => {
                if raw_value.is_empty() {
                    bail!("@nova_extension must not be empty");
                }
                meta.nova_extension = Some(raw_value);
            }
            "statement_stats" | "statement_stage_exists" => {
                let scope = StatementStatsScope::from_directive_name(&key)
                    .expect("matched statement statistics directive name");
                let source_line = first_line.map(|line| line + index);
                let parsed = StatementStatsDirective::parse(scope, raw_value, source_line);
                let parsed = match source_line {
                    Some(line) => parsed.with_context(|| format!("source line {line}"))?,
                    None => parsed?,
                };
                meta.statement_stats.push(parsed);
            }
            StatementDetailDirective::NAME => {
                let source_line = first_line.map(|line| line + index);
                let parsed =
                    StatementDetailDirective::parse(raw_value, source_line).with_context(|| {
                        match source_line {
                            Some(line) => {
                                format!("invalid @statement_detail at source line {line}")
                            }
                            None => "invalid @statement_detail".into(),
                        }
                    })?;
                meta.statement_detail.push(parsed);
            }
            "result_contains" => {
                meta.result_contains.push(raw_value);
            }
            "result_contains_any" => {
                meta.result_contains_any.push(raw_value);
            }
            "result_not_contains" => {
                meta.result_not_contains.push(raw_value);
            }
            "result_rows_where" => {
                meta.result_rows_where
                    .push(parse_result_row_cell("result_rows_where", &raw_value)?);
            }
            "result_rows_count" => {
                if meta.result_rows_count.is_some() {
                    bail!("duplicate @result_rows_count directive in the same metadata scope");
                }
                meta.result_rows_count = Some(
                    raw_value
                        .parse()
                        .with_context(|| format!("invalid result_rows_count: {raw_value}"))?,
                );
            }
            "result_rows_expect" => {
                meta.result_rows_expect
                    .push(parse_result_row_cell("result_rows_expect", &raw_value)?);
            }
            "explain_contains" => {
                meta.explain_contains.push(raw_value);
            }
            "explain_not_contains" => {
                meta.explain_not_contains.push(raw_value);
            }
            "normalize_explain_timing" => {
                meta.normalize_explain_timing = parse_bool(&raw_value)?;
            }
            "exact_explain_estimates" => {
                meta.exact_explain_estimates = parse_bool(&raw_value)?;
            }
            "tags" => {
                meta.tags = raw_value
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .collect();
                ensure!(
                    !meta.tags.is_empty(),
                    "@tags requires a test-capability tag"
                );
                validate_test_capability_tags(&meta.tags)?;
            }
            "skip_result_check" => {
                meta.skip_result_check = parse_bool(&raw_value)?;
            }
            "cleanup" => {
                meta.cleanup = parse_bool(&raw_value)?;
            }
            "retry_count" => {
                let value: usize = raw_value
                    .parse()
                    .with_context(|| format!("invalid retry_count: {}", raw_value))?;
                if value == 0 {
                    bail!("retry_count must be > 0, got {}", value);
                }
                meta.retry_count = Some(value);
            }
            "retry_interval_ms" => {
                let value: u64 = raw_value
                    .parse()
                    .with_context(|| format!("invalid retry_interval_ms: {}", raw_value))?;
                meta.retry_interval_ms = Some(value);
            }
            "kill_be_index" => {
                let value: usize = raw_value
                    .parse()
                    .with_context(|| format!("invalid kill_be_index: {}", raw_value))?;
                meta.kill_be_index = Some(value);
            }
            "heartbeat_delay_ms" => {
                let value: u64 = raw_value
                    .parse()
                    .with_context(|| format!("invalid heartbeat_delay_ms: {}", raw_value))?;
                meta.heartbeat_delay_ms = Some(value);
            }
            "restart_be_delay_ms" => {
                let value: u64 = raw_value
                    .parse()
                    .with_context(|| format!("invalid restart_be_delay_ms: {}", raw_value))?;
                meta.restart_be_delay_ms = Some(value);
            }
            "restart_fe_after_step" => {
                meta.restart_fe_after_step = parse_bool(&raw_value)?;
            }
            "kill_fe_after_step" => {
                meta.kill_fe_after_step = parse_bool(&raw_value)?;
            }
            "publication_catalog_fault" => {
                meta.publication_catalog_fault = Some(parse_publication_catalog_fault(&raw_value)?);
            }
            "publication_catalog_fault_target" => {
                if meta.publication_catalog_fault_target.is_some() {
                    bail!("duplicate publication_catalog_fault_target");
                }
                meta.publication_catalog_fault_target = Some(match name_binding {
                    MetadataNameBinding::Bound => {
                        parse_publication_catalog_fault_target(&raw_value)?
                    }
                    MetadataNameBinding::LiteralDefinition => {
                        parse_definition_publication_catalog_fault_target(&raw_value)?
                    }
                });
            }
            "publication_catalog_fault_timing" => {
                if meta.publication_catalog_fault_timing.is_some() {
                    bail!("duplicate publication_catalog_fault_timing");
                }
                meta.publication_catalog_fault_timing = Some(match raw_value.as_str() {
                    "before-statement" => PublicationCatalogFaultTiming::BeforeStatement,
                    "after-coordinator-exit" => PublicationCatalogFaultTiming::AfterCoordinatorExit,
                    _ => bail!("invalid publication_catalog_fault_timing"),
                });
            }
            "publication_service_hold" => {
                meta.publication_service_hold = Some(parse_publication_service_hold(&raw_value)?);
            }
            "publication_catalog_concurrent_shell" => {
                if raw_value.is_empty() {
                    bail!("publication_catalog_concurrent_shell must not be empty");
                }
                meta.publication_catalog_concurrent_shell = Some(raw_value);
            }
            "kill_fe_after_mv_known_committed" => {
                meta.kill_fe_after_mv_known_committed = parse_bool(&raw_value)?;
            }
            "restart_be_after_node_execution_creation_header_index" => {
                let value = raw_value.parse::<usize>().with_context(|| {
                    format!(
                        "invalid restart_be_after_node_execution_creation_header_index: {raw_value}"
                    )
                })?;
                meta.restart_be_after_node_execution_creation_header_index = Some(value);
            }
            "kill_be_after_be_log_contains" => {
                meta.kill_be_after_be_log_contains =
                    Some(parse_kill_be_after_be_log_directive(&raw_value)?);
                parse_observation_marker(
                    &meta.kill_be_after_be_log_contains.as_ref().unwrap().pattern,
                )
                .with_context(|| format!("@{key}: {line}"))?;
            }
            "kill_fe_after_be_log_contains" => {
                if raw_value.is_empty() {
                    bail!("kill_fe_after_be_log_contains must not be empty");
                }
                parse_observation_marker(&raw_value).with_context(|| format!("@{key}: {line}"))?;
                meta.kill_fe_after_be_log_contains = Some(raw_value);
            }
            "cancel_query_after_be_log_contains" => {
                if raw_value.is_empty() {
                    bail!("cancel_query_after_be_log_contains must not be empty");
                }
                parse_observation_marker(&raw_value).with_context(|| format!("@{key}: {line}"))?;
                meta.cancel_query_after_be_log_contains = Some(raw_value);
            }
            "hold_task_status_until_replay" => {
                anyhow::ensure!(
                    meta.hold_task_status_until_replay.is_none(),
                    "duplicate hold_task_status_until_replay directive"
                );
                meta.hold_task_status_until_replay = Some(parse_bool(&raw_value)?);
            }
            "query_lifecycle_fault" => {
                let fault = parse_query_lifecycle_fault(&raw_value)?;
                if meta.query_lifecycle_fault.is_none() {
                    meta.query_lifecycle_fault = Some(fault);
                }
                meta.query_lifecycle_faults.push(fault);
            }
            "expect_runtime_filter_available" => {
                let availability = RuntimeFilterAvailabilityExpectation::parse(&raw_value)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "invalid expect_runtime_filter_available: {raw_value}; expected available"
                        )
                    })?;
                structured_assertion_mut(&mut meta).runtime_filter_availability =
                    Some(availability);
            }
            "expect_runtime_filter_detail" => {
                let detail =
                    RuntimeFilterDetailExpectation::parse(&raw_value).ok_or_else(|| {
                        anyhow::anyhow!(
                            "invalid expect_runtime_filter_detail: {raw_value}; expected one of {}",
                            RuntimeFilterDetailExpectation::valid_names()
                        )
                    })?;
                structured_assertion_mut(&mut meta)
                    .runtime_filter_details
                    .push(detail);
            }
            "expect_runtime_filter_total_at_least" => {
                structured_assertion_mut(&mut meta)
                    .runtime_filter_totals_at_least
                    .push(parse_runtime_filter_total_at_least(&raw_value)?);
            }
            "iceberg_orphan_fixture" => {
                if raw_value.is_empty() {
                    bail!("@iceberg_orphan_fixture requires [catalog.]namespace.table");
                }
                meta.iceberg_orphan_fixture = Some(raw_value);
            }
            "iceberg_orphan_fixture_absent" => {
                meta.iceberg_orphan_fixture_absent = parse_bool(&raw_value)?;
            }
            "iceberg_view_fixture" => {
                ensure!(
                    meta.iceberg_view_fixture.is_none(),
                    "duplicate @iceberg_view_fixture"
                );
                meta.iceberg_view_fixture = Some(parse_view_fixture(&raw_value, name_binding)?);
            }
            "iceberg_view_fixture_unchanged" => {
                ensure!(
                    meta.iceberg_view_fixture_unchanged.is_none(),
                    "duplicate @iceberg_view_fixture_unchanged"
                );
                meta.iceberg_view_fixture_unchanged = Some(if raw_value.is_empty() {
                    ensure!(
                        !line.contains('='),
                        "@iceberg_view_fixture_unchanged target is empty"
                    );
                    IcebergViewFixtureAssertion::InstalledOnStepOrOnlyFixture
                } else {
                    IcebergViewFixtureAssertion::Named(parse_view_fixture_target(
                        &raw_value,
                        name_binding,
                    )?)
                });
            }
            "imv_equivalence_check" => {
                meta.imv_equivalence_check = Some(raw_value);
            }
            "imv_stateless_rebuild" => {
                meta.imv_stateless_rebuild = Some(parse_imv_stateless_rebuild(&raw_value)?);
            }
            "mv_rest_document_graph" => {
                if raw_value.is_empty() {
                    bail!(
                        "@mv_rest_document_graph requires <namespace>.<table>,publications=<count>"
                    );
                }
                meta.mv_rest_document_graph = Some(raw_value);
            }
            "native_observation_attempts" => {
                if meta.execution_observation_attempts.is_some() {
                    bail!(
                        "@native_observation_attempts must be declared only once per metadata scope"
                    );
                }
                let mut attempts = Vec::new();
                let mut seen = BTreeSet::new();
                for ordinal in raw_value.split(',') {
                    let ordinal = ordinal.trim();
                    let attempt = ordinal.parse::<u64>().with_context(|| {
                        format!("@native_observation_attempts requires a nonempty list of positive u64 ordinals; invalid ordinal {ordinal:?}")
                    })?;
                    if attempt == 0 || !seen.insert(attempt) {
                        bail!(
                            "@native_observation_attempts ordinals must be positive and unique: {attempt}"
                        );
                    }
                    attempts.push(attempt);
                }
                meta.execution_observation_attempts = Some(attempts);
            }
            "be_log_contains" => {
                parse_observation_marker(&raw_value).with_context(|| format!("@{key}: {line}"))?;
                meta.be_log_contains.push(raw_value);
            }
            "be_log_not_contains" => {
                if raw_value.is_empty() {
                    bail!("@be_log_not_contains pattern must not be empty");
                }
                parse_observation_marker(&raw_value).with_context(|| format!("@{key}: {line}"))?;
                meta.be_log_not_contains.push(raw_value);
            }
            "be_log_count_at_least" => {
                let (pattern, count) = raw_value.rsplit_once(',').ok_or_else(|| {
                    anyhow::anyhow!("@be_log_count_at_least requires <pattern>,<positive-count>")
                })?;
                let pattern = pattern.trim();
                if pattern.is_empty() {
                    bail!("@be_log_count_at_least pattern must not be empty");
                }
                let count_raw = count.trim();
                let count = count_raw.parse::<usize>().with_context(|| {
                    format!("invalid @be_log_count_at_least count: {count_raw}")
                })?;
                if count == 0 {
                    bail!("@be_log_count_at_least count must be positive");
                }
                parse_observation_marker(pattern).with_context(|| format!("@{key}: {line}"))?;
                meta.be_log_count_at_least
                    .push((pattern.to_string(), count));
            }
            "be_log_be_count_at_least" => {
                let (pattern, count) = raw_value.rsplit_once(',').ok_or_else(|| {
                    anyhow::anyhow!("@be_log_be_count_at_least requires <pattern>,<positive-count>")
                })?;
                let pattern = pattern.trim();
                if pattern.is_empty() {
                    bail!("@be_log_be_count_at_least pattern must not be empty");
                }
                let count_raw = count.trim();
                let count = count_raw.parse::<usize>().with_context(|| {
                    format!("invalid @be_log_be_count_at_least count: {count_raw}")
                })?;
                if count == 0 {
                    bail!("@be_log_be_count_at_least count must be positive");
                }
                parse_observation_marker(pattern).with_context(|| format!("@{key}: {line}"))?;
                meta.be_log_be_count_at_least
                    .push((pattern.to_string(), count));
            }
            "sequential" => {
                // Parsed here but ignored in merge_meta; handled at case level.
            }
            // A directive this parser does not know is refused rather than
            // ignored.
            //
            // Silently dropping one is how a case comes to assert nothing: it
            // still reads as though it arms a fault or checks evidence, the
            // runner does neither, and the case passes on whatever the engine
            // happened to do. That is the exact shape of the failures this
            // suite exists to catch, so it must not be reachable through a
            // typo or a directive whose implementation was retired out from
            // under a case.
            other => bail!(
                "unknown directive @{other}: a directive the runner does not \
                 implement would assert nothing, so it is refused rather than \
                 ignored"
            ),
        }
    }
    validate_trino_error_expectation(&meta, None)?;
    validate_update_count_expectation(&meta, None)?;
    Ok(meta)
}

fn parse_result_row_cell(directive: &str, raw_value: &str) -> Result<(String, String)> {
    let Some((column, value)) = raw_value.split_once('=') else {
        bail!("@{directive} expects <column>=<value>, got {raw_value:?}");
    };
    let column = column.trim();
    if column.is_empty() {
        bail!("@{directive} has an empty column name in {raw_value:?}");
    }
    Ok((column.to_string(), value.trim().to_string()))
}

fn validate_result_rows_assertion(meta: &QueryMeta) -> Result<()> {
    if meta.result_rows_where.is_empty()
        && meta.result_rows_count.is_none()
        && meta.result_rows_expect.is_empty()
    {
        return Ok(());
    }
    if meta.result_rows_where.is_empty() {
        bail!("@result_rows_count and @result_rows_expect require @result_rows_where");
    }
    // Without an exact count, a selector that matches nothing makes every
    // expectation vacuously true, and one that also matches a foreign row
    // lets that row stand in for the step's own.
    let Some(count) = meta.result_rows_count else {
        bail!("@result_rows_where requires @result_rows_count");
    };
    if count == 0 && !meta.result_rows_expect.is_empty() {
        bail!("@result_rows_expect cannot hold over @result_rows_count=0");
    }
    for (directive, cells) in [
        ("result_rows_where", &meta.result_rows_where),
        ("result_rows_expect", &meta.result_rows_expect),
    ] {
        let mut seen = std::collections::HashSet::new();
        for (column, _) in cells {
            if !seen.insert(column.as_str()) {
                bail!("@{directive} names column {column:?} more than once");
            }
        }
    }
    Ok(())
}

/// Every step needs an engine that can own its expectation.
fn validate_engine_directives(meta: &QueryMeta) -> Result<()> {
    if meta.only_trino == Some(true) {
        ensure!(
            meta.skip_trino.is_none(),
            "@only_trino and @skip_trino cannot apply to the same step"
        );
        ensure!(
            meta.non_trino.is_none(),
            "@only_trino and @non_trino cannot apply to the same step: \
             NovaRocks would own an expectation it never executes"
        );
    }
    Ok(())
}

/// File-level metadata as the steps inherit it.
///
/// A file with at most one query marker has always read its defaults up to the
/// first SQL line. The engine directives stop at a marker, so a directive that
/// belongs to that step never becomes the default for the steps after it.
fn extract_file_meta(
    source: &str,
    frames: &CaseSourceFrames,
    meta_re: &Regex,
    name_binding: MetadataNameBinding,
) -> Result<QueryMeta> {
    let extract = |range: std::ops::Range<usize>| {
        let lines = source[range]
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>();
        extract_meta_and_sql_with_name_binding(&lines, meta_re, name_binding, Some(1))
            .map(|(meta, _)| meta)
    };
    let mut meta = extract(frames.file_preface.clone())?;
    if frames.engine_preface != frames.file_preface {
        let preface = extract(frames.engine_preface.clone())?;
        meta.non_trino = preface.non_trino;
        meta.skip_trino = preface.skip_trino;
        meta.only_trino = preface.only_trino;
    }
    Ok(meta)
}

pub(crate) fn validate_trino_error_expectation(meta: &QueryMeta, sql: Option<&str>) -> Result<()> {
    let Some(expected) = &meta.expect_trino_error else {
        return Ok(());
    };
    ensure!(
        meta.expect_error_code.is_none()
            && !meta.has_sql_error_assertion()
            && meta.expect_error_tier.is_none()
            && (meta.expect_error.is_none() || expected.name != "SYNTAX_ERROR"),
        "@expect_trino_error cannot be combined with another error expectation"
    );
    if let Some(sql) = sql {
        ensure!(
            !crate::shell::is_shell_step(sql),
            "@expect_trino_error requires SQL statements, not shell"
        );
        crate::session::split_trino_step_sql(sql, Some(expected))?;
    }
    Ok(())
}

fn validate_update_count_expectation(meta: &QueryMeta, sql: Option<&str>) -> Result<()> {
    if meta.expect_update_count.is_none() {
        return Ok(());
    }
    ensure!(
        !meta.has_error_expectation() && meta.expect_error_tier.is_none(),
        "@expect_update_count cannot be combined with an error expectation"
    );
    if let Some(sql) = sql {
        ensure!(
            !crate::shell::is_shell_step(sql),
            "@expect_update_count requires a SQL statement, not shell"
        );
        ensure!(
            crate::session::split_trino_sql_statements(sql)?.len() == 1,
            "@expect_update_count requires exactly one executable SQL statement"
        );
    }
    Ok(())
}

fn validate_statement_observations(
    meta: &QueryMeta,
    sql: &str,
    name_binding: MetadataNameBinding,
) -> Result<()> {
    let name = if let Some(directive) = meta.statement_stats.first() {
        directive.scope.directive_name()
    } else if !meta.statement_detail.is_empty() {
        StatementDetailDirective::NAME
    } else {
        return Ok(());
    };
    ensure!(
        !crate::shell::is_shell_step(sql),
        "@{name} requires a SQL statement, not shell"
    );
    ensure!(
        meta.expect_trino_error
            .as_ref()
            .is_none_or(|error| error.statement_count() == 1),
        "@{name} requires @expect_trino_error to select exactly one statement"
    );
    let count = match name_binding {
        MetadataNameBinding::LiteralDefinition => {
            // A definition can still contain unbound placeholders. Count the
            // native frames here and validate the bound statement at loading.
            novarocks_sql_parser::parser::frame_statements(sql)?.len()
        }
        MetadataNameBinding::Bound => {
            crate::session::split_trino_step_sql(sql, meta.expect_trino_error.as_ref())?.len()
        }
    };
    ensure!(
        count == 1,
        "@{name} requires exactly one executable SQL statement (found {count})"
    );
    Ok(())
}

fn validate_sql_error_expectations(
    meta: &QueryMeta,
    sql_error_descriptors: &[SqlErrorDescriptor],
) -> Result<()> {
    let descriptor = meta
        .expect_sql_code
        .as_deref()
        .and_then(|code| lookup_sql_error_descriptor(sql_error_descriptors, code));
    if let Some(code) = meta.expect_sql_code.as_deref()
        && descriptor.is_none()
    {
        bail!("unknown expect_sql_code: {code}");
    }

    if meta.expect_sql_phase.is_some() && meta.expect_sql_code.is_none() {
        bail!("@expect_sql_phase requires @expect_sql_code");
    }

    if meta.sql_error_tier() == SqlErrorTier::Target {
        if meta.expect_sql_code.is_none() {
            bail!("@expect_error_tier=target requires @expect_sql_code");
        }
        // Execution facts have no source SQL span. The manifest owns this
        // distinction; an expected phase cannot exempt another phase's span.
        if !descriptor.is_some_and(|descriptor| descriptor.phase == SqlErrorPhase::Execution)
            && meta.expect_error_at.is_none()
        {
            bail!("@expect_error_tier=target requires @expect_error_at");
        }
    }
    if descriptor.is_some_and(|descriptor| descriptor.phase == SqlErrorPhase::Execution)
        && meta.expect_error_at.is_some()
    {
        bail!("Execution error expectations cannot carry @expect_error_at");
    }

    Ok(())
}

fn merge_lifecycle_structured_assertion(
    base: Option<&QueryLifecycleStructuredAssertion>,
    override_meta: Option<&QueryLifecycleStructuredAssertion>,
) -> Option<QueryLifecycleStructuredAssertion> {
    let base = base?;
    let override_meta = override_meta.unwrap_or(base);
    Some(QueryLifecycleStructuredAssertion {
        runtime_filter_availability: override_meta
            .runtime_filter_availability
            .or(base.runtime_filter_availability),
        runtime_filter_details: if override_meta.runtime_filter_details.is_empty() {
            base.runtime_filter_details.clone()
        } else {
            override_meta.runtime_filter_details.clone()
        },
        runtime_filter_totals_at_least: if override_meta.runtime_filter_totals_at_least.is_empty() {
            base.runtime_filter_totals_at_least.clone()
        } else {
            override_meta.runtime_filter_totals_at_least.clone()
        },
    })
}

pub fn merge_meta(base: &QueryMeta, override_meta: &QueryMeta) -> QueryMeta {
    QueryMeta {
        mysql_native: override_meta.mysql_native.clone(),
        order_sensitive: override_meta.order_sensitive.or(base.order_sensitive),
        non_trino: override_meta
            .non_trino
            .clone()
            .or_else(|| base.non_trino.clone()),
        skip_trino: override_meta
            .skip_trino
            .clone()
            .or_else(|| base.skip_trino.clone()),
        only_trino: override_meta.only_trino.or(base.only_trino),
        float_epsilon: override_meta.float_epsilon.or(base.float_epsilon),
        db: override_meta.db.clone().or_else(|| base.db.clone()),
        expect_error: override_meta
            .expect_error
            .clone()
            .or_else(|| base.expect_error.clone()),
        expect_trino_error: override_meta
            .expect_trino_error
            .clone()
            .or_else(|| base.expect_trino_error.clone()),
        expect_update_count: override_meta
            .expect_update_count
            .or(base.expect_update_count),
        expect_error_code: override_meta
            .expect_error_code
            .clone()
            .or_else(|| base.expect_error_code.clone()),
        expect_sql_code: override_meta
            .expect_sql_code
            .clone()
            .or_else(|| base.expect_sql_code.clone()),
        expect_sql_phase: override_meta.expect_sql_phase.or(base.expect_sql_phase),
        expect_error_at: override_meta.expect_error_at.or(base.expect_error_at),
        expect_error_tier: override_meta.expect_error_tier.or(base.expect_error_tier),
        nova_extension: override_meta
            .nova_extension
            .clone()
            .or_else(|| base.nova_extension.clone()),
        statement_stats: base
            .statement_stats
            .iter()
            .chain(override_meta.statement_stats.iter().filter(|directive| {
                // An unmarked first step includes the file's own preface.
                // Keep that source occurrence once, while retaining repeats
                // declared on distinct physical lines.
                !directive.source_line.is_some_and(|line| {
                    base.statement_stats
                        .iter()
                        .any(|inherited| inherited.source_line == Some(line))
                })
            }))
            .cloned()
            .collect(),
        statement_detail: base
            .statement_detail
            .iter()
            .chain(override_meta.statement_detail.iter().filter(|directive| {
                !directive.source_line.is_some_and(|line| {
                    base.statement_detail
                        .iter()
                        .any(|inherited| inherited.source_line == Some(line))
                })
            }))
            .cloned()
            .collect(),
        result_contains: if override_meta.result_contains.is_empty() {
            base.result_contains.clone()
        } else {
            override_meta.result_contains.clone()
        },
        result_contains_any: if override_meta.result_contains_any.is_empty() {
            base.result_contains_any.clone()
        } else {
            override_meta.result_contains_any.clone()
        },
        result_not_contains: if override_meta.result_not_contains.is_empty() {
            base.result_not_contains.clone()
        } else {
            override_meta.result_not_contains.clone()
        },
        result_rows_where: if override_meta.result_rows_where.is_empty() {
            base.result_rows_where.clone()
        } else {
            override_meta.result_rows_where.clone()
        },
        result_rows_count: override_meta.result_rows_count.or(base.result_rows_count),
        result_rows_expect: if override_meta.result_rows_expect.is_empty() {
            base.result_rows_expect.clone()
        } else {
            override_meta.result_rows_expect.clone()
        },
        explain_contains: if override_meta.explain_contains.is_empty() {
            base.explain_contains.clone()
        } else {
            override_meta.explain_contains.clone()
        },
        explain_not_contains: if override_meta.explain_not_contains.is_empty() {
            base.explain_not_contains.clone()
        } else {
            override_meta.explain_not_contains.clone()
        },
        normalize_explain_timing: override_meta.normalize_explain_timing
            || base.normalize_explain_timing,
        exact_explain_estimates: override_meta.exact_explain_estimates
            || base.exact_explain_estimates,
        tags: if override_meta.tags.is_empty() {
            base.tags.clone()
        } else {
            override_meta.tags.clone()
        },
        skip_result_check: override_meta.skip_result_check || base.skip_result_check,
        cleanup: override_meta.cleanup || base.cleanup,
        retry_count: override_meta.retry_count.or(base.retry_count),
        retry_interval_ms: override_meta.retry_interval_ms.or(base.retry_interval_ms),
        kill_be_index: override_meta.kill_be_index.or(base.kill_be_index),
        heartbeat_delay_ms: override_meta.heartbeat_delay_ms.or(base.heartbeat_delay_ms),
        restart_be_delay_ms: override_meta
            .restart_be_delay_ms
            .or(base.restart_be_delay_ms),
        kill_fe_after_mv_known_committed: override_meta.kill_fe_after_mv_known_committed
            || base.kill_fe_after_mv_known_committed,
        restart_be_after_node_execution_creation_header_index: override_meta
            .restart_be_after_node_execution_creation_header_index
            .or(base.restart_be_after_node_execution_creation_header_index),
        restart_fe_after_step: override_meta.restart_fe_after_step || base.restart_fe_after_step,
        kill_fe_after_step: override_meta.kill_fe_after_step || base.kill_fe_after_step,
        publication_catalog_fault: override_meta
            .publication_catalog_fault
            .or(base.publication_catalog_fault),
        publication_catalog_fault_target: override_meta
            .publication_catalog_fault_target
            .clone()
            .or_else(|| base.publication_catalog_fault_target.clone()),
        publication_catalog_fault_timing: override_meta
            .publication_catalog_fault_timing
            .or(base.publication_catalog_fault_timing),
        publication_service_hold: override_meta
            .publication_service_hold
            .clone()
            .or_else(|| base.publication_service_hold.clone()),
        publication_catalog_concurrent_shell: override_meta
            .publication_catalog_concurrent_shell
            .clone()
            .or_else(|| base.publication_catalog_concurrent_shell.clone()),
        cancel_query_after_be_log_contains: override_meta
            .cancel_query_after_be_log_contains
            .clone()
            .or_else(|| base.cancel_query_after_be_log_contains.clone()),
        kill_be_after_be_log_contains: override_meta
            .kill_be_after_be_log_contains
            .clone()
            .or_else(|| base.kill_be_after_be_log_contains.clone()),
        kill_fe_after_be_log_contains: override_meta
            .kill_fe_after_be_log_contains
            .clone()
            .or_else(|| base.kill_fe_after_be_log_contains.clone()),
        query_lifecycle_fault: override_meta
            .query_lifecycle_fault
            .or(base.query_lifecycle_fault),
        hold_task_status_until_replay: override_meta
            .hold_task_status_until_replay
            .or(base.hold_task_status_until_replay),
        query_lifecycle_faults: if override_meta.query_lifecycle_faults.is_empty() {
            base.query_lifecycle_faults.clone()
        } else {
            override_meta.query_lifecycle_faults.clone()
        },
        query_lifecycle_structured_assertion: match (
            base.query_lifecycle_structured_assertion.as_ref(),
            override_meta.query_lifecycle_structured_assertion.as_ref(),
        ) {
            (None, None) => None,
            (None, Some(override_assertion)) => Some(override_assertion.clone()),
            (Some(base_assertion), override_assertion) => {
                merge_lifecycle_structured_assertion(Some(base_assertion), override_assertion)
            }
        },
        iceberg_orphan_fixture: override_meta
            .iceberg_orphan_fixture
            .clone()
            .or_else(|| base.iceberg_orphan_fixture.clone()),
        iceberg_orphan_fixture_absent: override_meta.iceberg_orphan_fixture_absent
            || base.iceberg_orphan_fixture_absent,
        iceberg_view_fixture: override_meta
            .iceberg_view_fixture
            .clone()
            .or_else(|| base.iceberg_view_fixture.clone()),
        iceberg_view_fixture_unchanged: override_meta
            .iceberg_view_fixture_unchanged
            .clone()
            .or_else(|| base.iceberg_view_fixture_unchanged.clone()),
        imv_equivalence_check: override_meta
            .imv_equivalence_check
            .clone()
            .or_else(|| base.imv_equivalence_check.clone()),
        imv_stateless_rebuild: override_meta
            .imv_stateless_rebuild
            .clone()
            .or_else(|| base.imv_stateless_rebuild.clone()),
        mv_rest_document_graph: override_meta
            .mv_rest_document_graph
            .clone()
            .or_else(|| base.mv_rest_document_graph.clone()),
        execution_observation_attempts: override_meta
            .execution_observation_attempts
            .clone()
            .or_else(|| base.execution_observation_attempts.clone()),
        be_log_contains: if override_meta.be_log_contains.is_empty() {
            base.be_log_contains.clone()
        } else {
            override_meta.be_log_contains.clone()
        },
        be_log_not_contains: if override_meta.be_log_not_contains.is_empty() {
            base.be_log_not_contains.clone()
        } else {
            override_meta.be_log_not_contains.clone()
        },
        be_log_count_at_least: if override_meta.be_log_count_at_least.is_empty() {
            base.be_log_count_at_least.clone()
        } else {
            override_meta.be_log_count_at_least.clone()
        },
        be_log_be_count_at_least: if override_meta.be_log_be_count_at_least.is_empty() {
            base.be_log_be_count_at_least.clone()
        } else {
            override_meta.be_log_be_count_at_least.clone()
        },
    }
}

pub fn extract_meta_and_sql(lines: &[String], meta_re: &Regex) -> Result<(QueryMeta, String)> {
    extract_meta_and_sql_with_name_binding(lines, meta_re, MetadataNameBinding::Bound, None)
}

fn extract_meta_and_sql_with_name_binding(
    lines: &[String],
    meta_re: &Regex,
    name_binding: MetadataNameBinding,
    first_line: Option<usize>,
) -> Result<(QueryMeta, String)> {
    let sql_start = lines
        .iter()
        .position(|line| {
            let line = line.trim();
            !line.is_empty() && !line.starts_with("--")
        })
        .unwrap_or(lines.len());
    let (preface, sql) = lines.split_at(sql_start);
    let meta = parse_meta_with_name_binding(
        preface,
        meta_re,
        production_sql_error_descriptors(),
        name_binding,
        first_line,
    )?;
    let sql = sql.iter().map(|line| line.trim_end()).collect::<Vec<_>>();
    let sql = sql.join("\n").trim().to_string();
    Ok((meta, sql))
}

fn line_at(source: &str, offset: usize) -> usize {
    source.as_bytes()[..offset]
        .iter()
        .filter(|&&byte| byte == b'\n')
        .count()
        + 1
}

pub fn extract_query_number(line: &str, marker_re: &Regex) -> Option<usize> {
    let captures = marker_re.captures(line.trim())?;
    captures.get(1)?.as_str().parse::<usize>().ok()
}

static MYSQL_DIRECTIVE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?im)^[\t ]*--[\t ]*@mysql_native\b").expect("MySQL directive regex")
});

fn parse_mysql_native(raw: &str) -> Result<MySqlNative> {
    #[derive(serde::Deserialize)]
    #[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
    enum Directive {
        Prepare {
            db: MySqlDatabase,
            role: String,
        },
        Read {
            db: MySqlDatabase,
            role: String,
            columns: Vec<String>,
            rows: Vec<Vec<String>>,
        },
    }
    match serde_json::from_str(raw)? {
        Directive::Prepare { db, role } => {
            ensure!(
                db == MySqlDatabase::Case && role == "setup",
                "prepare requires db=case and role=setup"
            );
            Ok(MySqlNative::Prepare)
        }
        Directive::Read {
            db,
            role,
            columns,
            rows,
        } => {
            ensure!(role == "observer", "read requires role=observer");
            ensure!(!columns.is_empty(), "read requires at least one column");
            ensure!(
                rows.iter().all(|row| row.len() == columns.len()),
                "read requires one value per column in each row"
            );
            Ok(MySqlNative::Read { db, columns, rows })
        }
    }
}

/// The declaration and body belong to the MySQL client. The marker stays
/// visible in every engine view so later steps keep their original numbers.
struct MySqlSection {
    masked: std::ops::Range<usize>,
    body: std::ops::Range<usize>,
    action: MySqlNative,
}

impl MySqlSection {
    fn parse(source: &str, range: &std::ops::Range<usize>) -> Result<Option<Self>> {
        let section = &source[range.clone()];
        let Some(directive) = MYSQL_DIRECTIVE.find(section) else {
            return Ok(None);
        };
        let start = range.start + directive.start();
        let line = line_at(source, start);
        ensure!(
            section.split_inclusive('\n').next().map(str::len) == Some(directive.start()),
            "line {line}: @mysql_native must immediately follow a query marker"
        );
        let tail = &section[directive.end()..];
        let (declaration, sql) = tail.split_once('\n').unwrap_or((tail, ""));
        let raw = declaration
            .trim_start()
            .strip_prefix('=')
            .with_context(|| format!("line {line}: expected @mysql_native=<JSON>"))?;
        let action = parse_mysql_native(raw)
            .with_context(|| format!("line {line}: invalid @mysql_native"))?;
        ensure!(
            !sql.lines().any(|line| line
                .trim_start()
                .strip_prefix("--")
                .is_some_and(|comment| comment.trim_start().starts_with('@'))),
            "line {line}: @mysql_native cannot be combined with other directives"
        );
        let first = sql
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty() && !line.starts_with("--"))
            .with_context(|| format!("line {line}: @mysql_native requires SQL"))?;
        ensure!(
            !crate::shell::is_shell_step(first),
            "line {line}: @mysql_native cannot execute a shell step"
        );
        Ok(Some(Self {
            masked: start..range.end,
            body: range.end - sql.len()..range.end,
            action,
        }))
    }

    fn into_step(self, source: &str, query_number: usize) -> SqlStep {
        SqlStep {
            query_number,
            sql: source[self.body].to_owned(),
            meta: QueryMeta {
                mysql_native: Some(self.action),
                ..Default::default()
            },
        }
    }
}

pub(crate) fn mask_range(source: &mut String, range: std::ops::Range<usize>) {
    let blank = source[range.clone()]
        .bytes()
        .map(|byte| match byte {
            b'\r' | b'\n' => byte,
            _ => b' ',
        })
        .collect::<Vec<_>>();
    source.replace_range(range, std::str::from_utf8(&blank).expect("ASCII mask"));
}

fn mysql_source<'a>(
    source: &'a str,
    marker_re: &Regex,
) -> Result<(std::borrow::Cow<'a, str>, HashMap<usize, MySqlSection>)> {
    let mut masked = std::borrow::Cow::Borrowed(source);
    if !MYSQL_DIRECTIVE.is_match(source) {
        return Ok((masked, HashMap::new()));
    }
    let frames = frame_case_source(source, marker_re)?;
    for section in frames.mysql.values() {
        mask_range(masked.to_mut(), section.masked.clone());
    }
    Ok((masked, frames.mysql))
}

/// Preserve original byte offsets and line numbers through whole-file analysis.
pub(crate) fn engine_source(source: &str) -> Result<std::borrow::Cow<'_, str>> {
    static MARKER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").expect("query marker regex")
    });
    mysql_source(source, &MARKER).map(|(masked, _)| masked)
}

/// The native case framing shared by execution and source-position consumers.
/// Ranges refer to the supplied bytes; no SQL or metadata is rewritten here.
pub(crate) struct CaseSourceFrames {
    pub file_preface: std::ops::Range<usize>,
    /// Where engine directives are file defaults: the text before any marker.
    engine_preface: std::ops::Range<usize>,
    pub sections: Vec<(usize, std::ops::Range<usize>)>,
    mysql: HashMap<usize, MySqlSection>,
}

pub(crate) fn frame_case_source(source: &str, marker_re: &Regex) -> Result<CaseSourceFrames> {
    let mut offset = 0;
    let lines: Vec<_> = source
        .split_inclusive('\n')
        .map(|line| {
            let start = offset;
            offset += line.len();
            (start, offset, line)
        })
        .collect();
    let markers: Vec<_> = lines
        .iter()
        .filter_map(|(start, _, line)| {
            extract_query_number(line, marker_re).map(|number| (*start, number))
        })
        .collect();
    // A single marker is decorative except for explicitly framed MySQL input.
    let native = MYSQL_DIRECTIVE.find(source);
    if let Some(directive) = native.as_ref() {
        let line = line_at(source, directive.start());
        ensure!(
            markers
                .first()
                .is_some_and(|(start, _)| *start < directive.start()),
            "line {line}: @mysql_native requires an explicit query marker"
        );
        ensure!(
            source[..markers[0].0].lines().all(|line| {
                let line = line.trim();
                line.is_empty() || line.starts_with("--")
            }),
            "line {line}: all SQL in a MySQL script requires explicit query markers"
        );
    }
    if markers.len() > 1 || native.is_some() {
        for (index, (_, number)) in markers.iter().enumerate() {
            let expected = index + 1;
            if *number != expected {
                bail!(
                    "expected marker '-- query {}', found '-- query {}'",
                    expected,
                    number
                );
            }
        }
        let mut sections = Vec::with_capacity(markers.len());
        let mut mysql = HashMap::new();
        for (index, &(start, number)) in markers.iter().enumerate() {
            let end = markers
                .get(index + 1)
                .map_or(source.len(), |(next, _)| *next);
            let range = start..end;
            if native.is_some()
                && let Some(section) = MySqlSection::parse(source, &range)?
            {
                mysql.insert(number, section);
            }
            sections.push((number, range));
        }
        return Ok(CaseSourceFrames {
            file_preface: 0..markers[0].0,
            engine_preface: 0..markers[0].0,
            sections,
            mysql,
        });
    }

    // Unmarked cases retain the original line-ending-semicolon rule. This
    // is case framing, not the SQL statement splitter or a second SQL parser.
    let mut sections = Vec::new();
    let mut start = 0;
    let mut has_sql = false;
    for (_, end, line) in &lines {
        let trimmed = line.trim();
        has_sql |= !trimmed.is_empty() && !trimmed.starts_with("--");
        if trimmed.ends_with(';') {
            if has_sql {
                sections.push((sections.len() + 1, start..*end));
            }
            start = *end;
            has_sql = false;
        }
    }
    if has_sql {
        sections.push((sections.len() + 1, start..source.len()));
    }
    if sections.is_empty() {
        sections.push((1, 0..source.len()));
    }
    Ok(CaseSourceFrames {
        file_preface: 0..source.len(),
        engine_preface: 0..markers.first().map_or(source.len(), |(start, _)| *start),
        sections,
        mysql: HashMap::new(),
    })
}

/// Source fields from the native case definition, before runtime name preparation.
#[derive(Debug, Clone)]
pub struct CaseSourceDefinition {
    pub file_preface: std::ops::Range<usize>,
    pub file_meta: QueryMeta,
    pub sequential_line: Option<usize>,
    pub steps: Vec<CaseSourceStep>,
}

/// One native section, including metadata-only and shell sections.
#[derive(Debug, Clone)]
pub struct CaseSourceStep {
    pub query_number: usize,
    pub source_range: std::ops::Range<usize>,
    pub sql: String,
    pub meta: QueryMeta,
}

/// Extract the original framing and metadata without substituting variables.
///
/// Ranges refer to `source`. MySQL actions keep their literal body. Ordinary
/// steps use the loader's preface and line-ending handling, which does not
/// guarantee a contiguous source range or that the SQL parses. Callers retain
/// the source and own subsequent preparation receipts. Metadata grants no runtime
/// control authority. The regular expressions are the caller's existing
/// metadata and query-marker inputs, as for `load_sql_case_from_file`.
pub fn extract_case_source_definition(
    source: &str,
    meta_re: &Regex,
    marker_re: &Regex,
) -> Result<CaseSourceDefinition> {
    let mut frames = frame_case_source(source, marker_re)?;
    let file_meta = extract_file_meta(
        source,
        &frames,
        meta_re,
        MetadataNameBinding::LiteralDefinition,
    )
    .context("invalid file-level metadata for query 1")?;
    let mut steps = Vec::with_capacity(frames.sections.len());
    for (query_number, source_range) in frames.sections {
        if let Some(section) = frames.mysql.remove(&query_number) {
            let step = section.into_step(source, query_number);
            steps.push(CaseSourceStep {
                query_number,
                source_range,
                sql: step.sql,
                meta: step.meta,
            });
            continue;
        }
        let section = source[source_range.clone()]
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>();
        let (section_meta, sql) = extract_meta_and_sql_with_name_binding(
            &section,
            meta_re,
            MetadataNameBinding::LiteralDefinition,
            Some(line_at(source, source_range.start)),
        )
        .with_context(|| format!("invalid metadata for query {query_number}"))?;
        let meta = merge_meta(&file_meta, &section_meta);
        validate_engine_directives(&meta)
            .with_context(|| format!("invalid engine directives in query {query_number}"))?;
        validate_statement_observations(&meta, &sql, MetadataNameBinding::LiteralDefinition)
            .with_context(|| format!("invalid statement observation in query {query_number}"))?;
        steps.push(CaseSourceStep {
            query_number,
            source_range,
            sql,
            meta,
        });
    }
    let sequential_line = source
        .split_inclusive('\n')
        .enumerate()
        .scan(0, |offset, (index, line)| {
            let start = *offset;
            *offset += line.len();
            Some((index + 1, start, line))
        })
        .find_map(|(line_number, start, line)| {
            ((legacy_name_line_has_sequential_tag(line)
                && !steps.iter().any(|step| {
                    step.meta.mysql_native.is_some() && step.source_range.contains(&start)
                }))
                || (frames.file_preface.contains(&start) && is_sequential_metadata(line, meta_re)))
            .then_some(line_number)
        });
    Ok(CaseSourceDefinition {
        sequential_line,
        file_preface: frames.file_preface,
        file_meta,
        steps,
    })
}

#[cfg(test)]
pub fn load_sql_case_from_file(
    sql_path: &Path,
    meta_re: &Regex,
    marker_re: &Regex,
    variables: &HashMap<String, String>,
) -> Result<Option<SqlCase>> {
    let source = fs::read_to_string(sql_path)
        .with_context(|| format!("read SQL case {}", sql_path.display()))?;
    load_sql_case_from_source(sql_path, &source, meta_re, marker_re, variables)
}

pub(crate) fn load_sql_case_from_source(
    sql_path: &Path,
    source: &str,
    meta_re: &Regex,
    marker_re: &Regex,
    variables: &HashMap<String, String>,
) -> Result<Option<SqlCase>> {
    let case_id = sql_path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .ok_or_else(|| anyhow::anyhow!("invalid SQL file name: {}", sql_path.display()))?;
    let case_variables = case_placeholder_variables(variables, case_id)?;
    prepare_sql_case(
        sql_path,
        source,
        meta_re,
        marker_re,
        &case_variables,
        MetadataNameBinding::Bound,
    )
}

/// Load a case while preserving supplied placeholder tokens. This is used by
/// read-only source inventories whose output must not contain run-specific IDs.
/// Metadata identifier templates remain literal definition names. This entry
/// point grants no runtime control authority; executable cases use the bound
/// loader and its ordinary SQL object-name validation.
pub fn load_sql_case_from_file_preserving_placeholders(
    sql_path: &Path,
    meta_re: &Regex,
    marker_re: &Regex,
    variables: &HashMap<String, String>,
) -> Result<Option<SqlCase>> {
    load_sql_case_from_file_with_variables(
        sql_path,
        meta_re,
        marker_re,
        variables,
        MetadataNameBinding::LiteralDefinition,
    )
}

fn load_sql_case_from_file_with_variables(
    sql_path: &Path,
    meta_re: &Regex,
    marker_re: &Regex,
    case_variables: &HashMap<String, String>,
    name_binding: MetadataNameBinding,
) -> Result<Option<SqlCase>> {
    let content = fs::read_to_string(sql_path)
        .with_context(|| format!("read SQL case {}", sql_path.display()))?;
    prepare_sql_case(
        sql_path,
        &content,
        meta_re,
        marker_re,
        case_variables,
        name_binding,
    )
}

fn prepare_sql_case(
    sql_path: &Path,
    content: &str,
    meta_re: &Regex,
    marker_re: &Regex,
    case_variables: &HashMap<String, String>,
    name_binding: MetadataNameBinding,
) -> Result<Option<SqlCase>> {
    let base_name = sql_path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow::anyhow!("invalid SQL file name: {}", sql_path.display()))?
        .to_string();
    let original = content;
    let (engine, mut native) = mysql_source(original, marker_re)
        .with_context(|| format!("{}: invalid MySQL step", sql_path.display()))?;
    let mut expected_variables = case_variables.clone();
    if matches!(name_binding, MetadataNameBinding::Bound)
        && (engine.contains("${mysql_db}")
            || native
                .values()
                .any(|section| section.action.db() == MySqlDatabase::Case))
    {
        expected_variables.insert(
            "mysql_db".into(),
            novarocks_cluster_harness::mysql::private_database(),
        );
    }
    let case_variables = &expected_variables;
    let case_dbs = detect_case_dbs(&engine, case_variables);
    let content = substitute_placeholders(
        &engine,
        case_variables,
        &format!("{}: placeholder substitution", sql_path.display()),
    )?;
    let catalogs = crate::catalog_symbol::CatalogSymbols::from_variables(case_variables)?;
    let (content, namespace_rewrites) = match name_binding {
        MetadataNameBinding::LiteralDefinition => (content, Default::default()),
        MetadataNameBinding::Bound => {
            let (namespaced, mapping) =
                crate::fixture_context::prepare_trino_namespaces(&content, case_variables)?;
            (catalogs.rewrite_source(&namespaced)?, mapping)
        }
    };

    let lines: Vec<String> = content.lines().map(ToString::to_string).collect();
    let frames = frame_case_source(&content, marker_re)
        .map_err(|error| anyhow::anyhow!("{}: {error}", sql_path.display()))?;
    let file_meta_lines: Vec<_> = content[frames.file_preface.clone()]
        .lines()
        .map(ToString::to_string)
        .collect();
    let file_meta =
        extract_file_meta(&content, &frames, meta_re, name_binding).with_context(|| {
            format!(
                "{}: invalid file-level metadata for query 1",
                sql_path.display()
            )
        })?;
    ensure!(
        frames.sections.len() <= 1
            || (file_meta.iceberg_view_fixture.is_none()
                && file_meta.iceberg_view_fixture_unchanged.is_none()),
        "{}: Iceberg view fixture directives belong to a specific query step",
        sql_path.display()
    );

    // Detect case-level sequential flags from the native runner metadata and
    // from migrated legacy `-- name: ... @sequential` markers.
    let is_sequential = detect_case_sequential(&lines, &file_meta_lines, meta_re);

    let mut steps = Vec::new();
    for (query_number, range) in frames.sections {
        if let Some(section) = native.remove(&query_number) {
            steps.push(section.into_step(original, query_number));
            continue;
        }
        let prepared_section = &content[range.clone()];
        let section: Vec<_> = prepared_section.lines().map(ToString::to_string).collect();
        let section_id = if query_number == 1 {
            base_name.as_str().to_string()
        } else {
            format!("{}-{}", base_name, query_number)
        };

        let (section_meta, sql) = extract_meta_and_sql_with_name_binding(
            &section,
            meta_re,
            name_binding,
            Some(line_at(&content, range.start)),
        )
        .with_context(|| {
            format!(
                "{} ({}): invalid metadata for query {query_number}",
                sql_path.display(),
                section_id
            )
        })?;
        let mut merged_meta = merge_meta(&file_meta, &section_meta);
        validate_engine_directives(&merged_meta).with_context(|| {
            format!(
                "{} ({}): invalid engine directives in query {query_number}",
                sql_path.display(),
                section_id
            )
        })?;
        let sql = crate::fixture_context::rewrite_metadata_filters(&sql, &namespace_rewrites);
        validate_statement_observations(&merged_meta, &sql, name_binding).with_context(|| {
            format!(
                "{} ({}): invalid statement observation in query {query_number}",
                sql_path.display(),
                section_id
            )
        })?;
        if sql.is_empty() {
            validate_trino_error_expectation(&merged_meta, Some(&sql))?;
            validate_update_count_expectation(&merged_meta, Some(&sql))?;
            continue;
        }

        ensure!(
            !merged_meta.cleanup
                || (merged_meta.iceberg_view_fixture.is_none()
                    && merged_meta.iceberg_view_fixture_unchanged.is_none()),
            "{} ({}): Iceberg view fixture directives must precede cleanup steps",
            sql_path.display(),
            section_id
        );
        catalogs.rewrite_meta(&mut merged_meta, &sql)?;
        validate_trino_error_expectation(&merged_meta, Some(&sql))?;
        validate_update_count_expectation(&merged_meta, Some(&sql)).with_context(|| {
            format!(
                "{} ({}): invalid update count expectation",
                sql_path.display(),
                section_id
            )
        })?;
        validate_sql_error_expectations(&merged_meta, production_sql_error_descriptors())
            .with_context(|| {
                format!(
                    "{} ({}): invalid SQL error expectation",
                    sql_path.display(),
                    section_id
                )
            })?;
        validate_result_rows_assertion(&merged_meta).with_context(|| {
            format!(
                "{} ({}): invalid result row assertion",
                sql_path.display(),
                section_id
            )
        })?;
        let step = SqlStep {
            query_number,
            sql,
            meta: merged_meta,
        };
        steps.push(step);
    }

    if steps.is_empty() {
        validate_update_count_expectation(&file_meta, Some(""))?;
        return Ok(None);
    }

    Ok(Some(SqlCase {
        auto_db: case_variables.get("case_db").cloned().unwrap_or_default(),
        expected_variables,
        namespace_rewrites,
        source_file: sql_path.to_path_buf(),
        case_id: base_name,
        steps,
        case_dbs,
        sequential: is_sequential,
    }))
}

pub fn parse_suite_hook_meta(
    lines: &[String],
    meta_re: &Regex,
) -> Result<(Option<String>, Option<String>)> {
    let mut catalog = None;
    let mut db = None;
    for line in lines {
        let Some((key, raw_value)) = parse_meta_line(line, meta_re) else {
            continue;
        };
        match key.as_str() {
            "catalog" => catalog = Some(raw_value),
            "db" => db = Some(raw_value),
            other => {
                bail!(
                    "unsupported suite hook metadata key '{}'; only @catalog and @db are allowed",
                    other
                );
            }
        }
    }
    Ok((catalog, db))
}

pub fn extract_suite_hook(
    lines: &[String],
    meta_re: &Regex,
) -> Result<(Option<String>, Option<String>, String)> {
    let mut preface_meta_lines: Vec<String> = Vec::new();
    let mut sql_lines: Vec<String> = Vec::new();
    let mut started = false;

    for line in lines {
        let stripped = line.trim();
        if !started {
            if stripped.is_empty() {
                continue;
            }
            if stripped.starts_with("--") {
                preface_meta_lines.push(line.clone());
                continue;
            }
            started = true;
        }
        sql_lines.push(line.trim_end().to_string());
    }

    let (catalog, db) = parse_suite_hook_meta(&preface_meta_lines, meta_re)?;
    let sql = sql_lines.join("\n").trim().to_string();
    Ok((catalog, db, sql))
}

pub fn load_suite_hook(
    hook_path: Option<&Path>,
    meta_re: &Regex,
    variables: &HashMap<String, String>,
) -> Result<Option<SuiteHook>> {
    let Some(path) = hook_path else {
        return Ok(None);
    };
    if !path.exists() {
        return Ok(None);
    }
    let source =
        fs::read_to_string(path).with_context(|| format!("read failed: {}", path.display()))?;
    prepare_suite_hook(path, &source, meta_re, variables)
}

fn prepare_suite_hook(
    path: &Path,
    content: &str,
    meta_re: &Regex,
    variables: &HashMap<String, String>,
) -> Result<Option<SuiteHook>> {
    let content = substitute_placeholders(
        content,
        variables,
        &format!("{}: placeholder substitution", path.display()),
    )?;
    let lines: Vec<String> = content.lines().map(ToString::to_string).collect();
    let (mut catalog, db, sql) = extract_suite_hook(&lines, meta_re)
        .with_context(|| format!("{}: invalid suite hook metadata", path.display()))?;
    if sql.is_empty() {
        return Ok(None);
    }
    let catalogs = crate::catalog_symbol::CatalogSymbols::from_variables(variables)?;
    let sql = catalogs.rewrite_source(&sql)?;
    if let Some(value) = &mut catalog
        && let Some(mapped) = catalogs.lookup(value)
    {
        *value = mapped.into();
    }

    Ok(Some(SuiteHook {
        path: path.to_path_buf(),
        sql,
        catalog,
        db,
    }))
}

#[cfg(test)]
mod tests;
