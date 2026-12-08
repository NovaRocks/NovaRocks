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
use novarocks_failpoint::{
    QueryLifecycleFaultKind, cleanup_fault_directive_names, parse_cleanup_fault_directive,
    parse_runner_rfo_kind, runner_rfo_kind_names,
};
use regex::Regex;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

pub(crate) const MV_DOCUMENT_OBSERVATION_TAG: &str = "test-capability:mv-document-observation";

pub(crate) fn validate_test_capability_tags(tags: &[String]) -> Result<()> {
    for tag in tags {
        if !tag.starts_with("test-capability:") {
            bail!(
                "ordinary @tags value {tag:?} is not supported; declare test features in suite.toml"
            );
        }
        if tag != MV_DOCUMENT_OBSERVATION_TAG {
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
            ) {
                return Some((bare_key, String::new()));
            }
            let (key, value) = body.split_once('=')?;
            return (matches!(
                key.trim().to_ascii_lowercase().as_str(),
                "expect_trino_error"
                    | "expect_update_count"
                    | "iceberg_dictionary_output"
                    | "iceberg_view_fixture"
                    | "iceberg_view_fixture_unchanged"
                    | "native_observation_attempts"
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

/// `<mv>,catalog=<catalog>,database=<database>`.
///
/// Every part is required: a declaration names one exact target, and a
/// defaulted catalog or database would let a case resume something other than
/// the MV it just closed.
fn parse_mv_resume_management(raw: &str) -> anyhow::Result<MvResumeManagementDirective> {
    let mut parts = raw
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty());
    let mv = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("@mv_resume_management requires an MV name"))?
        .to_string();
    let mut catalog = None;
    let mut database = None;
    for part in parts {
        if let Some(value) = part.strip_prefix("catalog=") {
            catalog = Some(value.to_string());
        } else if let Some(value) = part.strip_prefix("database=") {
            database = Some(value.to_string());
        } else {
            bail!("@mv_resume_management does not understand `{part}`");
        }
    }
    Ok(MvResumeManagementDirective {
        mv,
        catalog: catalog
            .ok_or_else(|| anyhow::anyhow!("@mv_resume_management requires catalog=<catalog>"))?,
        database: database
            .ok_or_else(|| anyhow::anyhow!("@mv_resume_management requires database=<database>"))?,
    })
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
        "after-commit-hold-for-frontend-kill" => {
            PublicationCatalogFault::AfterCommitHoldForFrontendKill
        }
        "incomplete-discovery" => PublicationCatalogFault::IncompleteDiscovery,
        "corrupt-package" => PublicationCatalogFault::CorruptPackage,
        other => anyhow::bail!(
            "invalid @publication_catalog_fault fault `{other}`; expected before-dispatch, before-dispatch-forbidden, before-dispatch-hold-for-concurrent-shell, before-requirement-check-hold-for-concurrent-shell, after-commit-before-response, after-commit-before-response-hide-table-load, after-commit-hold-for-frontend-kill, incomplete-discovery, corrupt-package"
        ),
    };
    let compatible = matches!(
        (action, fault),
        (
            PublicationCatalogAction::StageCreate | PublicationCatalogAction::TableCommit,
            PublicationCatalogFault::BeforeDispatch
                | PublicationCatalogFault::BeforeDispatchForbidden
                | PublicationCatalogFault::AfterCommitBeforeResponse
                | PublicationCatalogFault::AfterCommitHoldForFrontendKill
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
    let content_target_close = QueryLifecycleFaultKind::MvContentTargetEnumerationClose;
    let kind = parse_runner_rfo_kind(kind.trim())
        .or_else(|| (kind.trim() == content_target_close.as_str()).then_some(content_target_close))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "invalid query_lifecycle_fault kind {:?}; expected one of {}",
                kind.trim(),
                runner_rfo_kind_names()
                    .chain(std::iter::once(content_target_close.as_str()))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })?;
    let be_index = index
        .trim()
        .parse::<usize>()
        .with_context(|| format!("invalid query_lifecycle_fault BE index {:?}", index.trim()))?;
    ensure!(
        kind != content_target_close || be_index == 0,
        "the exact FE content-target fault uses index 0"
    );
    Ok(QueryLifecycleFaultDirective { kind, be_index })
}

fn parse_kill_be_at_lifecycle_phase(raw: &str) -> anyhow::Result<KillBeAtLifecyclePhaseDirective> {
    let (be_index, phase) = raw.split_once(',').ok_or_else(|| {
        anyhow::anyhow!("@kill_be_at_lifecycle_phase requires <be_index>,<phase>; received {raw:?}")
    })?;
    let be_index = be_index
        .trim()
        .parse::<usize>()
        .with_context(|| format!("invalid kill_be_at_lifecycle_phase BE index {be_index:?}"))?;
    let phase = QueryLifecyclePhase::parse(phase.trim()).ok_or_else(|| {
        anyhow::anyhow!(
            "invalid kill_be_at_lifecycle_phase phase {phase:?}; expected terminal-retained"
        )
    })?;
    if phase != QueryLifecyclePhase::TerminalRetained {
        bail!(
            "invalid kill_be_at_lifecycle_phase phase {}; expected terminal-retained",
            phase.as_str()
        );
    }
    Ok(KillBeAtLifecyclePhaseDirective { be_index, phase })
}

/// Resolve the exact registered log marker and validate any field filters.
/// SQL case loading calls this before observation grants can be planned.
pub(crate) fn parse_observation_marker(
    pattern: &str,
) -> Result<&'static novarocks_failpoint::observation_marker::ObservationMarker> {
    let mut fields = pattern.split_whitespace();
    let name = fields.next().unwrap_or_default();
    let marker = novarocks_failpoint::observation_marker::lookup(name)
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
            "query_stats_contract" => {
                if meta.query_stats_contract.is_some() {
                    bail!("duplicate @query_stats_contract directive in the same metadata scope");
                }
                meta.query_stats_contract = Some(
                    crate::query_stats_contract::QueryStatsContract::parse(&raw_value)?,
                );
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
            "catalog" => {
                bail!(
                    "@catalog metadata is no longer supported; use suite init.sql metadata instead"
                );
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
            "cleanup_fault" => {
                if parse_cleanup_fault_directive(&raw_value).is_none() {
                    bail!(
                        "invalid cleanup_fault: {raw_value}; expected one of {}",
                        cleanup_fault_directive_names()
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                }
                meta.cleanup_fault = Some(raw_value);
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
                    "after-frontend-exit" => PublicationCatalogFaultTiming::AfterFrontendExit,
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
            "kill_fe_after_mv_known_committed_before_projector_cas" => {
                meta.kill_fe_after_mv_known_committed_before_projector_cas =
                    parse_bool(&raw_value)?;
            }
            "restart_be_after_establish_participation_index" => {
                let value = raw_value.parse::<usize>().with_context(|| {
                    format!("invalid restart_be_after_establish_participation_index: {raw_value}")
                })?;
                meta.restart_be_after_establish_participation_index = Some(value);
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
            "terminal_snapshot_conflict_be_index" => {
                let value = raw_value.parse::<usize>().with_context(|| {
                    format!("invalid terminal_snapshot_conflict_be_index: {raw_value}")
                })?;
                meta.terminal_snapshot_conflict_be_index = Some(value);
            }
            "task_update_replay_barrier" => {
                anyhow::ensure!(
                    meta.task_update_replay_barrier.is_none(),
                    "duplicate task_update_replay_barrier directive"
                );
                meta.task_update_replay_barrier = Some(parse_bool(&raw_value)?);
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
            "kill_query_at_lifecycle_phase" => {
                meta.kill_query_at_lifecycle_phase = QueryLifecyclePhase::parse(&raw_value)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "invalid kill_query_at_lifecycle_phase: {raw_value}; expected staging, staged, starting, running, or terminal-retained"
                        )
                    })
                    .map(Some)?;
            }
            "kill_be_at_lifecycle_phase" => {
                meta.kill_be_at_lifecycle_phase =
                    Some(parse_kill_be_at_lifecycle_phase(&raw_value)?);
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
            "imv_accelerator_wipe_restart" => {
                // The wipe issues its own CALL at the `wipe` level, so the
                // parsed level is not consulted for this directive.
                meta.imv_accelerator_wipe_restart = Some(parse_imv_stateless_rebuild(&raw_value)?);
            }
            "mv_resume_management" => {
                meta.mv_resume_management = Some(parse_mv_resume_management(&raw_value)?);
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
            "iceberg_dictionary_output" => {
                meta.iceberg_dictionary_output = Some(match raw_value.as_str() {
                    "true" => true,
                    "false" => false,
                    _ => bail!("@iceberg_dictionary_output requires true or false"),
                });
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
        order_sensitive: override_meta.order_sensitive.or(base.order_sensitive),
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
        query_stats_contract: override_meta
            .query_stats_contract
            .clone()
            .or_else(|| base.query_stats_contract.clone()),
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
        kill_fe_after_mv_known_committed_before_projector_cas: override_meta
            .kill_fe_after_mv_known_committed_before_projector_cas
            || base.kill_fe_after_mv_known_committed_before_projector_cas,
        restart_be_after_establish_participation_index: override_meta
            .restart_be_after_establish_participation_index
            .or(base.restart_be_after_establish_participation_index),
        restart_fe_after_step: override_meta.restart_fe_after_step || base.restart_fe_after_step,
        kill_fe_after_step: override_meta.kill_fe_after_step || base.kill_fe_after_step,
        cleanup_fault: override_meta
            .cleanup_fault
            .clone()
            .or_else(|| base.cleanup_fault.clone()),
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
        terminal_snapshot_conflict_be_index: override_meta
            .terminal_snapshot_conflict_be_index
            .or(base.terminal_snapshot_conflict_be_index),
        query_lifecycle_fault: override_meta
            .query_lifecycle_fault
            .or(base.query_lifecycle_fault),
        task_update_replay_barrier: override_meta
            .task_update_replay_barrier
            .or(base.task_update_replay_barrier),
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
        kill_query_at_lifecycle_phase: override_meta
            .kill_query_at_lifecycle_phase
            .or(base.kill_query_at_lifecycle_phase),
        kill_be_at_lifecycle_phase: override_meta
            .kill_be_at_lifecycle_phase
            .or(base.kill_be_at_lifecycle_phase),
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
        imv_accelerator_wipe_restart: override_meta
            .imv_accelerator_wipe_restart
            .clone()
            .or_else(|| base.imv_accelerator_wipe_restart.clone()),
        mv_resume_management: override_meta
            .mv_resume_management
            .clone()
            .or_else(|| base.mv_resume_management.clone()),
        mv_rest_document_graph: override_meta
            .mv_rest_document_graph
            .clone()
            .or_else(|| base.mv_rest_document_graph.clone()),
        execution_observation_attempts: override_meta
            .execution_observation_attempts
            .clone()
            .or_else(|| base.execution_observation_attempts.clone()),
        iceberg_dictionary_output: override_meta
            .iceberg_dictionary_output
            .or(base.iceberg_dictionary_output),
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

/// The native case framing shared by execution and source-position consumers.
/// Ranges refer to the supplied bytes; no SQL or metadata is rewritten here.
pub(crate) struct CaseSourceFrames {
    pub file_preface: std::ops::Range<usize>,
    pub sections: Vec<(usize, std::ops::Range<usize>)>,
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
    // A single marker is decorative. Multiple markers must be consecutive
    // from one, exactly as in the native loader's original line framing.
    if markers.len() > 1 {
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
        let sections = markers
            .iter()
            .enumerate()
            .map(|(index, (start, number))| {
                let end = markers
                    .get(index + 1)
                    .map(|(next, _)| *next)
                    .unwrap_or(source.len());
                (*number, *start..end)
            })
            .collect();
        return Ok(CaseSourceFrames {
            file_preface: 0..markers[0].0,
            sections,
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
        sections,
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
/// Ranges refer to `source`. `sql` uses the same preface and line-ending
/// handling as the native loader; it is not a contiguous source range or a
/// guarantee that the SQL parses. Callers retain the original source and own
/// any subsequent preparation receipts. Parsed metadata grants no runtime
/// control authority. The regular expressions are the caller's existing
/// metadata and query-marker inputs, as for `load_sql_case_from_file`.
pub fn extract_case_source_definition(
    source: &str,
    meta_re: &Regex,
    marker_re: &Regex,
) -> Result<CaseSourceDefinition> {
    let frames = frame_case_source(source, marker_re)?;
    let file_meta_lines = source[frames.file_preface.clone()]
        .lines()
        .map(str::to_string)
        .collect::<Vec<_>>();
    let (file_meta, _) = extract_meta_and_sql_with_name_binding(
        &file_meta_lines,
        meta_re,
        MetadataNameBinding::LiteralDefinition,
        Some(1),
    )
    .context("invalid file-level metadata for query 1")?;
    let mut steps = Vec::with_capacity(frames.sections.len());
    for (query_number, source_range) in frames.sections {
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
            (legacy_name_line_has_sequential_tag(line)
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
    let case_dbs = detect_case_dbs(content, case_variables);
    let content = substitute_placeholders(
        content,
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
    let (file_meta, _) =
        extract_meta_and_sql_with_name_binding(&file_meta_lines, meta_re, name_binding, Some(1))
            .with_context(|| {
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
        if let Some(contract) = &merged_meta.query_stats_contract {
            if merged_meta.expect_trino_error.is_some()
                || merged_meta.expect_error.is_some()
                || merged_meta.expect_error_code.is_some()
                || merged_meta.expect_sql_code.is_some()
                || merged_meta.expect_sql_phase.is_some()
                || merged_meta.expect_error_at.is_some()
                || merged_meta.expect_error_tier.is_some()
            {
                bail!(
                    "{} ({}): @query_stats_contract cannot be combined with error expectations",
                    sql_path.display(),
                    section_id
                );
            }
            contract.validate_sql(&sql).with_context(|| {
                format!(
                    "{} ({}): invalid @query_stats_contract SQL",
                    sql_path.display(),
                    section_id
                )
            })?;
        }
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
        expected_variables: case_variables.clone(),
        namespace_rewrites,
        auto_db: case_variables.get("case_db").cloned().unwrap_or_default(),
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

#[cfg(test)]
mod opt5_directive_tests {
    use super::*;
    use regex::Regex;

    #[test]
    fn case_source_definition_keeps_original_ranges_and_metadata() {
        let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let source = "-- café\r\n-- @order_sensitive=true\r\n-- query 1 local note\r\n-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR\r\nSELECT @bad;  \r\n-- query 2\r\n-- metadata only\r\n-- query 3\nSELECT 1;\n";
        let fields = extract_case_source_definition(source, &meta, &marker).unwrap();
        assert_eq!(
            &source[fields.file_preface],
            "-- café\r\n-- @order_sensitive=true\r\n"
        );
        assert_eq!(fields.file_meta.order_sensitive, Some(true));
        assert_eq!(fields.steps.len(), 3);
        let first = &fields.steps[0];
        assert_eq!(
            &source[first.source_range.clone()],
            "-- query 1 local note\r\n-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR\r\nSELECT @bad;  \r\n"
        );
        assert_eq!(first.query_number, 1);
        assert_eq!(first.sql, "SELECT @bad;");
        assert_eq!(first.meta.order_sensitive, Some(true));
        let expected = first.meta.expect_trino_error.as_ref().unwrap();
        assert_eq!(expected.name, "SYNTAX_ERROR");
        assert_eq!(expected.error_type, "USER_ERROR");
        assert_eq!(fields.steps[1].sql, "");
        assert!(fields.steps[1].meta.expect_trino_error.is_none());
        assert_eq!(fields.steps[2].sql, "SELECT 1;");
        assert_eq!(fields.steps[2].meta.order_sensitive, Some(true));
        assert!(
            extract_case_source_definition(
                "-- query 1\nSELECT 1;\n-- query 3\nSELECT 2;",
                &meta,
                &marker
            )
            .is_err()
        );
    }

    #[test]
    fn case_source_definition_does_not_prepare_names_or_execute_shells() {
        let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let source = "-- query 1\nSELECT '${case_db}', default_catalog.${case_db}.t;\n-- query 2\nshell: echo '${case_db}'\n";
        let fields = extract_case_source_definition(source, &meta, &marker).unwrap();
        assert_eq!(
            fields.steps[0].sql,
            "SELECT '${case_db}', default_catalog.${case_db}.t;"
        );
        assert_eq!(fields.steps[1].sql, "shell: echo '${case_db}'");
        assert_eq!(
            &source[fields.steps[1].source_range.clone()],
            "-- query 2\nshell: echo '${case_db}'\n"
        );
        let decorative = "-- query 14\nSELECT 1; SELECT 2;\n";
        let fields = extract_case_source_definition(decorative, &meta, &marker).unwrap();
        assert_eq!(fields.steps.len(), 1);
        assert_eq!(fields.steps[0].query_number, 1);
        assert_eq!(fields.steps[0].sql, "SELECT 1; SELECT 2;");
    }

    #[test]
    fn source_frames_preserve_marked_byte_ranges_and_empty_steps() {
        let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let source = "-- café\r\n-- query 1\r\nSELECT 1;\r\n-- query 2\r\n-- metadata only\r\n-- query 3\nSELECT 1;\n";
        let frames = frame_case_source(source, &marker).unwrap();
        assert_eq!(&source[frames.file_preface], "-- café\r\n");
        assert_eq!(frames.sections.len(), 3);
        assert_eq!(
            frames.sections.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            &source[frames.sections[0].1.clone()],
            "-- query 1\r\nSELECT 1;\r\n"
        );
        assert_eq!(
            &source[frames.sections[1].1.clone()],
            "-- query 2\r\n-- metadata only\r\n"
        );
        assert_eq!(
            &source[frames.sections[2].1.clone()],
            "-- query 3\nSELECT 1;\n"
        );
        assert!(
            frame_case_source("-- query 1\nSELECT 1;\n-- query 3\nSELECT 2;", &marker).is_err()
        );
    }

    #[test]
    fn source_frames_keep_unmarked_line_rules_and_local_directives() {
        let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let source = "-- comment ending in semicolon;\r\n-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR\nSELECT @x;\r\nSELECT 1;\n-- trailing comment\n";
        let frames = frame_case_source(source, &marker).unwrap();
        assert_eq!(frames.file_preface, 0..source.len());
        assert_eq!(frames.sections.len(), 2);
        let mut seen = Vec::new();
        for (number, range) in frames.sections {
            let lines = source[range]
                .lines()
                .map(str::to_string)
                .collect::<Vec<_>>();
            let (controls, sql) = extract_meta_and_sql(&lines, &meta).unwrap();
            seen.push((number, controls.expect_trino_error.is_some(), sql));
        }
        assert_eq!(
            seen,
            vec![
                (1, true, "SELECT @x;".into()),
                (2, false, "SELECT 1;".into())
            ]
        );
        let decorative = "-- query 14\nSELECT 1; SELECT 2;\nSELECT 3";
        let frames = frame_case_source(decorative, &marker).unwrap();
        assert_eq!(
            frames.sections.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            &decorative[frames.sections[0].1.clone()],
            "-- query 14\nSELECT 1; SELECT 2;\n"
        );
        assert_eq!(&decorative[frames.sections[1].1.clone()], "SELECT 3");
    }

    pub(super) fn meta_re() -> Regex {
        // Same regex used by the runner — see tests/sql/runner/src/main.rs:1600.
        Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap()
    }

    #[test]
    fn iceberg_dictionary_directive_preserves_default_true_and_explicit_false() {
        let re = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+)$").unwrap();
        let parse = |value: &str| parse_meta(&[value.to_string()], &re);
        let enabled = parse("-- @iceberg_dictionary_output=true").unwrap();
        let disabled = parse("-- @iceberg_dictionary_output=false").unwrap();
        assert_eq!(QueryMeta::default().iceberg_dictionary_output, None);
        assert_eq!(enabled.iceberg_dictionary_output, Some(true));
        assert_eq!(disabled.iceberg_dictionary_output, Some(false));
        assert_eq!(
            merge_meta(&enabled, &disabled).iceberg_dictionary_output,
            Some(false)
        );
        for invalid in [
            "-- @iceberg_dictionary_output=",
            "-- @iceberg_dictionary_output=1",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn parse_meta_collects_explain_contains() {
        let re = meta_re();
        let lines = vec![
            "-- @explain_contains=INNER JOIN".to_string(),
            "-- @explain_contains=stats={rows=".to_string(),
        ];
        let meta = parse_meta(&lines, &re).expect("parse ok");
        assert_eq!(
            meta.explain_contains,
            vec!["INNER JOIN".to_string(), "stats={rows=".to_string()],
        );
    }

    #[test]
    fn parse_meta_collects_explain_not_contains() {
        let re = meta_re();
        let lines = vec![
            "-- @explain_not_contains=LogicalJoin".to_string(),
            "-- @explain_not_contains=ShuffleExchange".to_string(),
        ];
        let meta = parse_meta(&lines, &re).expect("parse ok");
        assert_eq!(
            meta.explain_not_contains,
            vec!["LogicalJoin".to_string(), "ShuffleExchange".to_string()],
        );
    }

    #[test]
    fn parse_meta_parses_normalize_explain_timing() {
        let re = meta_re();
        let lines = vec!["-- @normalize_explain_timing=true".to_string()];
        let meta = parse_meta(&lines, &re).expect("parse ok");
        assert!(meta.normalize_explain_timing);
    }

    #[test]
    fn publication_fault_timing_preserves_default_and_rejects_empty_unknown_or_duplicate() {
        let re = meta_re();
        assert!(
            parse_meta(&[], &re)
                .unwrap()
                .publication_catalog_fault_timing
                .is_none()
        );
        for (name, expected) in [
            (
                "before-statement",
                PublicationCatalogFaultTiming::BeforeStatement,
            ),
            (
                "after-frontend-exit",
                PublicationCatalogFaultTiming::AfterFrontendExit,
            ),
        ] {
            let meta = parse_meta(
                &[format!("-- @publication_catalog_fault_timing={name}")],
                &re,
            )
            .unwrap();
            assert_eq!(meta.publication_catalog_fault_timing, Some(expected));
            assert_eq!(
                merge_meta(&meta, &QueryMeta::default()).publication_catalog_fault_timing,
                Some(expected)
            );
        }
        for raw in ["", "after-restart", "before-start"] {
            assert!(
                parse_meta(
                    &[format!("-- @publication_catalog_fault_timing={raw}")],
                    &re
                )
                .is_err()
            );
        }
        assert!(
            parse_meta(
                &[
                    "-- @publication_catalog_fault_timing=before-statement".into(),
                    "-- @publication_catalog_fault_timing=after-frontend-exit".into(),
                ],
                &re
            )
            .is_err()
        );
    }

    #[test]
    fn publication_fault_target_names_are_exact_and_malformed_metadata_is_rejected() {
        let meta = parse_meta(
            &["-- @publication_catalog_fault_target=namespace=ns,table=a_mv".into()],
            &meta_re(),
        )
        .unwrap();
        assert_eq!(
            meta.publication_catalog_fault_target,
            Some(PublicationCatalogFaultTarget::Table {
                namespace: "ns".into(),
                table: "a_mv".into(),
            })
        );
        for (raw, logical) in [(r#""a b""#, "a b"), (r#""a%20b""#, "a%20b")] {
            let parsed =
                parse_publication_catalog_fault_target(&format!("namespace=ns,table={raw}"))
                    .unwrap();
            assert_eq!(
                parsed,
                PublicationCatalogFaultTarget::Table {
                    namespace: "ns".into(),
                    table: logical.into(),
                }
            );
        }
        assert_eq!(
            merge_meta(&meta, &QueryMeta::default()).publication_catalog_fault_target,
            meta.publication_catalog_fault_target
        );
        for raw in [
            "",
            "table=a_mv",
            "namespace=ns",
            "namespace=,table=a_mv",
            "namespace=ns,table=",
            "namespace=ns,table=*",
            "namespace=ns.*,table=a_mv",
            "namespace=IF EXISTS ns,table=a_mv",
            "namespace=ns,table=a_mv FORCE",
            "namespace=ns,table=a_mv;DROP TABLE x.y",
            "namespace=ns,namespace=other,table=a_mv",
            "namespace=ns,table=a_mv,extra=bad",
            "namespace=ns,table=a_mv,view=b_mv",
            "namespace=ns,view=a_mv,table=b_mv",
            "namespace=ns,view=a_mv,view=b_mv",
        ] {
            assert!(
                parse_meta(
                    &[format!("-- @publication_catalog_fault_target={raw}")],
                    &meta_re()
                )
                .is_err(),
                "accepted {raw:?}"
            );
        }
        assert!(
            parse_meta(
                &[
                    "-- @publication_catalog_fault_target=namespace=ns,table=a_mv".into(),
                    "-- @publication_catalog_fault_target=namespace=other,table=a_mv".into(),
                ],
                &meta_re()
            )
            .is_err()
        );
    }

    #[test]
    fn definition_fault_targets_keep_tokens_without_weakening_bound_names() {
        let line = "-- @publication_catalog_fault_target=namespace=ns_${uuid0},table=t_${case_id}";
        assert!(parse_meta(&[line.into()], &meta_re()).is_err());
        let definition = parse_meta_with_name_binding(
            &[line.into()],
            &meta_re(),
            production_sql_error_descriptors(),
            MetadataNameBinding::LiteralDefinition,
            None,
        )
        .unwrap();
        assert_eq!(
            definition.publication_catalog_fault_target,
            Some(PublicationCatalogFaultTarget::Table {
                namespace: "ns_${uuid0}".into(),
                table: "t_${case_id}".into(),
            })
        );
        for raw in [
            "namespace=ns_${uuid0};DROP TABLE x.y,table=t",
            "namespace=ns_${uuid0}.other,table=t",
            "namespace=ns_${uuid0}/other,table=t",
            "namespace=ns_${uuid0,table=t",
            "namespace=ns_${},table=t",
            "namespace=ns_${uuid0},namespace=other,table=t",
            "namespace=ns_${uuid0},table=*",
        ] {
            assert!(parse_definition_publication_catalog_fault_target(raw).is_err());
        }
    }

    #[test]
    fn actual_catalog_isolation_definition_retains_every_fault_control() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../correctness/mv-storage/sql/mv_catalog_isolation.sql");
        let source = fs::read_to_string(&path).unwrap();
        let variables = crate::extension_manifest::literal_placeholder_variables(&source);
        let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let case =
            load_sql_case_from_file_preserving_placeholders(&path, &meta_re(), &marker, &variables)
                .unwrap()
                .unwrap();
        assert_eq!(case.steps.len(), 8);
        let restart = &case.steps[1];
        assert_eq!(restart.query_number, 2);
        assert!(restart.meta.restart_fe_after_step);
        assert!(restart.meta.skip_result_check);
        assert_eq!(restart.sql.trim(), "SELECT 1;");
        let fault = &case.steps[2];
        assert_eq!(fault.query_number, 3);
        assert!(fault.meta.publication_catalog_fault.is_some());
        assert_eq!(
            fault.meta.publication_catalog_fault_target,
            Some(PublicationCatalogFaultTarget::MaterializedViewStorage(
                IcebergViewFixtureTarget {
                    catalog: None,
                    namespace: "ns_${uuid0}".into(),
                    view: "a_mv".into(),
                },
            ))
        );
        assert_eq!(fault.meta.publication_catalog_fault_timing, None);
        assert!(!fault.meta.restart_fe_after_step);
        assert!(
            fault
                .sql
                .contains("FROM system.runtime.materialized_view_states")
        );
        assert!(fault.meta.expect_trino_error.is_none());
        assert_eq!(fault.meta.result_rows_count, Some(1));
        assert_eq!(fault.meta.result_rows_expect.len(), 2);
        assert!(fault.sql.contains("manageability"));
        assert!(fault.sql.contains("manageability_reason"));
        assert!(case.steps[0].sql.contains("ice_rest.ns_${uuid0}"));
    }

    #[test]
    fn publication_fault_target_uses_the_real_case_namespace_rewrite_before_parsing() {
        let dir = tempfile::tempdir().unwrap();
        let raw = "-- @sequential=true\n-- query 1\nCREATE SCHEMA c.ns_${uuid0};\n-- query 2\n-- @publication_catalog_fault=table-load,corrupt-package\n-- @publication_catalog_fault_target=namespace=ns_${uuid0},view=a_mv\nSELECT 1;\n";
        let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
        let variables = crate::fixture_context::test_variables(&["left", "right"]);
        let mut targets = Vec::new();
        for name in ["left", "right"] {
            let path = dir.path().join(format!("{name}.sql"));
            fs::write(&path, raw).unwrap();
            let case = load_sql_case_from_file(&path, &meta_re(), &marker, &variables)
                .unwrap()
                .unwrap();
            let target = case.steps[1]
                .meta
                .publication_catalog_fault_target
                .as_ref()
                .unwrap();
            let PublicationCatalogFaultTarget::MaterializedViewStorage(target) = target else {
                panic!("fault target must remain a public view through namespace binding");
            };
            let case_vars = case_placeholder_variables(&variables, name).unwrap();
            let old_namespace = format!("ns_{}", case_vars["uuid0"]);
            assert_eq!(
                Some(&target.namespace),
                case.namespace_rewrites.get(&old_namespace)
            );
            assert_eq!(target.view, "a_mv");
            assert!(
                case.steps[0]
                    .sql
                    .contains(&format!("c.{}", target.namespace))
            );
            assert!(!target.namespace.contains("${"));
            targets.push(target.namespace.clone());
        }
        assert_ne!(targets[0], targets[1]);
    }

    #[test]
    fn parse_meta_parses_typed_publication_catalog_fault() {
        let re = meta_re();
        let lines = vec![
            "-- @publication_catalog_fault=table-commit,after-commit-before-response".to_string(),
        ];
        let meta = parse_meta(&lines, &re).expect("parse publication catalog fault");
        assert_eq!(
            meta.publication_catalog_fault,
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault: PublicationCatalogFault::AfterCommitBeforeResponse,
            })
        );
    }

    #[test]
    fn parse_meta_parses_catalog_discovery_and_package_read_faults() {
        let re = meta_re();
        for (directive, expected) in [
            (
                "-- @publication_catalog_fault=namespace-list,incomplete-discovery",
                PublicationCatalogFaultDirective {
                    action: PublicationCatalogAction::NamespaceList,
                    fault: PublicationCatalogFault::IncompleteDiscovery,
                },
            ),
            (
                "-- @publication_catalog_fault=table-load,corrupt-package",
                PublicationCatalogFaultDirective {
                    action: PublicationCatalogAction::TableLoad,
                    fault: PublicationCatalogFault::CorruptPackage,
                },
            ),
        ] {
            let meta =
                parse_meta(&[directive.to_string()], &re).expect("parse catalog observation fault");
            assert_eq!(meta.publication_catalog_fault, Some(expected));
        }
        let error = parse_meta(
            &["-- @publication_catalog_fault=namespace-list,corrupt-package".to_string()],
            &re,
        )
        .expect_err("crossed catalog observation fault must be rejected");
        assert!(error.to_string().contains("action/fault combination"));
    }

    #[test]
    fn parse_meta_parses_inflight_publication_frontend_kill_fault() {
        let re = meta_re();
        let meta = parse_meta(
            &[
                "-- @publication_catalog_fault=table-commit,after-commit-hold-for-frontend-kill"
                    .to_string(),
            ],
            &re,
        )
        .expect("parse in-flight frontend kill fault");
        assert_eq!(
            meta.publication_catalog_fault,
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault: PublicationCatalogFault::AfterCommitHoldForFrontendKill,
            })
        );
    }

    #[test]
    fn parse_meta_pairs_pre_requirement_holds_with_concurrent_shell() {
        let re = meta_re();
        for (fault_name, fault) in [
            (
                "before-dispatch-hold-for-concurrent-shell",
                PublicationCatalogFault::BeforeDispatchHoldForConcurrentShell,
            ),
            (
                "before-requirement-check-hold-for-concurrent-shell",
                PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell,
            ),
        ] {
            let meta = parse_meta(
                &[
                    format!("-- @publication_catalog_fault=table-commit,{fault_name}"),
                    "-- @publication_catalog_concurrent_shell=printf 'advance table\\n'"
                        .to_string(),
                ],
                &re,
            )
            .expect("parse concurrent publication hold");

            assert_eq!(
                meta.publication_catalog_fault,
                Some(PublicationCatalogFaultDirective {
                    action: PublicationCatalogAction::TableCommit,
                    fault,
                })
            );
            assert_eq!(
                meta.publication_catalog_concurrent_shell.as_deref(),
                Some("printf 'advance table\\n'")
            );
        }

        let error = parse_meta(
            &["-- @publication_catalog_fault=stage-create,before-dispatch-hold-for-concurrent-shell".to_string()],
            &re,
        )
        .expect_err("concurrent mutation hold is valid only for an existing table commit");
        assert!(
            error.to_string().contains("action/fault combination"),
            "{error:#}"
        );
    }

    #[test]
    fn parse_meta_parses_forbidden_before_dispatch_fault_for_mutations_only() {
        let re = meta_re();
        for (action_name, action) in [
            ("stage-create", PublicationCatalogAction::StageCreate),
            ("table-commit", PublicationCatalogAction::TableCommit),
        ] {
            let meta = parse_meta(
                &[format!(
                    "-- @publication_catalog_fault={action_name},before-dispatch-forbidden"
                )],
                &re,
            )
            .expect("parse forbidden before-dispatch fault");
            assert_eq!(
                meta.publication_catalog_fault,
                Some(PublicationCatalogFaultDirective {
                    action,
                    fault: PublicationCatalogFault::BeforeDispatchForbidden,
                })
            );
            assert_eq!(
                meta.publication_catalog_fault.unwrap().fault.as_str(),
                "before-dispatch-forbidden"
            );
        }
        // The existing 400 fault keeps its own name and meaning.
        let meta = parse_meta(
            &["-- @publication_catalog_fault=stage-create,before-dispatch".to_string()],
            &re,
        )
        .expect("parse before-dispatch fault");
        assert_eq!(
            meta.publication_catalog_fault
                .map(|directive| directive.fault),
            Some(PublicationCatalogFault::BeforeDispatch)
        );
        for action_name in ["namespace-list", "table-load"] {
            let error = parse_meta(
                &[format!(
                    "-- @publication_catalog_fault={action_name},before-dispatch-forbidden"
                )],
                &re,
            )
            .expect_err("a forbidden answer applies only to a mutation request");
            assert!(
                error.to_string().contains("action/fault combination"),
                "{error:#}"
            );
        }
    }

    #[test]
    fn parse_meta_rejects_unknown_publication_catalog_fault_action() {
        let re = meta_re();
        let lines = vec!["-- @publication_catalog_fault=inspect,before-dispatch".to_string()];
        let error = parse_meta(&lines, &re).expect_err("unknown action must fail closed");
        assert!(
            error
                .to_string()
                .contains("invalid @publication_catalog_fault action")
        );
    }

    #[test]
    fn merge_meta_inherits_explain_contains_from_base_when_override_empty() {
        let base = QueryMeta {
            explain_contains: vec!["X".to_string()],
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta::default();
        let merged = merge_meta(&base, &override_meta);
        assert_eq!(merged.explain_contains, vec!["X".to_string()]);
    }

    #[test]
    fn merge_meta_inherits_explain_not_contains_from_base_when_override_empty() {
        let base = QueryMeta {
            explain_not_contains: vec!["Forbidden".to_string()],
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta::default();
        let merged = merge_meta(&base, &override_meta);
        assert_eq!(merged.explain_not_contains, vec!["Forbidden".to_string()]);
    }

    #[test]
    fn merge_meta_overrides_explain_not_contains_when_override_present() {
        let base = QueryMeta {
            explain_not_contains: vec!["Base".to_string()],
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta {
            explain_not_contains: vec!["Override".to_string()],
            ..QueryMeta::default()
        };
        let merged = merge_meta(&base, &override_meta);
        assert_eq!(merged.explain_not_contains, vec!["Override".to_string()]);
    }

    #[test]
    fn merge_meta_normalize_timing_is_logical_or() {
        let base = QueryMeta {
            normalize_explain_timing: true,
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta::default();
        let merged = merge_meta(&base, &override_meta);
        assert!(merged.normalize_explain_timing);
    }

    #[test]
    fn parse_meta_parses_fault_injection_directives() {
        let re = meta_re();
        let lines = vec![
            "-- @kill_be_index=1".to_string(),
            "-- @heartbeat_delay_ms=250".to_string(),
            "-- @restart_be_delay_ms=500".to_string(),
        ];

        let meta = parse_meta(&lines, &re).expect("parse ok");

        assert_eq!(meta.kill_be_index, Some(1));
        assert_eq!(meta.heartbeat_delay_ms, Some(250));
        assert_eq!(meta.restart_be_delay_ms, Some(500));
    }

    #[test]
    fn parse_meta_parses_post_step_frontend_restart() {
        let re = meta_re();
        let meta = parse_meta(&["-- @restart_fe_after_step=true".to_string()], &re)
            .expect("parse frontend restart directive");
        assert!(meta.restart_fe_after_step);

        let inherited = merge_meta(
            &meta,
            &QueryMeta {
                restart_fe_after_step: false,
                ..QueryMeta::default()
            },
        );
        assert!(inherited.restart_fe_after_step);
    }

    #[test]
    fn parse_meta_parses_post_step_frontend_kill() {
        let meta = parse_meta(&["-- @kill_fe_after_step=true".to_string()], &meta_re())
            .expect("parse frontend kill directive");
        assert!(meta.kill_fe_after_step);
        assert!(!meta.restart_fe_after_step);
        let inherited = merge_meta(&meta, &QueryMeta::default());
        assert!(inherited.kill_fe_after_step);
    }

    #[test]
    fn parse_meta_parses_query_lifecycle_fault_directives() {
        let re = meta_re();
        let lines = vec![
            "-- @kill_fe_after_mv_known_committed_before_projector_cas=true".to_string(),
            "-- @restart_be_after_establish_participation_index=1".to_string(),
            format!(
                "-- @cancel_query_after_be_log_contains={} plan_node=0",
                novarocks_failpoint::observation_marker::TASK_SPLIT_ASSIGNMENT_ACCEPTED
            ),
            "-- @terminal_snapshot_conflict_be_index=2".to_string(),
            "-- @kill_query_at_lifecycle_phase=starting".to_string(),
            "-- @kill_be_at_lifecycle_phase=2,terminal-retained".to_string(),
        ];

        let meta = parse_meta(&lines, &re).expect("parse query lifecycle fault directives");

        assert!(meta.kill_fe_after_mv_known_committed_before_projector_cas);
        assert_eq!(meta.restart_be_after_establish_participation_index, Some(1));
        assert_eq!(
            meta.cancel_query_after_be_log_contains.as_deref(),
            Some(
                format!(
                    "{} plan_node=0",
                    novarocks_failpoint::observation_marker::TASK_SPLIT_ASSIGNMENT_ACCEPTED
                )
                .as_str()
            )
        );
        assert_eq!(meta.terminal_snapshot_conflict_be_index, Some(2));
        assert_eq!(
            meta.kill_be_at_lifecycle_phase,
            Some(KillBeAtLifecyclePhaseDirective {
                be_index: 2,
                phase: QueryLifecyclePhase::TerminalRetained,
            })
        );
        assert_eq!(
            meta.kill_query_at_lifecycle_phase,
            Some(QueryLifecyclePhase::Starting)
        );
    }

    #[test]
    fn parse_meta_rejects_invalid_query_lifecycle_fault_number_with_context() {
        let re = meta_re();
        for (directive, expected) in [
            (
                "restart_be_after_establish_participation_index=first",
                "invalid restart_be_after_establish_participation_index: first",
            ),
            (
                "terminal_snapshot_conflict_be_index=first",
                "invalid terminal_snapshot_conflict_be_index: first",
            ),
        ] {
            let error = parse_meta(&[format!("-- @{directive}")], &re)
                .expect_err("invalid lifecycle directive must fail");
            assert!(
                format!("{error:#}").contains(expected),
                "unexpected error for {directive}: {error:#}"
            );
        }

        for directive in [
            "kill_query_at_lifecycle_phase=after-start",
            "kill_be_at_lifecycle_phase=1,after-start",
        ] {
            assert!(
                parse_meta(&[format!("-- @{directive}")], &re).is_err(),
                "invalid lifecycle directive must fail: {directive}"
            );
        }
    }

    #[test]
    fn parse_expect_error_code_meta() {
        let re = meta_re();
        let lines = vec!["-- @expect_error_code=IcebergWriteDescriptorMismatch".to_string()];

        let meta = parse_meta(&lines, &re).expect("parse ok");

        assert_eq!(
            meta.expect_error_code,
            Some("IcebergWriteDescriptorMismatch".to_string())
        );
    }

    #[test]
    fn parse_expect_error_code_rejects_unknown_code() {
        let re = meta_re();
        let lines = vec!["-- @expect_error_code=NotARealCode".to_string()];

        let err = parse_meta(&lines, &re).expect_err("unknown code should fail");

        assert!(
            err.to_string()
                .contains("unknown expect_error_code: NotARealCode"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_sql_error_directives_with_test_only_descriptors() {
        let re = meta_re();
        let lines = vec![
            "-- @expect_sql_code=sql.test.fixture".to_string(),
            "-- @expect_sql_phase=Parse".to_string(),
            "-- @expect_error_at=7:11".to_string(),
            "-- @expect_error_tier=target".to_string(),
        ];

        let meta = parse_meta_with_sql_error_descriptors(
            &lines,
            &re,
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect("test descriptor should be accepted");
        validate_sql_error_expectations(&meta, crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS)
            .expect("complete target assertion should validate");

        assert_eq!(meta.expect_sql_code.as_deref(), Some("sql.test.fixture"));
        assert_eq!(meta.expect_sql_phase, Some(SqlErrorPhase::Parse));
        assert_eq!(
            meta.expect_error_at,
            Some(SqlErrorLocation {
                line: 7,
                column: 11
            })
        );
        assert_eq!(meta.sql_error_tier(), SqlErrorTier::Target);
    }

    #[test]
    fn parse_nova_extension_is_declarative_metadata() {
        let re = meta_re();
        let meta = parse_meta(
            &["-- @nova_extension=iceberg branch and tag DDL".to_string()],
            &re,
        )
        .expect("extension annotation should parse");

        assert_eq!(
            meta.nova_extension.as_deref(),
            Some("iceberg branch and tag DDL")
        );
        assert!(!meta.has_error_expectation());
    }

    #[test]
    fn production_sql_error_manifest_accepts_parser_codes_and_rejects_unknown_codes() {
        let re = meta_re();
        let meta = parse_meta(
            &[
                "-- @expect_sql_code=sql.parse.unsupported_statement".to_string(),
                "-- @expect_sql_phase=Parse".to_string(),
            ],
            &re,
        )
        .expect("generated manifest must expose parser descriptors");
        assert_eq!(meta.expect_sql_phase, Some(SqlErrorPhase::Parse));

        let error = parse_meta(&["-- @expect_sql_code=sql.test.fixture".to_string()], &re)
            .expect_err("unknown production code must fail fast");

        assert!(
            error
                .to_string()
                .contains("unknown expect_sql_code: sql.test.fixture"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn target_tier_requires_code_and_location_after_meta_merge() {
        let incomplete = QueryMeta {
            expect_error_tier: Some(SqlErrorTier::Target),
            ..QueryMeta::default()
        };
        let error = validate_sql_error_expectations(
            &incomplete,
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect_err("target tier without code must fail");
        assert!(error.to_string().contains("requires @expect_sql_code"));

        let missing_location = QueryMeta {
            expect_error_tier: Some(SqlErrorTier::Target),
            expect_sql_code: Some("sql.test.fixture".to_string()),
            ..QueryMeta::default()
        };
        let error = validate_sql_error_expectations(
            &missing_location,
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect_err("target tier without location must fail");
        assert!(error.to_string().contains("requires @expect_error_at"));
    }

    #[test]
    fn execution_target_uses_manifest_phase_without_a_sql_location() {
        let re = meta_re();
        let lines = [
            "-- @expect_error_tier=target".to_string(),
            "-- @expect_sql_code=query.execution.numeric_out_of_range".to_string(),
            "-- @expect_sql_phase=Execution".to_string(),
            "-- @expect_error=ERROR 1690 (22003): [query.execution.numeric_out_of_range]"
                .to_string(),
        ];
        let meta = parse_meta(&lines, &re).expect("execution target has no source location");
        assert_eq!(meta.expect_sql_phase, Some(SqlErrorPhase::Execution));
        assert!(meta.expect_error_at.is_none());
        validate_sql_error_expectations(&meta, production_sql_error_descriptors())
            .expect("merged execution target has no source location");
        let mut located = lines.to_vec();
        located.push("-- @expect_error_at=1:1".to_string());
        let located = parse_meta(&located, &re).expect("metadata is syntactically valid");
        let error = validate_sql_error_expectations(&located, production_sql_error_descriptors())
            .expect_err("execution cannot invent a SQL span");
        assert!(error.to_string().contains("cannot carry @expect_error_at"));

        let mislabeled = QueryMeta {
            expect_error_tier: Some(SqlErrorTier::Target),
            expect_sql_code: Some("sql.test.fixture".to_string()),
            expect_sql_phase: Some(SqlErrorPhase::Execution),
            ..QueryMeta::default()
        };
        let error = validate_sql_error_expectations(
            &mislabeled,
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect_err("declared phase cannot erase the manifest-owned parser location");
        assert!(error.to_string().contains("requires @expect_error_at"));
    }

    #[test]
    fn sql_phase_requires_sql_code() {
        let meta = QueryMeta {
            expect_sql_phase: Some(SqlErrorPhase::Parse),
            ..QueryMeta::default()
        };
        let error = validate_sql_error_expectations(
            &meta,
            crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
        )
        .expect_err("phase must be descriptor-addressable by code");
        assert!(
            error
                .to_string()
                .contains("@expect_sql_phase requires @expect_sql_code")
        );
    }

    #[test]
    fn merge_meta_preserves_sql_error_assertion_fields() {
        let base = QueryMeta {
            expect_sql_code: Some("sql.test.fixture".to_string()),
            expect_sql_phase: Some(SqlErrorPhase::Parse),
            expect_error_at: Some(SqlErrorLocation { line: 3, column: 2 }),
            expect_error_tier: Some(SqlErrorTier::Target),
            ..QueryMeta::default()
        };
        let merged = merge_meta(&base, &QueryMeta::default());

        assert_eq!(merged.expect_sql_code, base.expect_sql_code);
        assert_eq!(merged.expect_sql_phase, base.expect_sql_phase);
        assert_eq!(merged.expect_error_at, base.expect_error_at);
        assert_eq!(merged.expect_error_tier, base.expect_error_tier);
    }

    #[test]
    fn merge_meta_preserves_nova_extension_annotation() {
        let base = QueryMeta {
            nova_extension: Some("native syntax".to_string()),
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta {
            nova_extension: Some("more specific syntax".to_string()),
            ..QueryMeta::default()
        };

        assert_eq!(
            merge_meta(&base, &QueryMeta::default())
                .nova_extension
                .as_deref(),
            Some("native syntax")
        );
        assert_eq!(
            merge_meta(&base, &override_meta).nova_extension.as_deref(),
            Some("more specific syntax")
        );
    }

    #[test]
    fn merge_meta_overrides_expect_error_code_when_present() {
        let base = QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta {
            expect_error_code: Some("ProtocolDecodeError".to_string()),
            ..QueryMeta::default()
        };

        let merged = merge_meta(&base, &override_meta);

        assert_eq!(
            merged.expect_error_code,
            Some("ProtocolDecodeError".to_string())
        );
    }

    #[test]
    fn merge_meta_inherits_expect_error_code_when_override_empty() {
        let base = QueryMeta {
            expect_error_code: Some("CommitUnknown".to_string()),
            ..QueryMeta::default()
        };

        let merged = merge_meta(&base, &QueryMeta::default());

        assert_eq!(merged.expect_error_code, Some("CommitUnknown".to_string()));
    }

    #[test]
    fn parse_meta_collects_imv_equivalence_check() {
        let re = meta_re();
        let lines = vec!["-- @imv_equivalence_check=orders_mv".to_string()];
        let meta = parse_meta(&lines, &re).unwrap();
        assert_eq!(meta.imv_equivalence_check.as_deref(), Some("orders_mv"));
    }

    #[test]
    fn parse_meta_collects_imv_stateless_rebuild_with_default_level() {
        let re = meta_re();
        let lines = vec!["-- @imv_stateless_rebuild=orders_mv".to_string()];
        let meta = parse_meta(&lines, &re).expect("parse");
        let directive = meta.imv_stateless_rebuild.as_ref().expect("directive");
        assert_eq!(directive.mv, "orders_mv");
        assert_eq!(directive.level, ImvStatelessLevel::Package);
    }

    #[test]
    fn parse_meta_collects_imv_stateless_rebuild_with_explicit_level() {
        let re = meta_re();
        let lines = vec!["-- @imv_stateless_rebuild=orders_mv,level=baseline".to_string()];
        let meta = parse_meta(&lines, &re).expect("parse");
        let directive = meta.imv_stateless_rebuild.as_ref().expect("directive");
        assert_eq!(directive.mv, "orders_mv");
        assert_eq!(directive.level, ImvStatelessLevel::Baseline);
    }

    #[test]
    fn parse_meta_collects_imv_stateless_rebuild_with_catalog_and_level() {
        let re = meta_re();
        let lines =
            vec!["-- @imv_stateless_rebuild=orders_mv,catalog=mv_ice_x,level=package".to_string()];
        let meta = parse_meta(&lines, &re).expect("parse");
        let d = meta.imv_stateless_rebuild.as_ref().expect("directive");
        assert_eq!(d.mv, "orders_mv");
        assert_eq!(d.level, ImvStatelessLevel::Package);
        assert_eq!(d.catalog.as_deref(), Some("mv_ice_x"));
    }

    #[test]
    fn parse_meta_collects_keyed_document_graph_expectations() {
        let lines=vec!["-- @mv_rest_document_graph=ns.mv,publications=2,slot-changes=4,logical-rows=1,total-records=2,delete-files-min=1".to_string()];
        let meta = parse_meta(&lines, &meta_re()).unwrap();
        let directive = meta.mv_rest_document_graph.as_deref().unwrap();
        let graph = crate::mv_rest_document_graph::parse_expectation(directive).unwrap();
        assert_eq!(graph.publications, 2);
        assert_eq!(graph.slot_changes, 4);
    }

    #[test]
    fn parse_meta_collects_mv_resume_management() {
        let re = meta_re();
        let lines = vec![
            "-- @mv_resume_management=orders_mv,catalog=ice_rest,database=analytics".to_string(),
        ];
        let meta = parse_meta(&lines, &re).expect("parse");
        let directive = meta.mv_resume_management.as_ref().expect("directive");

        assert_eq!(directive.mv, "orders_mv");
        assert_eq!(directive.catalog, "ice_rest");
        assert_eq!(directive.database, "analytics");
    }

    #[test]
    fn mv_resume_management_requires_an_exact_target() {
        let re = meta_re();
        for raw in [
            "-- @mv_resume_management=orders_mv",
            "-- @mv_resume_management=orders_mv,catalog=ice_rest",
            "-- @mv_resume_management=orders_mv,database=analytics",
        ] {
            let error = parse_meta(&[raw.to_string()], &re)
                .expect_err("a defaulted catalog or database could resume another target");
            assert!(
                error.to_string().contains("@mv_resume_management"),
                "{raw}: {error}"
            );
        }

        let error = parse_meta(
            &["-- @mv_resume_management=mv,catalog=c,database=d,level=full".to_string()],
            &re,
        )
        .expect_err("an unread part means the author stated something with no effect");
        assert!(error.to_string().contains("level=full"), "{error}");
    }

    #[test]
    fn parse_meta_collects_imv_accelerator_wipe_restart() {
        let re = meta_re();
        let lines = vec!["-- @imv_accelerator_wipe_restart=orders_mv,catalog=mv_ice_x".to_string()];
        let meta = parse_meta(&lines, &re).expect("parse");
        let d = meta
            .imv_accelerator_wipe_restart
            .as_ref()
            .expect("directive");
        assert_eq!(d.mv, "orders_mv");
        assert_eq!(d.catalog.as_deref(), Some("mv_ice_x"));
    }

    #[test]
    fn parse_meta_reports_invalid_fault_number_with_context() {
        let re = meta_re();
        let lines = vec!["-- @restart_be_delay_ms=soon".to_string()];

        let err = parse_meta(&lines, &re).expect_err("invalid number should fail");

        assert!(
            format!("{err:#}").contains("invalid restart_be_delay_ms: soon"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn merge_meta_inherits_fault_directives_from_base() {
        let base = QueryMeta {
            kill_be_index: Some(1),
            heartbeat_delay_ms: Some(250),
            restart_be_delay_ms: Some(500),
            ..QueryMeta::default()
        };
        let merged = merge_meta(&base, &QueryMeta::default());

        assert_eq!(merged.kill_be_index, Some(1));
        assert_eq!(merged.heartbeat_delay_ms, Some(250));
        assert_eq!(merged.restart_be_delay_ms, Some(500));
    }

    #[test]
    fn merge_meta_overrides_fault_directives_when_present() {
        let base = QueryMeta {
            kill_be_index: Some(1),
            heartbeat_delay_ms: Some(250),
            restart_be_delay_ms: Some(500),
            ..QueryMeta::default()
        };
        let override_meta = QueryMeta {
            kill_be_index: Some(3),
            heartbeat_delay_ms: Some(750),
            restart_be_delay_ms: Some(1000),
            ..QueryMeta::default()
        };
        let merged = merge_meta(&base, &override_meta);

        assert_eq!(merged.kill_be_index, Some(3));
        assert_eq!(merged.heartbeat_delay_ms, Some(750));
        assert_eq!(merged.restart_be_delay_ms, Some(1000));
    }

    #[test]
    fn merge_meta_inherits_and_overrides_query_lifecycle_fault_directives() {
        let base = QueryMeta {
            kill_fe_after_mv_known_committed_before_projector_cas: true,
            restart_be_after_establish_participation_index: Some(0),
            cancel_query_after_be_log_contains: Some("reader-open".to_string()),
            terminal_snapshot_conflict_be_index: Some(1),
            kill_query_at_lifecycle_phase: Some(QueryLifecyclePhase::Staging),
            ..QueryMeta::default()
        };
        let inherited = merge_meta(&base, &QueryMeta::default());
        assert!(inherited.kill_fe_after_mv_known_committed_before_projector_cas);
        assert_eq!(
            inherited.restart_be_after_establish_participation_index,
            Some(0)
        );
        assert_eq!(
            inherited.cancel_query_after_be_log_contains.as_deref(),
            Some("reader-open")
        );
        assert_eq!(inherited.terminal_snapshot_conflict_be_index, Some(1));
        assert_eq!(
            inherited.kill_query_at_lifecycle_phase,
            Some(QueryLifecyclePhase::Staging)
        );

        let override_meta = QueryMeta {
            restart_be_after_establish_participation_index: Some(2),
            cancel_query_after_be_log_contains: Some("metadata-open".to_string()),
            terminal_snapshot_conflict_be_index: Some(0),
            kill_query_at_lifecycle_phase: Some(QueryLifecyclePhase::Running),
            ..QueryMeta::default()
        };
        let overridden = merge_meta(&base, &override_meta);
        assert!(overridden.kill_fe_after_mv_known_committed_before_projector_cas);
        assert_eq!(
            overridden.restart_be_after_establish_participation_index,
            Some(2)
        );
        assert_eq!(
            overridden.cancel_query_after_be_log_contains.as_deref(),
            Some("metadata-open")
        );
        assert_eq!(overridden.terminal_snapshot_conflict_be_index, Some(0));
        assert_eq!(
            overridden.kill_query_at_lifecycle_phase,
            Some(QueryLifecyclePhase::Running)
        );
    }

    #[test]
    fn be_log_directive_parser_collects_log_directives() {
        let re = meta_re();
        let lines = vec![
            format!(
                "-- @be_log_contains={}",
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
            ),
            format!(
                "-- @be_log_not_contains={}",
                novarocks_failpoint::observation_marker::CONNECTOR_WRITER_OPENED
            ),
            format!(
                "-- @be_log_count_at_least={},2",
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
            ),
            format!(
                "-- @be_log_be_count_at_least={},2",
                novarocks_failpoint::observation_marker::EXCHANGE_SNAPSHOT
            ),
        ];

        let meta = parse_meta(&lines, &re).expect("parse BE log directives");

        assert_eq!(
            meta.be_log_contains,
            vec![novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED.to_string()]
        );
        assert_eq!(
            meta.be_log_not_contains,
            vec![novarocks_failpoint::observation_marker::CONNECTOR_WRITER_OPENED.to_string()]
        );
        assert_eq!(
            meta.be_log_count_at_least,
            vec![(
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED.to_string(),
                2
            )]
        );
        assert_eq!(
            meta.be_log_be_count_at_least,
            vec![(
                novarocks_failpoint::observation_marker::EXCHANGE_SNAPSHOT.to_string(),
                2
            )]
        );
    }

    #[test]
    fn be_log_directive_parser_rejects_invalid_log_count() {
        let re = meta_re();
        let lines = vec![format!(
            "-- @be_log_count_at_least={},zero",
            novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
        )];

        let error = parse_meta(&lines, &re).expect_err("invalid count must fail");

        assert!(
            format!("{error:#}").contains("invalid @be_log_count_at_least count: zero"),
            "unexpected error: {error:#}"
        );
    }

    // These tests protect the parser-to-observation contract, including the
    // distinct argument order of count and targeted-process directives.
    #[test]
    fn log_directives_reject_unregistered_markers_and_fields() {
        let re = meta_re();
        for (directive, prefix, suffix) in [
            ("be_log_contains", "", ""),
            ("be_log_not_contains", "", ""),
            ("be_log_count_at_least", "", ",1"),
            ("be_log_be_count_at_least", "", ",1"),
            ("cancel_query_after_be_log_contains", "", ""),
            ("kill_fe_after_be_log_contains", "", ""),
            ("kill_be_after_be_log_contains", "1,", ""),
        ] {
            for (pattern, expected) in [
                ("NOVAROCKS_NO_SUCH_MARKER", "unregistered marker"),
                (
                    format!(
                        "{}typo",
                        novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
                    )
                    .as_str(),
                    "unregistered marker",
                ),
                (
                    format!(
                        "{} 123=1",
                        novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
                    )
                    .as_str(),
                    "unregistered field",
                ),
                (
                    format!(
                        "{} unknown-task=1",
                        novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
                    )
                    .as_str(),
                    "unregistered field",
                ),
                (
                    format!(
                        "{} no_such_field=1",
                        novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
                    )
                    .as_str(),
                    "unregistered field",
                ),
            ] {
                let error =
                    parse_meta(&[format!("-- @{directive}={prefix}{pattern}{suffix}")], &re)
                        .expect_err("unknown observation vocabulary must fail before execution");
                let error = format!("{error:#}");
                assert!(
                    error.contains(expected) && error.contains(directive),
                    "{error}"
                );
            }
            let error = parse_meta(&[format!("-- @{directive}=")], &re)
                .expect_err("empty observation directives must not disappear");
            assert!(format!("{error:#}").contains(directive));
        }
    }

    #[test]
    fn log_patterns_preserve_registered_empty_and_partial_field_values() {
        use novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED;
        for pattern in [
            format!("{TASK_CREATE_APPLIED} task="),
            format!("{TASK_CREATE_APPLIED} task=1"),
        ] {
            assert_eq!(
                parse_observation_marker(&pattern).unwrap().name,
                TASK_CREATE_APPLIED
            );
        }
    }

    #[test]
    fn targeted_log_trigger_parses_backend_before_registered_pattern() {
        let re = meta_re();
        let meta = parse_meta(
            &[format!(
                "-- @kill_be_after_be_log_contains=1,{}",
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
            )],
            &re,
        )
        .expect("registered pattern follows backend index");
        let trigger = meta.kill_be_after_be_log_contains.unwrap();
        assert_eq!(trigger.be_index, 1);
        assert_eq!(
            trigger.pattern,
            novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
        );
    }

    #[test]
    fn expected_error_parser_preserves_be_log_directives_for_post_error_checks() {
        let re = meta_re();
        let lines = vec![
            "-- @expect_error=planned rejection".to_string(),
            format!(
                "-- @be_log_contains={}",
                novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED
            ),
        ];

        let meta = parse_meta(&lines, &re).expect("parse expected error with BE log directives");

        assert_eq!(meta.expect_error.as_deref(), Some("planned rejection"));
        assert!(meta.has_be_log_directives());
        assert_eq!(
            meta.be_log_contains,
            vec![novarocks_failpoint::observation_marker::TASK_CREATE_APPLIED.to_string()]
        );
    }

    #[test]
    fn rfo_8r2_fault_and_structured_assertions_parse_without_log_text_contracts() {
        let re = meta_re();
        let lines = vec![
            "-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,2".to_string(),
            "-- @expect_runtime_filter_available=available".to_string(),
        ];

        let meta = parse_meta(&lines, &re).expect("parse RFO-8R2 directives");
        assert_eq!(
            meta.query_lifecycle_fault,
            Some(QueryLifecycleFaultDirective {
                kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                be_index: 2,
            })
        );
        assert_eq!(
            meta.query_lifecycle_faults,
            vec![QueryLifecycleFaultDirective {
                kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                be_index: 2,
            }]
        );
        let assertion = meta
            .query_lifecycle_structured_assertion
            .expect("structured assertion");
        assert_eq!(
            assertion.runtime_filter_availability,
            Some(RuntimeFilterAvailabilityExpectation::Available)
        );
    }

    #[test]
    fn parse_meta_replay_barrier_is_explicit_and_rejects_repeated_or_malformed_input() {
        let re = Regex::new(r"^--\s*@([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*(.*)$").unwrap();
        let meta = parse_meta(&["-- @task_update_replay_barrier=true".into()], &re).unwrap();
        assert_eq!(meta.task_update_replay_barrier, Some(true));
        assert!(parse_meta(&["-- @task_update_replay_barrier=maybe".into()], &re).is_err());
        assert!(
            parse_meta(
                &[
                    "-- @task_update_replay_barrier=true".into(),
                    "-- @task_update_replay_barrier=true".into()
                ],
                &re
            )
            .is_err()
        );
    }

    #[test]
    fn parse_meta_allows_task_update_terminal_ack_drop() {
        let re = meta_re();
        let meta = parse_meta(
            &["-- @query_lifecycle_fault=task-update-terminal-ack-drop,1".to_string()],
            &re,
        )
        .expect("parse task update terminal acknowledgement fault");

        assert_eq!(
            meta.query_lifecycle_faults,
            vec![QueryLifecycleFaultDirective {
                kind: QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                be_index: 1,
            }]
        );
    }

    #[test]
    fn runtime_filter_terminal_directives_use_closed_typed_categories() {
        let re = meta_re();
        let lines = vec![
            "-- @expect_runtime_filter_available=available".to_string(),
            "-- @expect_runtime_filter_detail=completed-channel".to_string(),
            "-- @expect_runtime_filter_detail=accepted-producer".to_string(),
            "-- @expect_runtime_filter_detail=delivered-consumer".to_string(),
            "-- @expect_runtime_filter_total_at_least=transport_acked_count,1".to_string(),
            "-- @expect_runtime_filter_total_at_least=consumer_input_rows,20".to_string(),
        ];

        let meta = parse_meta(&lines, &re).expect("parse typed runtime-filter directives");
        let assertion = meta
            .query_lifecycle_structured_assertion
            .expect("structured runtime-filter assertion");
        assert_eq!(
            assertion.runtime_filter_availability,
            Some(RuntimeFilterAvailabilityExpectation::Available)
        );
        assert_eq!(
            assertion.runtime_filter_details,
            vec![
                RuntimeFilterDetailExpectation::CompletedChannel,
                RuntimeFilterDetailExpectation::AcceptedProducer,
                RuntimeFilterDetailExpectation::DeliveredConsumer,
            ]
        );
        assert_eq!(
            assertion.runtime_filter_totals_at_least,
            vec![
                RuntimeFilterTotalAtLeastExpectation {
                    metric: RuntimeFilterTotalMetric::TransportAckedCount,
                    value: 1,
                },
                RuntimeFilterTotalAtLeastExpectation {
                    metric: RuntimeFilterTotalMetric::ConsumerInputRows,
                    value: 20,
                },
            ]
        );

        for line in [
            "-- @expect_runtime_filter_available=partial",
            "-- @expect_runtime_filter_detail=json.path",
            "-- @expect_runtime_filter_total_at_least=raw_json,1",
            "-- @expect_runtime_filter_total_at_least=consumer_input_rows,0",
        ] {
            assert!(
                parse_meta(&[line.to_string()], &re).is_err(),
                "invalid typed runtime-filter directive must fail: {line}"
            );
        }
    }

    #[test]
    fn parse_meta_accumulates_rfo_8r2_fault_directives() {
        let re = meta_re();
        let lines = vec![
            "-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,2".to_string(),
            "-- @query_lifecycle_fault=task-update-terminal-ack-drop,2".to_string(),
        ];

        let meta = parse_meta(&lines, &re).expect("parse multiple RFO-8R2 directives");

        assert_eq!(
            meta.query_lifecycle_fault,
            Some(QueryLifecycleFaultDirective {
                kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                be_index: 2,
            })
        );
        assert_eq!(
            meta.query_lifecycle_faults,
            vec![
                QueryLifecycleFaultDirective {
                    kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                    be_index: 2,
                },
                QueryLifecycleFaultDirective {
                    kind: QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                    be_index: 2,
                },
            ]
        );
    }

    #[test]
    fn parse_meta_rejects_be_kill_before_terminal_retention() {
        let re = meta_re();
        let error = parse_meta(
            &["-- @kill_be_at_lifecycle_phase=1,running".to_string()],
            &re,
        )
        .expect_err("BE kill must wait for immutable terminal evidence");

        assert!(
            format!("{error:#}").contains("expected terminal-retained"),
            "unexpected error: {error:#}"
        );
    }

    /// The defect this catches: an unrecognised directive used to be ignored,
    /// so a case could read as though it armed a fault or checked evidence
    /// while the runner did neither -- and then pass on whatever the engine
    /// happened to do. Every failure this suite exists to catch has that
    /// shape, and a typo or a directive retired out from under a case was
    /// enough to reach it.
    #[test]
    fn an_unknown_directive_is_refused_rather_than_ignored() {
        let re = meta_re();
        let error = parse_meta(&["-- @not_a_directive=1".to_string()], &re)
            .expect_err("an unimplemented directive asserts nothing");
        let message = format!("{error:#}");
        assert!(
            message.contains("unknown directive @not_a_directive"),
            "the refusal has to name the directive, got: {message}"
        );

        // A directive parsed here and consumed elsewhere is still known.
        parse_meta(&["-- @sequential=true".to_string()], &re)
            .expect("a directive handled at case level is not unknown");
    }

    #[test]
    fn rfo_8r2_fault_parser_rejects_unknown_arm() {
        let re = meta_re();
        let error = parse_meta(
            &["-- @query_lifecycle_fault=unknown-arm,0".to_string()],
            &re,
        )
        .expect_err("unknown arm must fail");
        assert!(
            format!("{error:#}").contains("invalid query_lifecycle_fault kind"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn query_stats_contract_metadata_is_strict_and_duplicates_fail_closed() {
        let regex = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let json = r#"{"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}"#;
        let line = format!("-- @query_stats_contract={json}");
        let parsed = parse_meta(std::slice::from_ref(&line), &regex).unwrap();
        assert!(parsed.query_stats_contract.is_some());
        assert!(parse_meta(&[line.clone(), line], &regex).is_err());
        assert!(parse_meta(&["-- @query_stats_contract={}".to_string()], &regex).is_err());
        let merged = merge_meta(&parsed, &QueryMeta::default());
        assert!(merged.query_stats_contract.is_some());
    }
    #[test]
    fn query_stats_contract_suffix_expands_in_real_file_loader_and_is_case_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let json = r#"{"tables":[{"table_suffix":".${case_db}.build","rows":10,"confidence":"Exact","source":"IcebergManifest"}],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}"#;
        let raw = format!(
            "-- @query_stats_contract={json}\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT * FROM ice.${{case_db}}.build;\n"
        );
        let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
        let variables = crate::fixture_context::test_variables(&["left", "right"]);
        let left_path = dir.path().join("left.sql");
        let right_path = dir.path().join("right.sql");
        fs::write(&left_path, &raw).unwrap();
        fs::write(&right_path, &raw).unwrap();
        let left = load_sql_case_from_file(&left_path, &meta_re(), &marker, &variables)
            .unwrap()
            .unwrap();
        let right = load_sql_case_from_file(&right_path, &meta_re(), &marker, &variables)
            .unwrap()
            .unwrap();
        let left_db = case_placeholder_variables(&variables, "left").unwrap()["case_db"].clone();
        let right_db = case_placeholder_variables(&variables, "right").unwrap()["case_db"].clone();
        assert_ne!(left_db, right_db);
        assert!(left.steps[0].sql.contains(&format!("ice.{left_db}.build")));
        assert!(!left.steps[0].sql.contains("${"));
        let response = format!(
            "TABLE STATS ref=42 table=ice.{left_db}.build rows=10 confidence=Exact source=IcebergManifest\n19:HASH JOIN (BROADCAST, INNER, eq: []) bcast_verdict=feasible bcast[verdict=feasible, forced=false, build_bytes=80, hash_table_bytes={}, backends=3, fanout_bytes=480, per_node_budget_bytes=268435456, risk_multiplier=2]",
            80.0 / 0.75 + 10.0 * 16.0
        );
        left.steps[0]
            .meta
            .query_stats_contract
            .as_ref()
            .unwrap()
            .verify(&left.steps[0].sql, &response)
            .unwrap();
        assert!(
            right.steps[0]
                .meta
                .query_stats_contract
                .as_ref()
                .unwrap()
                .verify(&right.steps[0].sql, &response)
                .is_err()
        );
        fs::write(&left_path, raw.replace("${case_db}", "${absent}")).unwrap();
        assert!(load_sql_case_from_file(&left_path, &meta_re(), &marker, &variables).is_err());
    }

    fn query_stats_loader_json() -> &'static str {
        r#"{"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}"#
    }

    fn load_query_stats_test_case(raw: &str) -> Result<SqlCase> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("contract.sql");
        fs::write(&path, raw)?;
        let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
        load_sql_case_from_file(
            &path,
            &meta_re(),
            &marker,
            &crate::fixture_context::test_variables(&[path.file_stem().unwrap().to_str().unwrap()]),
        )?
        .context("test must contain a SQL case")
    }

    #[test]
    fn query_stats_loader_rejects_expected_error_bypass_before_execution() {
        let json = query_stats_loader_json();
        for error in [
            "expect_error=missing_function",
            "expect_error_code=IcebergWriteDescriptorMismatch",
            "expect_sql_code=sql.parse.unsupported_statement",
        ] {
            let raw = format!(
                "-- @query_stats_contract={json}\n-- @{error}\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT missing_function();\n"
            );
            let failure = load_query_stats_test_case(&raw).unwrap_err();
            assert!(
                format!("{failure:#}").contains("cannot be combined with error expectations"),
                "{failure:#}"
            );
        }
    }

    #[test]
    fn query_stats_loader_rejects_side_effects_and_non_costs_ast() {
        let json = query_stats_loader_json();
        for sql in [
            "CREATE TABLE forbidden (a INT)",
            "INSERT INTO forbidden VALUES (1)",
            "DROP TABLE forbidden",
            "SELECT 1",
            "EXPLAIN WITH SESSION novarocks_explain_detail='VERBOSE' SELECT 1",
            "EXPLAIN (TYPE LOGICAL) SELECT 1",
        ] {
            let raw = format!("-- @query_stats_contract={json}\n{sql};\n");
            let failure = load_query_stats_test_case(&raw).unwrap_err();
            assert!(
                format!("{failure:#}").contains("invalid @query_stats_contract SQL"),
                "{sql}: {failure:#}"
            );
        }
        // Markers keep both statements in one step: a valid first statement
        // cannot authorize the following side effect.
        let raw = format!(
            "-- @query_stats_contract={json}\n-- query 1\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1;\nINSERT INTO forbidden VALUES (1);\n-- query 2\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 2;\n"
        );
        assert!(load_query_stats_test_case(&raw).is_err());
    }

    #[test]
    fn query_stats_loader_validates_final_inherited_and_overridden_step() {
        let json = query_stats_loader_json();
        for override_meta in [String::new(), format!("-- @query_stats_contract={json}\n")] {
            let raw = format!(
                "-- @query_stats_contract={json}\n-- query 1\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1;\n-- query 2\n{override_meta}INSERT INTO forbidden VALUES (1);\n"
            );
            let failure = load_query_stats_test_case(&raw).unwrap_err();
            assert!(format!("{failure:#}").contains("contract-2"), "{failure:#}");
            assert!(format!("{failure:#}").contains("invalid @query_stats_contract SQL"));
        }
        let raw = format!(
            "-- @query_stats_contract={json}\n-- query 1\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1;\n-- query 2\n-- @query_stats_contract={json}\n-- @skip_result_check=true\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 2;\n"
        );
        let case = load_query_stats_test_case(&raw).unwrap();
        assert_eq!(case.steps.len(), 2);
        assert!(
            case.steps
                .iter()
                .all(|step| step.meta.query_stats_contract.is_some())
        );
        assert!(case.steps[1].meta.skip_result_check);
    }

    #[test]
    fn query_stats_loader_accepts_all_five_broadcast_fixture_controls() {
        let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../correctness/optimizer/sql");
        let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
        for (name, steps, contract_query) in [
            ("broadcast_risk_fallback_large_build_rejected_dist", 6, 6),
            ("broadcast_risk_zero_stats_dist", 6, 6),
            ("broadcast_risk_narrow_build_medium_rows_kept_dist", 10, 10),
            ("broadcast_risk_small_build_kept_dist", 11, 11),
            ("broadcast_risk_wide_build_uncertain_rejected_dist", 11, 11),
        ] {
            let case = load_sql_case_from_file(
                &suite.join(format!("{name}.sql")),
                &meta_re(),
                &marker,
                &crate::fixture_context::test_variables(&[name]),
            )
            .unwrap()
            .unwrap();
            assert_eq!(case.steps.len(), steps, "{name}");
            assert_eq!(
                case.steps
                    .iter()
                    .filter(|step| step.meta.query_stats_contract.is_some())
                    .count(),
                1,
                "{name}"
            );
            assert!(
                case.steps
                    .iter()
                    .any(|step| step.query_number == contract_query
                        && step.meta.query_stats_contract.is_some()),
                "{name}"
            );
        }
    }

    fn load_result_rows_test_case(raw: &str) -> Result<SqlCase> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("result_rows.sql");
        fs::write(&path, raw)?;
        let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
        let mut variables = crate::fixture_context::test_variables(&["result_rows"]);
        variables.insert("suite_uuid0".into(), "abc123".into());
        load_sql_case_from_file(&path, &meta_re(), &marker, &variables)?
            .context("test must contain a SQL case")
    }

    #[test]
    fn result_rows_assertion_binds_expanded_cells_to_each_step() {
        let case = load_result_rows_test_case(
            "-- query 1\n\
             -- @result_rows_where=table = jobs_${suite_uuid0}\n\
             -- @result_rows_where=catalog=cat\n\
             -- @result_rows_count=1\n\
             -- @result_rows_expect=state=SUCCEEDED\n\
             SELECT table_name, catalog_name, state FROM metadata_fixture;\n\
             -- query 2\n\
             SELECT 1;\n",
        )
        .unwrap();
        let meta = &case.steps[0].meta;
        assert_eq!(
            meta.result_rows_where,
            vec![
                ("table".to_string(), "jobs_abc123".to_string()),
                ("catalog".to_string(), "cat".to_string()),
            ]
        );
        assert_eq!(meta.result_rows_count, Some(1));
        assert_eq!(
            meta.result_rows_expect,
            vec![("state".to_string(), "SUCCEEDED".to_string())]
        );
        let unrelated = &case.steps[1].meta;
        assert!(unrelated.result_rows_where.is_empty());
        assert_eq!(unrelated.result_rows_count, None);
    }

    #[test]
    fn result_rows_assertion_rejects_selectors_that_could_match_foreign_or_no_rows() {
        for (directives, expected) in [
            (
                "-- @result_rows_where=table=t\n-- @result_rows_expect=state=SUCCEEDED\n",
                "requires @result_rows_count",
            ),
            (
                "-- @result_rows_count=1\n-- @result_rows_expect=state=SUCCEEDED\n",
                "require @result_rows_where",
            ),
            (
                "-- @result_rows_where=table=t\n-- @result_rows_count=0\n-- @result_rows_expect=state=SUCCEEDED\n",
                "cannot hold over @result_rows_count=0",
            ),
            (
                "-- @result_rows_where=table=t\n-- @result_rows_where=table=u\n-- @result_rows_count=1\n",
                "names column \"table\" more than once",
            ),
            (
                "-- @result_rows_where=table\n-- @result_rows_count=1\n",
                "expects <column>=<value>",
            ),
            (
                "-- @result_rows_where==t\n-- @result_rows_count=1\n",
                "empty column name",
            ),
            (
                "-- @result_rows_where=table=t\n-- @result_rows_count=1\n-- @result_rows_count=1\n",
                "duplicate @result_rows_count",
            ),
        ] {
            let failure = load_result_rows_test_case(&format!(
                "{directives}SELECT table_name, catalog_name, state FROM metadata_fixture;\n"
            ))
            .unwrap_err();
            assert!(format!("{failure:#}").contains(expected), "{failure:#}");
        }
    }
    #[test]
    fn reserved_test_capability_tags_are_explicit_and_inherited() {
        let regex = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let parsed = parse_meta(
            &["-- @tags=test-capability:mv-document-observation".into()],
            &regex,
        )
        .unwrap();
        assert_eq!(parsed.tags, [MV_DOCUMENT_OBSERVATION_TAG]);
        assert!(parsed.imv_accelerator_wipe_restart.is_none());
        let unknown =
            parse_meta(&["-- @tags=test-capability:future-observer".into()], &regex).unwrap_err();
        assert!(
            unknown
                .to_string()
                .contains("unknown reserved test capability")
        );
        let merged = merge_meta(&parsed, &QueryMeta::default());
        assert_eq!(merged.tags, parsed.tags);
        assert!(merged.imv_accelerator_wipe_restart.is_none());
    }
    #[test]
    fn reserved_test_capability_tags_reject_ordinary_values() {
        for values in [
            "regression",
            "test-capability:mv-document-observation,package",
        ] {
            let error = parse_meta(&[format!("-- @tags={values}")], &meta_re()).unwrap_err();
            assert!(error.to_string().contains("suite.toml"), "{error:#}");
        }
        let error = parse_meta(&["-- @tags=".into()], &meta_re()).unwrap_err();
        assert!(error.to_string().contains("requires a test-capability tag"));
    }
    #[test]
    fn execution_observation_attempts_parse_and_inherit_explicit_finite_slots() {
        let re = meta_re();
        let base = parse_meta(&["-- @native_observation_attempts=1, 2".into()], &re).unwrap();
        assert_eq!(base.execution_observation_attempts, Some(vec![1, 2]));
        let default = QueryMeta::default();
        assert_eq!(
            merge_meta(&base, &default).execution_observation_attempts,
            Some(vec![1, 2])
        );
        let replacement = parse_meta(&["-- @native_observation_attempts=2,4".into()], &re).unwrap();
        assert_eq!(
            merge_meta(&base, &replacement).execution_observation_attempts,
            Some(vec![2, 4])
        );
        assert!(
            parse_meta(&[], &re)
                .unwrap()
                .execution_observation_attempts
                .is_none()
        );
    }

    #[test]
    fn execution_observation_attempts_reject_malformed_or_repeated_declarations() {
        let re = meta_re();
        for value in [
            "",
            " ",
            "0",
            "1,0",
            "1,1",
            "1,",
            ",1",
            "1,,2",
            "-1",
            "one",
            "18446744073709551616",
        ] {
            let error =
                parse_meta(&[format!("-- @native_observation_attempts={value}")], &re).unwrap_err();
            assert!(
                error.to_string().contains("native_observation_attempts"),
                "{value:?}: {error:#}"
            );
        }
        assert!(
            parse_meta(
                &[
                    "-- @native_observation_attempts=1".into(),
                    "-- @native_observation_attempts=2".into()
                ],
                &re
            )
            .is_err()
        );
    }
}

#[cfg(test)]
#[path = "parser_corpus_tests.rs"]
mod corpus_tests;
