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

use crate::execution_plan::Engine;
use crate::parser::CaseSourceDefinition;
use crate::preconfigured_catalogs::CatalogPurpose;
use crate::suite_manifest::{
    CaseInputRecipe, EnvInput, HeavyDeclaration, PreparedDatasetRequirement,
};
use anyhow::{Result, ensure};
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub(crate) const DEFAULT_QUERY_TIMEOUT_SECS: u64 = 120;
const MYSQL_VERSIONS: &[u8] = &[8, 9];

/// Inherit the permitted engines and their reason as one condition.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct EngineScope {
    engines: Vec<Engine>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

impl EngineScope {
    pub(crate) fn validate(&self) -> Result<()> {
        match self.engines.as_slice() {
            [_] => ensure!(
                self.reason.as_deref().is_some_and(|s| !s.trim().is_empty()),
                "a single engine_scope engine requires a nonempty reason"
            ),
            [a, b] if a != b => ensure!(
                self.reason.is_none(),
                "engine_scope reason only applies to a single engine"
            ),
            _ => anyhow::bail!("engine_scope requires distinct, nonempty engines"),
        }
        Ok(())
    }

    pub(crate) fn paused_reason(&self, cli: &crate::Cli) -> Option<&str> {
        // An unqualified recording can use both owners. Never silently redirect
        // such a recording to the only engine a case currently supports.
        let engine = match cli.mode {
            crate::Mode::Verify => Some(cli.engine.unwrap_or(Engine::NovaRocks)),
            crate::Mode::Record => cli.engine,
            crate::Mode::Diff => None,
        };
        if self.engines.len() == 1 && engine != self.engines.first().copied() {
            self.reason.as_deref()
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CaseConditions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub real_backends: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner_cross_process: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalogs: Option<Vec<CatalogPurpose>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) engine_scope: Option<EngineScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mysql_versions: Option<Vec<u8>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mysql_version_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rest_isolation: Option<RestIsolation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepared_dataset: Option<PreparedDatasetRequirement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub case_input: Option<CaseInputRecipe>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hive_prepared_input: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) hive_iceberg: Option<crate::hive_input::Mixed>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spark: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_inputs: Option<Vec<ReferenceInput>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_inputs: Option<Vec<EnvInput>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explicit_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heavy: Option<HeavyDeclaration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequential_reason: Option<SequentialReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_timeout_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_db: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_case_db: Option<bool>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum RestIsolation {
    Mv,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "kebab-case")]
pub enum SequentialReason {
    Derived,
    Cluster { detail: String },
    None,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub(crate) enum ConditionSource {
    Manifest {
        path: String,
        key: String,
    },
    Step {
        path: String,
        query: usize,
        line: usize,
        fact: &'static str,
    },
    RunnerDefault {
        rule: &'static str,
    },
    LegacyTag {
        path: String,
        line: usize,
    },
}

// Design: ADR-0306 (docs/adr/ADR-0306-resolve-sql-execution-conditions-per-case.md)
#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct CaseRequirements {
    #[serde(flatten)]
    pub conditions: CaseConditions,
    pub exclusive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_backends: Option<usize>,
    pub fault_profile: bool,
    pub publication_proxy: bool,
    pub mv_hook: bool,
    pub orphan_fixture: bool,
    pub sources: BTreeMap<&'static str, Vec<ConditionSource>>,
}

impl CaseConditions {
    pub(crate) fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub(crate) fn resolve(
        &self,
        case: Option<&Self>,
        manifest_path: &Path,
        stem: &str,
    ) -> CaseRequirements {
        let mut resolved = CaseRequirements::default();
        let path = manifest_path.display().to_string();
        macro_rules! inherit {
            ($($field:ident),+ $(,)?) => {
                $(
                    let name = stringify!($field);
                    let (value, key) = match case.and_then(|case| case.$field.as_ref()) {
                        Some(value) => (Some(value), format!("case_conditions.{stem}.{name}")),
                        None => (self.$field.as_ref(), format!("conditions.{name}")),
                    };
                    if let Some(value) = value {
                        resolved.conditions.$field = Some(value.clone());
                        resolved.sources.insert(name, vec![ConditionSource::Manifest {
                            path: path.clone(),
                            key,
                        }]);
                    }
                )+
            };
        }
        inherit!(
            real_backends,
            runner_cross_process,
            catalogs,
            engine_scope,
            mysql_versions,
            mysql_version_reason,
            rest_isolation,
            prepared_dataset,
            case_input,
            hive_prepared_input,
            hive_iceberg,
            spark,
            reference_inputs,
            env_inputs,
            explicit_only,
            heavy,
            sequential_reason,
            query_timeout_secs,
            default_catalog,
            default_db,
            auto_case_db,
        );
        if case.is_some_and(|case| case.explicit_only == Some(false) && case.heavy.is_none()) {
            resolved.conditions.heavy = None;
            resolved.sources.remove("heavy");
        }
        resolved
    }
}

impl CaseRequirements {
    pub(crate) fn explicit_only(&self) -> bool {
        self.conditions.explicit_only == Some(true)
    }

    pub(crate) fn catalogs(&self) -> &[CatalogPurpose] {
        self.conditions.catalogs.as_deref().unwrap_or_default()
    }

    pub(crate) fn requires_mysql(&self) -> bool {
        self.catalogs().iter().any(|purpose| purpose.is_mysql())
    }

    pub(crate) fn requires_rest(&self) -> bool {
        let c = &self.conditions;
        // Existing cases, including those without preconfigured catalogs, use
        // the shared REST environment unless they request an isolated one.
        (self.catalogs().is_empty() && c.hive_prepared_input != Some(true))
            || self
                .catalogs()
                .iter()
                .any(|purpose| !purpose.is_mysql() && *purpose != CatalogPurpose::Paimon)
            || c.rest_isolation.is_some()
            || c.prepared_dataset.is_some()
            || c.case_input.is_some()
            || c.spark == Some(true)
            || self.publication_proxy
            || self.mv_hook
            || self.orphan_fixture
    }

    pub(crate) fn mysql_versions(&self) -> &[u8] {
        if self.requires_mysql() {
            self.conditions
                .mysql_versions
                .as_deref()
                .unwrap_or(MYSQL_VERSIONS)
        } else {
            &[]
        }
    }

    pub(crate) fn validate_declarations(&self) -> Result<()> {
        let c = &self.conditions;
        ensure!(c.real_backends != Some(0), "real_backends must be positive");
        ensure!(
            c.query_timeout_secs != Some(0),
            "query_timeout_secs must be positive"
        );
        ensure!(
            c.real_backends.is_none() || c.runner_cross_process != Some(false),
            "real_backends requires runner_cross_process"
        );
        ensure!(
            c.heavy.is_none() || self.explicit_only(),
            "heavy requires explicit_only"
        );
        ensure!(
            !self.explicit_only() || c.heavy.is_some(),
            "explicit_only requires a heavy declaration"
        );
        ensure!(
            c.spark != Some(true) || self.explicit_only(),
            "spark requires explicit_only: the default scope runs without Spark"
        );
        if let Some(heavy) = &c.heavy {
            ensure!(!heavy.detail.trim().is_empty(), "heavy requires detail");
        }
        if let Some(dataset) = &c.prepared_dataset {
            ensure!(
                self.explicit_only(),
                "prepared_dataset requires explicit_only"
            );
            ensure!(
                dataset.scale == dataset.dataset.golden_scale(),
                "dataset {} scale {} does not match checked-in golden scale {}",
                dataset.dataset.as_str(),
                dataset.scale,
                dataset.dataset.golden_scale(),
            );
        }
        ensure!(
            self.explicit_only()
                || (c.case_input.is_none()
                    && c.reference_inputs.as_ref().is_none_or(Vec::is_empty)),
            "case_input and reference_inputs require explicit_only"
        );
        ensure!(
            c.hive_iceberg.is_none() || c.hive_prepared_input == Some(true),
            "hive_iceberg requires the prepared Hive input"
        );
        if c.hive_prepared_input == Some(true) {
            ensure!(
                self.explicit_only() && c.case_input.is_none() && c.auto_case_db != Some(true),
                "hive_prepared_input requires explicit_only, no case_input and no automatic case database"
            );
        }
        let catalogs = self.catalogs();
        ensure!(
            catalogs.iter().collect::<BTreeSet<_>>().len() == catalogs.len(),
            "duplicate catalog purpose"
        );
        if let Some(scope) = &c.engine_scope {
            scope.validate()?;
        }
        if let Some(versions) = &c.mysql_versions {
            ensure!(
                self.requires_mysql(),
                "mysql_versions requires a MySQL catalog"
            );
            ensure!(
                !versions.is_empty()
                    && versions.iter().all(|v| MYSQL_VERSIONS.contains(v))
                    && versions.iter().collect::<BTreeSet<_>>().len() == versions.len(),
                "mysql_versions requires distinct versions from {MYSQL_VERSIONS:?}"
            );
            ensure!(
                c.mysql_version_reason
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty()),
                "mysql_versions requires a nonempty mysql_version_reason"
            );
        } else {
            ensure!(
                c.mysql_version_reason.is_none(),
                "mysql_version_reason requires mysql_versions"
            );
        }
        if let Some(SequentialReason::Cluster { detail }) = &c.sequential_reason {
            ensure!(
                !detail.trim().is_empty(),
                "cluster sequencing requires detail"
            );
        }
        Ok(())
    }

    fn source(&mut self, field: &'static str, source: &ConditionSource) {
        self.sources.entry(field).or_default().push(source.clone());
    }

    fn complete_defaults(&mut self) {
        let c = &mut self.conditions;
        let fallback = ConditionSource::RunnerDefault {
            rule: "SQL runner defaults",
        };
        if c.default_catalog.is_none() {
            let (catalog, inherited) = if let Some(dataset) = &c.prepared_dataset {
                (
                    dataset.dataset.catalog_and_namespace().0,
                    "prepared_dataset",
                )
            } else if let Some(purpose) = c.catalogs.as_ref().and_then(|list| list.first()) {
                (purpose.name(), "catalogs")
            } else {
                ("default_catalog", "")
            };
            c.default_catalog = Some(catalog.into());
            let sources = self
                .sources
                .get(inherited)
                .cloned()
                .unwrap_or_else(|| vec![fallback.clone()]);
            self.sources.insert("default_catalog", sources);
        }
        if c.default_db.is_none() {
            let (db, sources) = if let Some(dataset) = &c.prepared_dataset {
                (
                    dataset.dataset.catalog_and_namespace().1,
                    self.sources.get("prepared_dataset").cloned(),
                )
            } else {
                ("", None)
            };
            c.default_db = Some(db.into());
            self.sources.insert(
                "default_db",
                sources.unwrap_or_else(|| vec![fallback.clone()]),
            );
        }
        macro_rules! use_default {
            ($field:ident, $value:expr) => {
                if c.$field.is_none() {
                    c.$field = Some($value);
                    self.sources
                        .insert(stringify!($field), vec![fallback.clone()]);
                }
            };
        }
        use_default!(query_timeout_secs, DEFAULT_QUERY_TIMEOUT_SECS);
        use_default!(auto_case_db, false);
        use_default!(explicit_only, false);
    }

    pub(crate) fn derive_from_source(
        &mut self,
        path: &Path,
        source: &str,
        definition: &CaseSourceDefinition,
    ) -> Result<()> {
        self.validate_declarations()?;
        let path = path.display().to_string();
        for step in &definition.steps {
            let at = |fact| ConditionSource::Step {
                path: path.clone(),
                query: step.query_number,
                line: source[..step.source_range.start]
                    .bytes()
                    .filter(|byte| *byte == b'\n')
                    .count()
                    + 1,
                fact,
            };
            let meta = &step.meta;
            ensure!(
                !meta.kill_fe_after_step || !meta.restart_fe_after_step,
                "query {}: kill_fe_after_step already restarts the coordinator",
                step.query_number,
            );
            ensure!(
                meta.restart_be_delay_ms.is_none() || meta.kill_be_index.is_some(),
                "query {}: restart_be_delay_ms requires kill_be_index",
                step.query_number,
            );
            let fault_indexes = crate::fault_injection::configured_query_lifecycle_faults(meta)
                .into_iter()
                .map(|fault| fault.be_index);
            let be_index = [
                meta.kill_be_index,
                meta.restart_be_after_node_execution_creation_header_index,
                meta.kill_be_after_be_log_contains
                    .as_ref()
                    .map(|fault| fault.be_index),
            ]
            .into_iter()
            .flatten()
            .chain(fault_indexes)
            .max();
            if let Some(index) = be_index {
                let count = index.checked_add(1).ok_or_else(|| {
                    anyhow::anyhow!(
                        "query {}: BE index cannot be represented in the actual topology",
                        step.query_number,
                    )
                })?;
                self.minimum_backends = self.minimum_backends.max(Some(count));
                self.source("minimum_backends", &at("referenced BE index"));
            }
            if let Some(count) = meta
                .be_log_be_count_at_least
                .iter()
                .map(|(_, count)| *count)
                .max()
            {
                self.minimum_backends = self.minimum_backends.max(Some(count));
                self.source("minimum_backends", &at("distinct BE log count"));
            }
            let statement_bound = meta
                .statement_stats
                .iter()
                .map(|directive| {
                    (
                        directive.minimum_backends(),
                        directive.source_line,
                        directive.scope.directive_name(),
                    )
                })
                .chain(meta.statement_detail.iter().map(|directive| {
                    (
                        directive.minimum_backends(),
                        directive.source_line,
                        crate::statement_detail_directive::StatementDetailDirective::NAME,
                    )
                }));
            for (minimum, line, fact) in statement_bound {
                if let Some(count) = minimum {
                    self.minimum_backends = self.minimum_backends.max(Some(count));
                    let source = match line {
                        Some(line) => ConditionSource::Step {
                            path: path.clone(),
                            query: step.query_number,
                            line,
                            fact,
                        },
                        None => at(fact),
                    };
                    self.source("minimum_backends", &source);
                }
            }

            let process_action = crate::fault_injection::has_fault(meta)
                || meta.restart_fe_after_step
                || meta.kill_fe_after_step;
            let process_log = crate::be_log_directive::has_directives(meta);
            if process_action || process_log || crate::control_plan::requires_meta(meta) {
                self.source(
                    "runner_cross_process",
                    &at("runner-owned action or observation"),
                );
            }
            if meta
                .tags
                .iter()
                .any(|tag| tag == crate::parser::MV_INDEX_FIRST_SCAN_HOLD_TAG)
            {
                self.exclusive = true;
                self.fault_profile = true;
                self.source("exclusive", &at("FE first scan hold"));
                self.source("fault_profile", &at("FE first scan hold"));
            }
            if process_action || process_log {
                self.exclusive = true;
                self.source(
                    "exclusive",
                    &at(if process_action {
                        "runner-owned action"
                    } else {
                        "process log window"
                    }),
                );
            }
            if crate::fault_injection::has_fault(meta)
                || crate::selected_meta_requires_lifecycle(meta)
            {
                self.fault_profile = true;
                self.source("fault_profile", &at("development control"));
            }
            if meta.publication_catalog_fault.is_some() {
                self.publication_proxy = true;
                self.exclusive = true;
                self.source("publication_proxy", &at("publication catalog fault"));
                self.source("exclusive", &at("publication catalog fault slot"));
                self.source("runner_cross_process", &at("publication catalog fault"));
            }
            if meta.publication_service_hold.is_some() {
                self.mv_hook = true;
                self.conditions.rest_isolation = Some(RestIsolation::Mv);
                self.source("rest_isolation", &at("publication service hold"));
                self.exclusive = true;
                self.source("mv_hook", &at("publication service hold"));
                self.source("exclusive", &at("publication service hold slot"));
                self.source("runner_cross_process", &at("publication service hold"));
            }
            if meta.iceberg_orphan_fixture.is_some() {
                self.orphan_fixture = true;
                self.source("orphan_fixture", &at("Iceberg orphan fixture"));
            }
            if meta.mv_rest_document_graph.is_some() {
                self.conditions.rest_isolation = Some(RestIsolation::Mv);
                self.source("rest_isolation", &at("MV document graph"));
                self.publication_proxy = true;
                self.source("publication_proxy", &at("MV REST mutation counts"));
            }
        }
        if let (Some(exact), Some(minimum)) = (self.conditions.real_backends, self.minimum_backends)
        {
            ensure!(
                exact >= minimum,
                "declared real_backends {exact} cannot satisfy the parsed minimum {minimum}"
            );
        }
        if let Some(line) = definition.sequential_line {
            self.source(
                "sequential_reason",
                &ConditionSource::LegacyTag { path, line },
            );
            match self.conditions.sequential_reason.as_ref() {
                Some(SequentialReason::Derived) => {
                    ensure!(
                        self.exclusive,
                        "derived sequencing requires a typed exclusion"
                    );
                }
                Some(SequentialReason::Cluster { .. }) => {
                    self.exclusive = true;
                    if let Some(sources) = self.sources.get("sequential_reason").cloned() {
                        self.sources.entry("exclusive").or_default().extend(sources);
                    }
                }
                Some(SequentialReason::None) => {}
                None => ensure!(
                    self.exclusive,
                    "legacy sequential tag requires a declared reason"
                ),
            }
        } else {
            ensure!(
                self.conditions.sequential_reason.is_none(),
                "sequential_reason requires a legacy sequential tag"
            );
        }

        if let Some(sources) = self.sources.get("real_backends").cloned() {
            self.sources
                .entry("runner_cross_process")
                .or_default()
                .extend(sources);
        }
        if self.conditions.prepared_dataset.is_some() {
            ensure!(
                !self.fault_profile
                    && !self.exclusive
                    && !self.publication_proxy
                    && !self.mv_hook
                    && self.conditions.rest_isolation.is_none(),
                "prepared_dataset requires a clean read-only fixture"
            );
            if let Some(sources) = self.sources.get("prepared_dataset").cloned() {
                self.sources
                    .entry("runner_cross_process")
                    .or_default()
                    .extend(sources);
            }
        }
        if self.sources.get("runner_cross_process").is_some_and(|sources| {
            sources.iter().any(|source| !matches!(source, ConditionSource::Manifest { key, .. } if key.ends_with(".runner_cross_process")))
        }) {
            ensure!(
                self.conditions.runner_cross_process != Some(false),
                "runner_cross_process=false conflicts with a required runner-owned process"
            );
            self.conditions.runner_cross_process = Some(true);
        }
        self.complete_defaults();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn derive(sql: &str, sequential_reason: Option<SequentialReason>) -> CaseRequirements {
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let definition =
            crate::parser::extract_case_source_definition(sql, &meta, &marker).unwrap();
        let mut result = CaseRequirements::default();
        result.conditions.sequential_reason = sequential_reason;
        result
            .derive_from_source(Path::new("case.sql"), sql, &definition)
            .unwrap();
        result
    }

    #[test]
    fn orphan_observation_uses_the_selected_store() {
        let req = derive(
            "-- query 1\n-- @iceberg_orphan_fixture=ice_rest.ns.t\n-- @iceberg_orphan_fixture_absent=true\nALTER TABLE ice_rest.ns.t EXECUTE remove_orphan_files(retention_threshold => '7d');",
            None,
        );
        assert!(req.orphan_fixture);
        let choices = crate::run_variant::fixture_by_storage(&req);
        assert_eq!(choices["aliyun-oss"], "shared-rest");
        assert_eq!(choices["minio"], "shared-rest");
    }

    #[test]
    fn scheduling_uses_actions_and_observation_scope_instead_of_sql_text() {
        let ordinary = derive(
            "-- @sequential is only explanatory text\n-- query 1\nINSERT INTO own_table VALUES 1;",
            None,
        );
        assert!(!ordinary.exclusive);
        assert_eq!(ordinary.conditions.runner_cross_process, None);
        let legacy = derive(
            "-- name: a @sequential\n-- query 1\nSELECT 1;",
            Some(SequentialReason::None),
        );
        assert!(!legacy.exclusive);
        assert_eq!(
            legacy.sources["sequential_reason"],
            [ConditionSource::LegacyTag {
                path: "case.sql".into(),
                line: 1,
            }]
        );
        let scoped = derive(
            "-- query 1\n-- @expect_runtime_filter_available=available\nSELECT 1;",
            None,
        );
        assert!(!scoped.exclusive);
        assert_eq!(scoped.conditions.runner_cross_process, Some(true));
        let marker = novarocks_observation_markers::TASK_CREATE_APPLIED;
        let global = derive(
            &format!("-- query 1\n-- @be_log_not_contains={marker}\nSELECT 1;"),
            None,
        );
        assert!(global.exclusive);
        let fault = derive(
            "-- @sequential=true\n-- query 1\n-- @kill_be_index=1\nSELECT 1;",
            Some(SequentialReason::Derived),
        );
        assert!(fault.exclusive);
        assert_eq!(fault.minimum_backends, Some(2));
    }

    #[test]
    fn statement_stats_contributes_only_the_nodes_lower_bound() {
        for (directive, expected) in [
            ("statement_stats=nodes=0", None),
            ("statement_stats=processedRows>100", None),
            ("statement_stats=nodes=2", Some(2)),
            ("statement_stage_exists=nodes>=2", Some(2)),
            ("statement_stats=nodes>2", Some(3)),
            ("statement_stage_exists=nodes>0", Some(1)),
        ] {
            let requirements = derive(&format!("-- query 1\n-- @{directive}\nSELECT 1;"), None);
            assert_eq!(requirements.minimum_backends, expected, "{directive}");
            assert!(!requirements.exclusive);
            assert_eq!(requirements.conditions.runner_cross_process, None);
        }
    }

    #[test]
    fn statement_detail_distinct_backend_bound_has_no_process_log_exclusivity() {
        for (comparison, expected) in [
            ("sum>=7", None),
            ("distinctBe=0", None),
            ("distinctBe>=2", Some(2)),
            ("distinctBe>2", Some(3)),
        ] {
            let requirements = derive(
                &format!(
                    "-- query 1\n-- @statement_detail=scope=output,node=scan,metric=outputPositions,{comparison}\nSELECT 1;"
                ),
                None,
            );
            assert_eq!(requirements.minimum_backends, expected);
            assert!(!requirements.exclusive);
            assert_eq!(requirements.conditions.runner_cross_process, None);
            if expected.is_some() {
                assert_eq!(
                    requirements.sources["minimum_backends"],
                    [ConditionSource::Step {
                        path: "case.sql".into(),
                        query: 1,
                        line: 2,
                        fact: "statement_detail",
                    }]
                );
            }
        }
    }

    #[test]
    fn statement_stats_retains_original_sources_and_log_exclusion() {
        let marker = novarocks_observation_markers::TASK_CREATE_APPLIED;
        let requirements = derive(
            &format!(
                "-- @statement_stats=nodes>=2\n\n-- query 1\n\
                 -- @be_log_be_count_at_least={marker},4\n\
                 -- @statement_stage_exists=nodes>=3,processedRows>0\nSELECT 1;\n\
                 -- query 2\nSELECT 2;"
            ),
            None,
        );
        assert_eq!(requirements.minimum_backends, Some(4));
        assert!(requirements.exclusive);
        assert_eq!(requirements.conditions.runner_cross_process, Some(true));
        let at = |query, line, fact| ConditionSource::Step {
            path: "case.sql".into(),
            query,
            line,
            fact,
        };
        assert_eq!(
            requirements.sources["minimum_backends"],
            [
                at(1, 3, "distinct BE log count"),
                at(1, 1, "statement_stats"),
                at(1, 5, "statement_stage_exists"),
                at(2, 1, "statement_stats"),
            ]
        );
    }

    #[test]
    fn mv_document_graph_needs_table_scoped_proxy_observation_without_exclusive_dispatch() {
        let requirements = derive(
            "-- query 1\n-- @mv_rest_document_graph=example.view,publications=1\nSELECT 1;",
            None,
        );
        assert_eq!(
            requirements.conditions.rest_isolation,
            Some(RestIsolation::Mv)
        );
        assert!(requirements.publication_proxy);
        assert!(!requirements.mv_hook);
        assert!(!requirements.exclusive);
    }

    #[test]
    fn case_overrides_replace_present_fields_and_clear_inherited_heavy() {
        let defaults: CaseConditions = toml::from_str(
            r#"
            explicit_only = true
            auto_case_db = true
            heavy = { reason = "cost", detail = "long verification" }
            env_inputs = [{ name = "FIXTURE", kind = "value" }]
            "#,
        )
        .unwrap();
        let case = toml::from_str(
            r#"
            explicit_only = false
            auto_case_db = false
            env_inputs = []
            "#,
        )
        .unwrap();
        let resolved = defaults.resolve(Some(&case), Path::new("suite.toml"), "plain");
        resolved.validate_declarations().unwrap();
        assert!(!resolved.explicit_only());
        assert_eq!(resolved.conditions.auto_case_db, Some(false));
        assert_eq!(resolved.conditions.heavy, None);
        assert_eq!(resolved.conditions.env_inputs, Some(vec![]));
        assert_eq!(
            resolved.sources["env_inputs"],
            vec![ConditionSource::Manifest {
                path: "suite.toml".into(),
                key: "case_conditions.plain.env_inputs".into(),
            }],
        );
    }

    #[test]
    fn precise_backend_count_requires_runner_owned_processes() {
        let defaults: CaseConditions =
            toml::from_str("real_backends = 3\nrunner_cross_process = false").unwrap();
        assert!(
            defaults
                .resolve(None, Path::new("suite.toml"), "distributed")
                .validate_declarations()
                .is_err()
        );
        assert!(toml::from_str::<CaseConditions>("cluster_size = 3").is_err());
    }
}
