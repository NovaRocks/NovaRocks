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

use crate::case_conditions::{CaseConditions, CaseRequirements};
use crate::execution_plan::VerifyProfile;
use crate::types::SuiteConfig;
use anyhow::{Context, Result, bail};
use novarocks_test_functional_catalog::{Member, Selection, catalog};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

/// Native static suite facts. Dataset inputs are resolved only when running;
/// cluster mode and cardinality remain runner CLI concerns.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct SuiteManifest {
    pub functional: SuiteFeatures,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub case_functions: BTreeMap<String, CaseFeatureOverride>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub selection_groups: Vec<SelectionGroup>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub case_selection_groups: BTreeMap<String, Vec<SelectionGroup>>,
    #[serde(skip_serializing_if = "CaseConditions::is_empty")]
    pub conditions: CaseConditions,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub case_conditions: BTreeMap<String, CaseConditions>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub fixture_case_add_files_targets: BTreeMap<String, Vec<AddFilesTarget>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub fixture_case_local_views: BTreeMap<String, Vec<LocalViewTarget>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<VerifyProfile, ProfileMembers>,
    pub disabled_reason: Option<String>,
}

/// The cases of this suite that `--verify-profile` runs twice.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProfileMembers {
    /// Cases whose results must not depend on the setting.
    pub cases: BTreeSet<String>,
    /// The case whose query shows that the setting took effect.
    pub observation: String,
}

impl ProfileMembers {
    pub(crate) fn contains(&self, case: &str) -> bool {
        self.observation == case || self.cases.contains(case)
    }
}

#[derive(
    Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, clap::ValueEnum,
)]
#[serde(rename_all = "kebab-case")]
pub enum SelectionGroup {
    Smoke,
    Targeted,
    CrossProcessCore,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct SuiteFeatures {
    pub primary: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CaseFeatureOverride {
    pub primary: Option<String>,
    pub secondary: Vec<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ResolvedFeatures<'a> {
    primary: &'a str,
    secondary: Vec<&'a str>,
}

pub(crate) type FunctionalMembers<'a> = BTreeMap<&'a str, BTreeMap<String, ResolvedFeatures<'a>>>;

/// Validate every native case before selection so an unrelated selector cannot
/// hide an incomplete declaration.
pub(crate) fn functional_members(
    suites: &BTreeMap<String, SuiteConfig>,
) -> Result<FunctionalMembers<'_>> {
    let catalog = catalog();
    let mut violations = Vec::new();
    let mut members = BTreeMap::new();
    for (name, suite) in suites {
        let mut cases = BTreeMap::new();
        let manifest = &suite.manifest;
        let suite_primary = manifest.functional.primary.as_deref();
        let manifest_path = suite.sql_dir.with_file_name("suite.toml");
        if let Some(id) = suite_primary
            && catalog.get(id).is_none()
        {
            violations.push(format!(
                "{} [functional]: unknown feature {id:?}",
                manifest_path.display()
            ));
        }
        for file in crate::config::list_sql_files(&suite.sql_dir, &suite.sql_glob)? {
            let case = file
                .file_stem()
                .and_then(|stem| stem.to_str())
                .with_context(|| format!("invalid SQL case name: {}", file.display()))?;
            let override_features = manifest.case_functions.get(case);
            if let Err(error) = manifest
                .requirements(&manifest_path, case)
                .validate_declarations()
            {
                violations.push(format!(
                    "{} [sql-case:{name}/{case}]: {error:#}",
                    manifest_path.display()
                ));
            }
            let primary = override_features
                .and_then(|features| features.primary.as_deref())
                .or(suite_primary);
            let secondary = override_features
                .into_iter()
                .flat_map(|features| features.secondary.iter().map(String::as_str))
                .collect::<Vec<_>>();
            violations.extend(
                catalog
                    .member_violations(primary, secondary.iter().copied())
                    .into_iter()
                    .map(|error| format!("{}: {error}", file.display())),
            );
            cases.insert(
                case.to_owned(),
                ResolvedFeatures {
                    primary: primary.unwrap_or_default(),
                    secondary,
                },
            );
        }
        for case in manifest.case_functions.keys() {
            if !cases.contains_key(case) {
                violations.push(format!(
                    "{} [case_functions.{case}]: no such case",
                    manifest_path.display()
                ));
            }
        }
        for case in manifest.case_conditions.keys() {
            if !cases.contains_key(case) {
                violations.push(format!(
                    "{} [case_conditions.{case}]: no such case",
                    manifest_path.display()
                ));
            }
        }
        for case in manifest.case_selection_groups.keys() {
            if !cases.contains_key(case) {
                violations.push(format!(
                    "{} [case_selection_groups.{case}]: no such case",
                    manifest_path.display()
                ));
            }
        }
        for (profile, declared) in &manifest.profiles {
            for case in declared.cases.iter().chain([&declared.observation]) {
                if !cases.contains_key(case) {
                    violations.push(format!(
                        "{} [profiles.{profile}] {case}: no such case",
                        manifest_path.display()
                    ));
                }
            }
        }
        members.insert(name.as_str(), cases);
    }
    if !violations.is_empty() {
        bail!(
            "invalid SQL functional declarations\n{}",
            violations.join("\n")
        );
    }
    Ok(members)
}

pub(crate) type FeatureCases = BTreeMap<String, BTreeSet<String>>;

pub(crate) struct FeatureSelection {
    pub report: Selection,
    pub cases: FeatureCases,
}

pub(crate) fn select_features(
    cli: &crate::Cli,
    members: &FunctionalMembers<'_>,
    suites: &BTreeMap<String, SuiteConfig>,
) -> Result<FeatureSelection> {
    let report = Selection::expand(
        &cli.feature,
        &cli.member,
        members.iter().flat_map(|(&suite, cases)| {
            cases.iter().map(move |(case, features)| Member {
                id: format!("sql-case:{suite}/{case}"),
                primary: features.primary,
                secondary: features.secondary.clone(),
                paused_reason: suites[suite].manifest.paused_reason(case, cli),
            })
        }),
    )?;
    let mut cases = BTreeMap::<_, BTreeSet<_>>::new();
    for member in &report.members {
        let (suite, case) = member
            .id
            .strip_prefix("sql-case:")
            .and_then(|identity| identity.split_once('/'))
            .expect("selection retains native SQL case identity");
        cases
            .entry(suite.to_owned())
            .or_default()
            .insert(case.to_owned());
    }
    Ok(FeatureSelection { report, cases })
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AddFilesTarget {
    pub catalog: crate::preconfigured_catalogs::CatalogPurpose,
    pub table: String,
}

/// An exact view operation target in the FE's built-in local catalog.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LocalViewTarget {
    pub schema: String,
    pub view: String,
    #[serde(default)]
    pub operation: LocalViewOperation,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "kebab-case")]
pub enum LocalViewOperation {
    #[default]
    View,
    CreateMaterializedView,
}

/// Closed fixture-owned input recipes. No commands or capture expressions are accepted.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum CaseInputRecipe {
    #[serde(rename = "hms-read-only-compatibility-v1")]
    HmsReadOnlyCompatibilityV1,
}

/// Versioned initial session inputs for every case in this suite.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct SuiteSessionDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline_dop: Option<u32>,
}

impl SuiteSessionDefaults {
    pub(crate) fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            self.pipeline_dop != Some(0),
            "suite session pipeline_dop must be positive"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HeavyDeclaration {
    pub reason: HeavyReason,
    pub detail: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum HeavyReason {
    Fixture,
    VariantBinary,
    Dataset,
    Toolchain,
    Cost,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EnvInput {
    pub name: String,
    pub kind: EnvInputKind,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum EnvInputKind {
    Value,
    FileContent,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PreparedDatasetRequirement {
    pub dataset: DatasetName,
    pub scale: String,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum DatasetName {
    #[serde(rename = "ssb")]
    Ssb,
    #[serde(rename = "tpc-h")]
    TpcH,
    #[serde(rename = "tpc-ds")]
    TpcDs,
}

impl DatasetName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ssb => "ssb",
            Self::TpcH => "tpc-h",
            Self::TpcDs => "tpc-ds",
        }
    }

    pub(crate) fn golden_scale(self) -> &'static str {
        match self {
            Self::Ssb | Self::TpcH => "1",
            Self::TpcDs => "1GB",
        }
    }
}

impl SuiteManifest {
    pub(crate) fn selection_groups_for_case(&self, case: &str) -> &[SelectionGroup] {
        self.case_selection_groups
            .get(case)
            .unwrap_or(&self.selection_groups)
    }

    pub(crate) fn requirements(&self, manifest_path: &Path, case: &str) -> CaseRequirements {
        self.conditions
            .resolve(self.case_conditions.get(case), manifest_path, case)
    }

    /// Apply the same invocation to suite, feature and member selections.
    /// Listing without a version shows every applicable line.
    pub(crate) fn paused_reason(&self, case: &str, cli: &crate::Cli) -> Option<&str> {
        if let Some(reason) = self.disabled_reason.as_deref() {
            return Some(reason);
        }
        let conditions = self.case_conditions.get(case);
        if let Some(reason) = conditions
            .and_then(|c| c.engine_scope.as_ref())
            .or(self.conditions.engine_scope.as_ref())
            .and_then(|scope| scope.paused_reason(cli))
        {
            return Some(reason);
        }
        let conditions = conditions?;
        let versions = conditions.mysql_versions.as_ref()?;
        if !cli.mysql_version.is_empty() && !cli.mysql_version.iter().any(|v| versions.contains(v))
        {
            return conditions.mysql_version_reason.as_deref();
        }
        None
    }

    pub(crate) fn case_is_explicit(&self, case: &str) -> bool {
        self.case_conditions
            .get(case)
            .and_then(|conditions| conditions.explicit_only)
            .or(self.conditions.explicit_only)
            .unwrap_or(false)
    }

    pub(crate) fn catalogs_for_case(
        &self,
        case: &str,
    ) -> impl Iterator<Item = crate::preconfigured_catalogs::CatalogPurpose> + '_ {
        self.case_conditions
            .get(case)
            .and_then(|conditions| conditions.catalogs.as_ref())
            .or(self.conditions.catalogs.as_ref())
            .into_iter()
            .flatten()
            .copied()
    }

    pub(crate) fn has_preconfigured_catalogs(&self) -> bool {
        self.conditions
            .catalogs
            .as_ref()
            .is_some_and(|catalogs| !catalogs.is_empty())
            || self.case_conditions.values().any(|conditions| {
                conditions
                    .catalogs
                    .as_ref()
                    .is_some_and(|catalogs| !catalogs.is_empty())
            })
    }

    pub fn parse(content: &str) -> Result<Self> {
        let manifest: Self = toml::from_str(content).context("failed to parse suite manifest")?;
        anyhow::ensure!(
            manifest.conditions.mysql_versions.is_none()
                && manifest.conditions.mysql_version_reason.is_none(),
            "declare mysql_versions and mysql_version_reason in case_conditions"
        );
        if let Some(scope) = &manifest.conditions.engine_scope {
            scope.validate()?;
        }
        anyhow::ensure!(
            manifest
                .selection_groups
                .iter()
                .collect::<BTreeSet<_>>()
                .len()
                == manifest.selection_groups.len(),
            "selection_groups must contain distinct groups"
        );
        for (case, groups) in &manifest.case_selection_groups {
            anyhow::ensure!(
                groups.iter().collect::<BTreeSet<_>>().len() == groups.len(),
                "case_selection_groups.{case} must contain distinct groups"
            );
        }
        for (case, targets) in &manifest.fixture_case_add_files_targets {
            for target in targets {
                anyhow::ensure!(
                    manifest
                        .catalogs_for_case(case)
                        .any(|catalog| catalog == target.catalog),
                    "ADD FILES comparison target requires a declared case catalog"
                );
            }
        }
        for targets in manifest.fixture_case_local_views.values() {
            for target in targets {
                anyhow::ensure!(
                    !target.view.is_empty()
                        && (target.schema == "${case_db}"
                            || (target.schema == "default" && target.view.contains("${uuid0}"))),
                    "local view targets require a case schema or a case-generated view name in default"
                );
            }
        }
        Ok(manifest)
    }

    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let content = fs::read_to_string(path)
            .with_context(|| format!("failed to read suite manifest {}", path.display()))?;
        Self::parse(&content).with_context(|| format!("invalid suite manifest {}", path.display()))
    }
}

/// Resolve the named source containers. Individual eligibility is resolved
/// against the source stems before applying the member filters.
pub(crate) fn requested_suite_names(
    requested: &str,
    suites: &BTreeMap<String, SuiteConfig>,
) -> Result<Vec<String>> {
    let suite_names: Vec<String> = if requested.eq_ignore_ascii_case("all") {
        suites
            .iter()
            .filter(|(_, suite)| suite.manifest.disabled_reason.is_none())
            .map(|(name, _)| name.clone())
            .collect()
    } else {
        requested
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(ToString::to_string)
            .collect()
    };

    if suite_names.is_empty() {
        bail!("no suites selected");
    }

    let all_available: Vec<String> = suites.keys().cloned().collect();
    for name in &suite_names {
        let suite = suites.get(name).with_context(|| {
            format!(
                "unknown suite '{}'; available suites: {}",
                name,
                all_available.join(", ")
            )
        })?;
        if let Some(reason) = &suite.manifest.disabled_reason {
            bail!("SQL suite {name} is disabled: {reason}");
        }
    }

    let mut seen = BTreeSet::new();
    Ok(suite_names
        .into_iter()
        .filter(|name| seen.insert(name.clone()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::{SuiteManifest, functional_members, requested_suite_names};
    use crate::types::SuiteConfig;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};

    fn fixture_suites<const N: usize>(entries: [(&str, bool); N]) -> BTreeMap<String, SuiteConfig> {
        entries
            .into_iter()
            .map(|(name, explicit_only)| {
                let name = name.to_string();
                let mut manifest = SuiteManifest::default();
                manifest.conditions.explicit_only = explicit_only.then_some(true);
                (
                    name.clone(),
                    SuiteConfig {
                        name,
                        sql_dir: PathBuf::new(),
                        result_dir: None,
                        sql_glob: "*.sql".to_string(),
                        default_catalog: "default_catalog".to_string(),
                        auto_case_db: false,
                        verify_default: true,
                        init_sql: None,
                        cleanup_sql: None,
                        manifest,
                    },
                )
            })
            .collect()
    }

    fn validate_member(content: &str) -> anyhow::Result<SuiteManifest> {
        let manifest = SuiteManifest::parse(content)?;
        manifest
            .requirements(Path::new("suite.toml"), "member")
            .validate_declarations()?;
        Ok(manifest)
    }

    #[test]
    fn manifest_accepts_typed_conditions_and_rejects_legacy_top_level_fields() {
        let manifest = validate_member("[conditions]\nreal_backends = 3").unwrap();
        assert_eq!(manifest.conditions.real_backends, Some(3));
        for input in [
            "cluster_size = 3",
            "[conditions]\ncluster_size = 3",
            "explicit_only = true",
            "fixture_catalogs = []",
        ] {
            assert!(SuiteManifest::parse(input).is_err(), "accepted {input:?}");
        }
        assert!(validate_member("[conditions]\nreal_backends = 0").is_err());
    }

    #[test]
    fn selection_group_overrides_replace_the_complete_default() {
        use super::SelectionGroup::{CrossProcessCore, Smoke, Targeted};

        let manifest = SuiteManifest::parse(
            "selection_groups = ['smoke', 'cross-process-core']\n\
             [case_selection_groups]\n cleared = []\n replaced = ['targeted']",
        )
        .unwrap();
        assert_eq!(
            manifest.selection_groups_for_case("inherited"),
            [Smoke, CrossProcessCore]
        );
        assert!(manifest.selection_groups_for_case("cleared").is_empty());
        assert_eq!(manifest.selection_groups_for_case("replaced"), [Targeted]);
        for invalid in [
            "selection_groups = ['unknown']",
            "selection_groups = ['smoke', 'smoke']",
            "[case_selection_groups]\ncase = ['targeted', 'targeted']",
        ] {
            assert!(
                SuiteManifest::parse(invalid).is_err(),
                "accepted {invalid:?}"
            );
        }
    }

    #[test]
    fn reference_declarations_require_explicit_heavy_members_and_reject_unknown_inputs() {
        for conditions in [
            "reference_inputs = ['trino-image']",
            "explicit_only = true\nreference_inputs = ['trino-image']",
            "explicit_only = true\nreference_inputs = ['unknown-reference']\nheavy = { reason='fixture', detail='reference' }",
        ] {
            assert!(validate_member(&format!("[conditions]\n{conditions}")).is_err());
        }
        assert!(
            serde_json::to_value(SuiteManifest::default())
                .unwrap()
                .get("conditions")
                .is_none()
        );
        let manifest = validate_member("[conditions]\nexplicit_only = true\nreference_inputs = ['trino-image']\nheavy = { reason='fixture', detail='reference' }").unwrap();
        assert_eq!(
            serde_json::to_value(manifest).unwrap()["conditions"]["reference_inputs"],
            serde_json::json!(["trino-image"])
        );
    }

    #[test]
    fn spark_is_inherited_and_can_be_overridden() {
        let explicit =
            "explicit_only = true\nheavy = { reason='fixture', detail='Spark reads the table' }";
        let manifest = validate_member(&format!(
            "[conditions]\nspark = true\n{explicit}\n[case_conditions.member]\nspark = false"
        ))
        .unwrap();
        let inherited = manifest.requirements(Path::new("suite.toml"), "other");
        assert_eq!(inherited.conditions.spark, Some(true));
        let member = manifest.requirements(Path::new("suite.toml"), "member");
        assert_eq!(member.conditions.spark, Some(false));
        assert!(validate_member("[conditions]\nspark = 'true'").is_err());
    }

    #[test]
    fn default_members_cannot_declare_spark() {
        for declaration in [
            "[conditions]\nspark = true",
            "[case_conditions.member]\nspark = true",
        ] {
            let error = validate_member(declaration).unwrap_err();
            assert!(format!("{error:#}").contains("spark requires explicit_only"));
        }
    }

    #[test]
    fn dataset_manifest_fixes_the_golden_scale() {
        let prefix = r#"[conditions]
explicit_only = true
heavy = { reason = "dataset", detail = "Requires READY SSB scale 1" }
[conditions.prepared_dataset]
dataset = "ssb"
"#;
        assert!(validate_member(&format!("{prefix}scale = \"1\"\n")).is_ok());
        assert!(validate_member(&format!("{prefix}scale = \"10\"\n")).is_err());
        assert!(
            validate_member("[conditions.prepared_dataset]\ndataset = \"ssb\"\nscale = \"1\"\n")
                .is_err()
        );
    }

    #[test]
    fn suite_scope_preserves_sources_for_member_eligibility() {
        let suites = fixture_suites([("filter", false), ("explicit", true)]);
        assert_eq!(
            requested_suite_names("all", &suites).unwrap(),
            vec!["explicit", "filter"]
        );
        assert_eq!(
            requested_suite_names("explicit,explicit", &suites).unwrap(),
            vec!["explicit"]
        );
    }

    #[test]
    fn disabled_suites_are_not_selected_and_explicit_selection_is_refused() {
        let mut suites = fixture_suites([("filter", false), ("suspended", false)]);
        suites.get_mut("suspended").unwrap().manifest =
            SuiteManifest::parse("disabled_reason = \"pending design\"\n").unwrap();
        assert_eq!(
            requested_suite_names("all", &suites).unwrap(),
            vec!["filter"]
        );
        let error = requested_suite_names("suspended", &suites).unwrap_err();
        assert!(error.to_string().contains("is disabled: pending design"));
    }

    #[test]
    fn explicit_members_require_a_nonempty_heavy_basis() {
        assert!(validate_member("[conditions]\nexplicit_only = true\n").is_err());
        assert!(
            validate_member(
                r#"[conditions]
explicit_only = true
heavy = { reason = "cost", detail = "" }
"#
            )
            .is_err()
        );
    }

    #[test]
    fn suite_session_defaults_are_explicit_positive_and_closed() {
        let absent = SuiteManifest::parse("").unwrap();
        assert_eq!(absent.conditions.session, None);
        for dop in [1, 5, u32::MAX] {
            let manifest =
                validate_member(&format!("[conditions.session]\npipeline_dop = {dop}\n")).unwrap();
            assert_eq!(manifest.conditions.session.unwrap().pipeline_dop, Some(dop));
        }
        for input in [
            "[conditions.session]\npipeline_dop = 0\n",
            "[conditions.session]\npipeline_dop = -1\n",
            "[conditions.session]\npipeline_dop = 4294967296\n",
            "[conditions.session]\npipeline_dop = 1.5\n",
            "[conditions.session]\npipeline_dop = '5'\n",
            "[conditions.session]\npipeline_dop = 5\nunknown = true\n",
        ] {
            assert!(validate_member(input).is_err(), "accepted {input:?}");
        }
    }

    #[test]
    fn corpus_manifests_declare_functional_and_heavy_requirements() {
        let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(4)
            .expect("SQL runner library is inside the repository");
        let root = repository.join("tests/sql/correctness");
        let mut found = false;
        for entry in fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if !path.join("sql").is_dir() {
                continue;
            }
            found = true;
            let manifest_path = path.join("suite.toml");
            assert!(
                manifest_path.is_file(),
                "missing {}",
                manifest_path.display()
            );
            let manifest = SuiteManifest::load(&manifest_path).unwrap();
            assert!(manifest.functional.primary.is_some() || !manifest.case_functions.is_empty());
            for source in crate::config::list_sql_files(&path.join("sql"), "*.sql").unwrap() {
                let case = source.file_stem().and_then(|stem| stem.to_str()).unwrap();
                manifest
                    .requirements(&manifest_path, case)
                    .validate_declarations()
                    .unwrap();
            }
        }
        assert!(found, "the SQL correctness corpus must be discoverable");
    }

    #[test]
    fn accepts_optional_environment_inputs_and_rejects_retired_declarations() {
        assert!(
            SuiteManifest::parse("")
                .unwrap()
                .conditions
                .env_inputs
                .is_none()
        );
        assert_eq!(
            SuiteManifest::parse("[conditions]\nenv_inputs = []")
                .unwrap()
                .conditions
                .env_inputs,
            Some(Vec::new())
        );
        assert!(SuiteManifest::parse("[impact]\npaths = []").is_err());
        assert!(SuiteManifest::parse("[reuse]\nscope = 'suite'").is_err());
    }

    #[test]
    fn manifest_defaults_when_suite_toml_is_absent() {
        let temp_dir =
            std::env::temp_dir().join(format!("novarocks-suite-manifest-{}", std::process::id()));
        let manifest = SuiteManifest::load(&temp_dir.join("missing-suite.toml")).unwrap();
        assert_eq!(manifest, SuiteManifest::default());
    }

    #[test]
    fn functional_manifest_rejects_unknown_fields() {
        for input in [
            "[functional]\nprimarry = 'cte'",
            "[functional]\nsecondary = ['limit']",
            "[case_functions.example]\nsecondaries = ['cte']",
            "[profiles.unknown-profile]\ncases = []\nobservation = 'a'",
            "[profiles.global-runtime-filter-off]\ncases = ['a']",
        ] {
            assert!(SuiteManifest::parse(input).is_err(), "accepted {input:?}");
        }
    }

    #[test]
    fn functional_validation_reports_missing_unknown_duplicate_and_stale_declarations() {
        let directory = tempfile::tempdir().unwrap();
        let mut suites = fixture_suites([("fixture-a", false), ("fixture-b", false)]);
        for (name, suite) in &mut suites {
            suite.sql_dir = directory.path().join(name).join("sql");
            fs::create_dir_all(&suite.sql_dir).unwrap();
        }
        fs::write(suites["fixture-a"].sql_dir.join("missing.sql"), "SELECT 1;").unwrap();
        let broken = suites.get_mut("fixture-b").unwrap();
        fs::write(broken.sql_dir.join("broken.sql"), "SELECT 2;").unwrap();
        broken.manifest = SuiteManifest::parse(
            "[functional]\nprimary = 'cte'\n\
             [case_functions.broken]\nsecondary = ['cte', 'unknown-s1-fixture', 'limit', 'limit']\n\
             [case_functions.stale]\nprimary = 'limit'\n\
             [case_selection_groups]\n missing_case = ['smoke']\n\
             [profiles.global-runtime-filter-off]\ncases = ['broken', 'absent']\n\
             observation = 'missing_probe'",
        )
        .unwrap();
        let error = functional_members(&suites).unwrap_err().to_string();
        for expected in [
            "missing.sql: missing primary feature",
            "broken.sql: unknown feature \"unknown-s1-fixture\"",
            "broken.sql: duplicate feature \"cte\"",
            "broken.sql: duplicate feature \"limit\"",
            "suite.toml [case_functions.stale]: no such case",
            "suite.toml [case_selection_groups.missing_case]: no such case",
            "suite.toml [profiles.global-runtime-filter-off] absent: no such case",
            "suite.toml [profiles.global-runtime-filter-off] missing_probe: no such case",
        ] {
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn native_corpus_declares_all_functions_and_uses_only_reserved_tags() {
        let root = crate::config::resolve_repo_root().unwrap();
        let suites = crate::config::build_suite_configs(&root).unwrap();
        assert!(!suites.is_empty());
        let members = functional_members(&suites).unwrap();
        assert!(members.values().any(|cases| !cases.is_empty()));

        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        for suite in suites.values() {
            let files = crate::config::list_sql_files(&suite.sql_dir, &suite.sql_glob).unwrap();
            for file in files
                .iter()
                .chain(&suite.init_sql)
                .chain(&suite.cleanup_sql)
            {
                let source = fs::read_to_string(file).unwrap();
                for (index, line) in source.lines().enumerate() {
                    if crate::parser::parse_meta_line(line, &meta)
                        .is_some_and(|(key, _)| key == "tags")
                    {
                        crate::parser::parse_meta(&[line.to_owned()], &meta).unwrap_or_else(
                            |error| panic!("{}:{}: {error:#}", file.display(), index + 1),
                        );
                    }
                }
            }
        }
    }
}
