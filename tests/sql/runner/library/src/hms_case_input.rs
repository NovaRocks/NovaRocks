// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Read-only binding of the externally prepared HMS input for its closed case.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    path::{Path, PathBuf},
};

#[cfg(test)]
pub(crate) const SUITE: &str = "iceberg-hms";
pub(crate) const CATALOG: &str = "ice_hms";
pub(crate) const CASE: &str = "iceberg_hms_read_only_compatibility";
pub(crate) const KIND: &str = "hms-read-only-compatibility-v1";
const ID: &str = "hms_first_snapshot_id";
const RECEIPT: &str = "hms_prepared_input_receipt";
const BOUND_NAMESPACE: &str = "__hms_input_namespace";
const BOUND_SIBLING: &str = "__hms_input_new_namespace";
const CASE_STEPS: usize = 58;

// Only the explicit prepared input supplies a namespace pair.
pub(crate) fn bound_namespace_mapping(
    variables: &HashMap<String, String>,
) -> Result<Option<BTreeMap<String, String>>> {
    let primary = variables.get(BOUND_NAMESPACE);
    let sibling = variables.get(BOUND_SIBLING);
    if primary.is_none() && sibling.is_none() {
        return Ok(None);
    }
    ensure!(
        variables
            .get("__hms_case_input_kind")
            .is_some_and(|v| v == KIND)
            && variables.get("case_id").is_some_and(|v| v == CASE),
        "HMS bound namespace pair escaped its closed recipe"
    );
    let primary = primary.context("HMS original primary namespace absent")?;
    let sibling = sibling.context("HMS original sibling namespace absent")?;
    require_namespace_pair(primary, sibling)?;
    let family = format!(
        "iru7_{}",
        variables.get("uuid0").context("HMS original UUID absent")?
    );
    Ok(Some(BTreeMap::from([
        (family.clone(), primary.clone()),
        (format!("{family}_new"), sibling.clone()),
    ])))
}

fn require_namespace_pair(primary: &str, sibling: &str) -> Result<()> {
    ensure!(
        primary.starts_with("iru7_")
            && primary.len() > "iru7_".len()
            && primary
                .bytes()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'_')
            && sibling == format!("{primary}_new")
            && sibling.len() <= 63,
        "HMS prepared input requires an iru7_ namespace and its _new sibling"
    );
    Ok(())
}

pub(crate) struct PreparedInput {
    path: PathBuf,
    sha256: String,
    primary: String,
    sibling: String,
    uri: String,
    warehouse: String,
    snapshot: i64,
    locations: BTreeMap<String, String>,
}

impl PreparedInput {
    pub(crate) fn load(path: &Path) -> Result<Self> {
        let path = path
            .canonicalize()
            .with_context(|| format!("read HMS prepared input {}", path.display()))?;
        let bytes = fs::read(&path)?;
        let sha256 = crate::results_record::digest(&bytes);
        let value: Value = serde_json::from_slice(&bytes).context("parse HMS prepared input")?;
        ensure!(
            value["schema"] == "hms-case-input-prepared-v2",
            "unknown HMS prepared input schema"
        );
        let field = |key: &str| -> Result<String> {
            Ok(value[key]
                .as_str()
                .filter(|value| !value.is_empty())
                .with_context(|| format!("HMS prepared input {key} absent"))?
                .into())
        };
        let primary = field("namespace")?;
        let sibling = field("new_namespace")?;
        require_namespace_pair(&primary, &sibling)?;
        let uri = field("hms_uri")?;
        let uri_url = reqwest::Url::parse(&uri).context("invalid HMS service URI")?;
        ensure!(
            uri_url.scheme() == "thrift"
                && uri_url.host_str().is_some()
                && uri_url.port().is_some()
                && uri_url.path().is_empty()
                && uri_url.username().is_empty()
                && uri_url.password().is_none()
                && uri_url.query().is_none()
                && uri_url.fragment().is_none(),
            "HMS service URI must select a thrift host and port"
        );
        let warehouse = field("warehouse")?;
        let warehouse_url = reqwest::Url::parse(&warehouse).context("invalid HMS warehouse URI")?;
        ensure!(
            warehouse_url.scheme() == "s3"
                && warehouse_url.host_str().is_some()
                && !warehouse_url.path().trim_matches('/').is_empty()
                && warehouse_url.port().is_none()
                && warehouse_url.username().is_empty()
                && warehouse_url.password().is_none()
                && warehouse_url.query().is_none()
                && warehouse_url.fragment().is_none(),
            "HMS warehouse must select an S3 bucket and prefix"
        );
        let facts = &value["facts"];
        ensure!(
            facts["prepared"].as_str() == Some(primary.as_str()),
            "HMS observed namespace differs from the prepared primary"
        );
        let append = &facts["first_append"];
        let snapshot = append["snapshot_id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("HMS snapshot is not a positive Int64")?;
        let table_uuid = append["table_uuid"]
            .as_str()
            .filter(|uuid| !uuid.is_empty())
            .context("HMS snapshot table UUID absent")?;
        let timestamp = append["timestamp_ms"]
            .as_i64()
            .filter(|time| *time > 0)
            .context("HMS snapshot timestamp absent")?;
        ensure!(
            facts["v2_table_uuid"].as_str() == Some(table_uuid),
            "HMS first append table UUID differs"
        );
        let snapshots = facts["final_snapshots"]
            .as_array()
            .context("HMS retained snapshots absent")?;
        ensure!(
            snapshots
                .iter()
                .filter(|entry| {
                    entry["timestamp_ms"].as_i64() == Some(timestamp)
                        && entry["snapshot_id"].as_i64() == Some(snapshot)
                })
                .count()
                == 1
                && snapshots.iter().all(|entry| {
                    entry["timestamp_ms"].as_i64().is_some_and(|time| {
                        time > timestamp
                            || (time == timestamp
                                && entry["snapshot_id"].as_i64() == Some(snapshot))
                    })
                }),
            "HMS first append is not the unique earliest retained snapshot"
        );
        let root = format!("{}/iru7/{primary}", warehouse.trim_end_matches('/'));
        let mut locations = BTreeMap::new();
        for version in ["v1", "v2", "v3"] {
            let expected = format!("{root}/{version}");
            ensure!(
                facts["actual_locations"][version].as_str() == Some(expected.as_str()),
                "HMS location observed by Spark for {version} differs from prepared namespace/warehouse"
            );
            locations.insert(version.to_owned(), expected);
        }
        let metadata_prefix = format!("{}/metadata/", locations["v2"]);
        ensure!(
            facts["v2_metadata_location"]
                .as_str()
                .is_some_and(|location| location.starts_with(&metadata_prefix)),
            "HMS current v2 metadata location differs from the prepared table"
        );
        Ok(Self {
            path,
            sha256,
            primary,
            sibling,
            uri,
            warehouse,
            snapshot,
            locations,
        })
    }

    pub(crate) fn check_target(
        &self,
        root: &Path,
        environment: &BTreeMap<String, String>,
    ) -> Result<String> {
        for (key, expected) in self.shell_environment() {
            let actual = std::env::var(key).with_context(|| format!("missing prepared {key}"))?;
            if actual != expected {
                return Err(anyhow::anyhow!("{key} differs from the HMS receipt"))
                    .context(crate::run_inputs::InputCategory("target_mismatch"));
            }
        }
        for key in [
            "NOVA_ENV_COMPOSE_ENV",
            "NOVA_ENV_COMPOSE_FILE",
            "NOVA_ENV_COMPOSE_PROJECT",
            "NOVA_ENV_COMPOSE_NETWORK",
            "NOVAROCKS_SPARK_DEFAULTS",
            "AWS_S3_ENDPOINT",
            "AWS_S3_ACCESS_KEY_ID",
            "AWS_S3_SECRET_ACCESS_KEY",
        ] {
            let original = std::env::var(key).with_context(|| format!("missing prepared {key}"))?;
            if let Some(value) = environment.get(key)
                && value != &original
            {
                return Err(anyhow::anyhow!(
                    "{key} differs from the prepared HMS environment"
                ))
                .context(crate::run_inputs::InputCategory("target_mismatch"));
            }
        }
        let target = crate::run_inputs::client(
            root,
            &[
                "hms",
                "shared",
                self.path.to_str().context("invalid receipt path")?,
                &self.primary,
                &self.sibling,
            ],
            environment,
        )?;
        crate::run_inputs::fingerprint(&(&self.sha256, target))
    }

    pub(crate) fn overlay_variables(&self, variables: &mut HashMap<String, String>) {
        variables.insert("iceberg_hms_uris".into(), self.uri.clone());
        variables.insert("iceberg_hms_warehouse".into(), self.warehouse.clone());
    }

    pub(crate) fn shell_environment(&self) -> [(&'static str, &str); 2] {
        [
            ("NOVAROCKS_ICEBERG_HMS_URI", &self.uri),
            ("NOVAROCKS_ICEBERG_HMS_WAREHOUSE", &self.warehouse),
        ]
    }
}

/// This is intentionally not SqlCase and cannot be passed to control_plan/run_case.
pub(crate) struct Definition {
    path: PathBuf,
    source_sha256: String,
}

#[cfg(test)]
/// A non-executable view for FE catalog ownership only. It cannot become a SqlCase.
pub(crate) struct CatalogDefinitionProjection {
    source: String,
}

#[cfg(test)]
impl CatalogDefinitionProjection {
    pub(crate) fn source(&self) -> &str {
        &self.source
    }
}

impl Definition {
    pub(crate) fn case_id(&self) -> &str {
        CASE
    }
    pub(crate) fn source_digest(&self) -> &str {
        &self.source_sha256
    }

    #[cfg(test)]
    pub(crate) fn catalog_definition_projection(&self) -> Result<CatalogDefinitionProjection> {
        ensure!(
            crate::results_record::hash_file(&self.path)? == self.source_sha256,
            "HMS definition changed before catalog projection"
        );
        let source = fs::read_to_string(&self.path)?;
        // Definition::load has already admitted this exact closed q12 shape.
        // Only its runtime selector is deferred. Catalog/table/column/order uses
        // remain in the symbol-only view; the template is never changed.
        let numeric = "SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 FOR VERSION AS OF ${hms_first_snapshot_id} ORDER BY id;";
        ensure!(
            source.matches(numeric).count() == 1,
            "HMS deferred VERSION use is not exact"
        );
        Ok(CatalogDefinitionProjection {
            source: source.replacen(
                numeric,
                "SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 ORDER BY id;",
                1,
            ),
        })
    }
    pub(crate) fn bind_prepared(
        &self,
        prepared: &PreparedInput,
        variables: &HashMap<String, String>,
        meta: &regex::Regex,
        marker: &regex::Regex,
        writer: &crate::results_record::ResultsWriter,
    ) -> Result<crate::types::SqlCase> {
        let sha = writer.track_file(&prepared.path)?;
        ensure!(
            sha == prepared.sha256,
            "HMS prepared input changed after preflight"
        );
        let (case, expected_add_files_uri) = self.bind_case(prepared, variables, meta, marker)?;
        writer.write(json!({
            "kind": "prepared_input",
            "phase": "bound",
            "case": CASE,
            "path": prepared.path,
            "sha256": sha,
            "source_sha256": self.source_sha256,
            "namespace": prepared.primary,
            "new_namespace": prepared.sibling,
            "snapshot_id": prepared.snapshot,
            "q40_add_files_uri": expected_add_files_uri,
            "warehouse": prepared.warehouse,
            "actual_locations": prepared.locations,
        }))?;
        Ok(case)
    }

    fn bind_case(
        &self,
        prepared: &PreparedInput,
        variables: &HashMap<String, String>,
        meta: &regex::Regex,
        marker: &regex::Regex,
    ) -> Result<(crate::types::SqlCase, String)> {
        let snapshot = prepared.snapshot;
        let mut vars = variables.clone();
        prepared.overlay_variables(&mut vars);
        vars.insert("__hms_case_input_kind".into(), KIND.into());
        vars.insert(BOUND_NAMESPACE.into(), prepared.primary.clone());
        vars.insert(BOUND_SIBLING.into(), prepared.sibling.clone());
        vars.insert(ID.into(), snapshot.to_string());
        vars.insert(
            RECEIPT.into(),
            quote(prepared.path.to_str().context("non UTF8 HMS receipt")?),
        );
        let source = fs::read_to_string(&self.path)?;
        ensure!(
            crate::results_record::digest(source.as_bytes()) == self.source_sha256,
            "HMS definition changed before binding"
        );
        let case =
            crate::parser::load_sql_case_from_source(&self.path, &source, meta, marker, &vars)
                .context("bind the HMS snapshot and exact q40 URI")?
                .context("bound HMS input has no executable case")?;
        ensure!(
            case.steps.len() == CASE_STEPS,
            "bound HMS case changed step count"
        );
        ensure!(
            case.steps[10].meta.result_rows_where
                == vec![("snapshot_id".into(), snapshot.to_string())]
                && case.steps[11]
                    .sql
                    .contains(&format!(" FOR VERSION AS OF {snapshot} ORDER BY id;"))
                && !case
                    .steps
                    .iter()
                    .any(|step| step.sql.contains("${hms_first_snapshot_id}")),
            "HMS snapshot was not fully bound before execution"
        );
        let expected_add_files_uri = format!("{}/data", prepared.locations["v1"]);
        let actual_uri = q40_location(&case.steps[39].sql)?;
        ensure!(
            actual_uri == expected_add_files_uri,
            "bound HMS q40 ADD FILES location {actual_uri} differs from actual prepared v1 data {expected_add_files_uri}"
        );
        Ok((case, expected_add_files_uri))
    }

    pub(crate) fn load(path: &Path, meta: &regex::Regex, marker: &regex::Regex) -> Result<Self> {
        ensure!(
            path.file_stem().and_then(|v| v.to_str()) == Some(CASE),
            "closed HMS input case mismatch"
        );
        let source = fs::read_to_string(path)?;
        let variables = crate::extension_manifest::literal_placeholder_variables(&source);
        let case = crate::parser::load_sql_case_from_file_preserving_placeholders(
            path, meta, marker, &variables,
        )?
        .context("HMS input definition has no steps")?;
        ensure!(
            case.steps.len() == CASE_STEPS && case.sequential,
            "HMS recipe requires its sequential {CASE_STEPS} steps"
        );
        ensure!(
            case.steps[1].sql == "SHOW CATALOGS LIKE 'ice_hms';",
            "HMS definition must observe its preconfigured catalog"
        );
        ensure!(
            case.steps
                .iter()
                .filter(|s| s.sql.trim_start().starts_with("shell:"))
                .count()
                == 4,
            "HMS recipe requires its original shell observations"
        );
        ensure!(
            source.matches("${hms_first_snapshot_id}").count() == 2
                && source.matches("${hms_prepared_input_receipt}").count() == 1,
            "HMS input slots escaped their closed recipe positions"
        );
        ensure!(
            case.steps[10].meta.result_rows_where
                == vec![("snapshot_id".into(), "${hms_first_snapshot_id}".into())]
                && case.steps[10].meta.result_rows_count == Some(1),
            "HMS snapshot identity oracle absent"
        );
        for step in &case.steps {
            ensure!(
                !step.sql.contains("${hms_first_snapshot_id}") || step.query_number == 12,
                "HMS numeric input outside the numeric VERSION step"
            );
            ensure!(
                !step.sql.contains("${hms_prepared_input_receipt}") || step.query_number == 1,
                "HMS receipt input outside the fixed verifier"
            );
        }
        ensure!(
            case.steps[0].sql
                == "shell: python3 \"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-hms/fixture.py\" verify-prepared iru7_${uuid0} --receipt ${hms_prepared_input_receipt}",
            "HMS verifier must be the fixed recipe action"
        );
        ensure!(
            matches!(
                case.steps[10].sql.as_str(),
                "SELECT snapshot_id FROM ice_hms.iru7_${uuid0}.v2$snapshots ORDER BY committed_at LIMIT 1;"
                    | "SELECT snapshot_id FROM ice_hms.iru7_${uuid0}.\"v2$snapshots\" ORDER BY committed_at LIMIT 1;"
            ),
            "HMS metadata observation changed"
        );
        ensure!(
            case.steps[11].sql
                == "SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 FOR VERSION AS OF ${hms_first_snapshot_id} ORDER BY id;",
            "HMS numeric VERSION observation changed"
        );
        Ok(Self {
            path: path.into(),
            source_sha256: crate::results_record::hash_file(path)?,
        })
    }
}

pub(crate) fn add_recipe_names(source: &str, declared: &mut BTreeSet<String>) -> Result<()> {
    let re = regex::Regex::new(r"verify-prepared\s+(iru7_[A-Za-z0-9_${}]+)\s+--receipt")?;
    let captures = re
        .captures(source)
        .context("closed HMS recipe has no fixed verifier namespace")?;
    declared.insert(captures[1].into());
    declared.insert(format!("{}_new", &captures[1]));
    Ok(())
}
struct TrinoAddFilesLocation {
    table: novarocks_sql_parser::ast::ObjectName,
    literal: novarocks_sql_parser::ast::Literal,
    offset: usize,
}

fn trino_add_files_location(sql: &str) -> Result<Option<TrinoAddFilesLocation>> {
    use novarocks_sql_parser::ast::{CallArgument, Expr, LiteralKind, TrinoStatement};
    use novarocks_sql_parser::parser;
    let framed = parser::frame_statements(sql)?;
    let [frame] = framed.as_slice() else {
        return Ok(None);
    };
    if frame.lexical_failure.is_some() {
        return Ok(None);
    }
    let snippet = &sql[frame.source.start()..frame.source.end()];
    let Ok(TrinoStatement::TableExecute(command)) = parser::parse_statement(snippet) else {
        return Ok(None);
    };
    if command.procedure_name.quoted
        || !command
            .procedure_name
            .value
            .eq_ignore_ascii_case("add_files")
    {
        return Ok(None);
    }
    let [
        CallArgument {
            name: Some(name),
            value: Expr::Literal(location),
            ..
        },
    ] = command.arguments.as_slice()
    else {
        anyhow::bail!("bound HMS add_files requires its single named URI argument");
    };
    ensure!(
        !name.quoted
            && name.value.eq_ignore_ascii_case("location")
            && command.selection.is_none()
            && matches!(location.kind, LiteralKind::String(_)),
        "bound HMS add_files lost its exact string location"
    );
    Ok(Some(TrinoAddFilesLocation {
        table: command.table.name,
        literal: location.clone(),
        offset: frame.source.start(),
    }))
}

pub(crate) fn bind_trino_q40_uri(
    source: &str,
    warehouse: &str,
    catalog: &str,
    original: &str,
    mapped: &str,
) -> Result<(usize, usize, String)> {
    use novarocks_sql_parser::ast::LiteralKind;
    static MARKERS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").expect("observation marker regex")
    });
    let case = crate::parser::frame_case_source(source, &MARKERS)?;
    let (number, range) = case
        .sections
        .get(39)
        .context("bound HMS q40 scope absent")?;
    ensure!(
        *number == 40,
        "bound HMS q40 scope escaped its original step"
    );
    let location = trino_add_files_location(&source[range.clone()])?
        .context("bound HMS q40 ADD FILES absent")?;
    let actual = location.table.parts.iter().map(|part| part.value.as_str());
    ensure!(
        actual.eq([catalog, mapped, "v2"]),
        "bound HMS q40 table differs from its original target"
    );
    let warehouse = warehouse.trim_end_matches('/');
    let LiteralKind::String(value) = &location.literal.kind else {
        anyhow::bail!("bound HMS q40 location is not a string literal");
    };
    let original_uri = format!("{warehouse}/iru7/{original}/v1/data");
    ensure!(
        value == &original_uri,
        "bound HMS q40 location {value} differs from original warehouse and v1 data {original_uri}"
    );
    let start = range.start + location.offset + location.literal.span.start();
    let end = range.start + location.offset + location.literal.span.end();
    Ok((
        start,
        end,
        quote(&format!("{warehouse}/iru7/{mapped}/v1/data")),
    ))
}

fn q40_location(sql: &str) -> Result<String> {
    let location = trino_add_files_location(sql)?
        .context("bound HMS q40 lost its exact ADD FILES statement")?;
    let novarocks_sql_parser::ast::LiteralKind::String(uri) = location.literal.kind else {
        anyhow::bail!("bound HMS q40 location is not a string literal");
    };
    Ok(uri)
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;
    const TEMPLATE: &str = include_str!(
        "../../../correctness/iceberg-hms/sql/iceberg_hms_read_only_compatibility.sql"
    );
    fn definition(source: &str) -> (tempfile::TempDir, Result<Definition>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(format!("{CASE}.sql"));
        fs::write(&path, source).unwrap();
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let result = Definition::load(&path, &meta, &marker);
        (dir, result)
    }
    #[test]
    fn hms_definition_loads_without_running_the_fixture() {
        let (dir, result) = definition(TEMPLATE);
        assert_eq!(result.unwrap().case_id(), CASE);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        assert!(!dir.path().join("tests/sql/.runtime").exists());
    }
    #[test]
    fn hms_catalog_projection_preserves_ownership_uses_without_binding_a_snapshot() {
        let (dir, definition) = definition(TEMPLATE);
        let definition = definition.unwrap();
        let view = definition.catalog_definition_projection().unwrap();
        assert_eq!(
            fs::read_to_string(dir.path().join(format!("{CASE}.sql"))).unwrap(),
            TEMPLATE
        );
        assert!(TEMPLATE.contains("FOR VERSION AS OF ${hms_first_snapshot_id}"));
        assert!(
            view.source()
                .contains("SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 ORDER BY id;")
        );
        assert!(
            !view
                .source()
                .contains("FOR VERSION AS OF ${hms_first_snapshot_id}")
        );
        assert!(view.source().contains("SHOW CATALOGS LIKE 'ice_hms';"));
    }
    #[test]
    fn hms_definition_rejects_receipt_or_numeric_slot_escape_before_production() {
        let bad = TEMPLATE.replace(
            "SELECT COUNT(*) AS snapshots",
            "SELECT '${hms_first_snapshot_id}', COUNT(*) AS snapshots",
        );
        let (dir, result) = definition(&bad);
        assert!(result.is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        let bad = TEMPLATE.replace("-- @result_rows_count=1\n", "");
        assert!(definition(&bad).1.is_err());
        let numeric_version = "v2 FOR VERSION AS OF ${hms_first_snapshot_id} ORDER BY id;";
        let escaped = [
            (
                "numeric slot used as an identifier",
                TEMPLATE.replace(numeric_version, "v2_${hms_first_snapshot_id} ORDER BY id;"),
            ),
            (
                "numeric slot moved from its exact row selector into text control",
                TEMPLATE.replace(
                    "-- @result_rows_where=snapshot_id=${hms_first_snapshot_id}",
                    "-- @result_contains=${hms_first_snapshot_id}",
                ),
            ),
            (
                "receipt slot moved from the fixed verifier into text control",
                TEMPLATE
                    .replace(
                        "--receipt ${hms_prepared_input_receipt}",
                        "--receipt 'invalid-test-only-receipt'",
                    )
                    .replace(
                        "-- @result_contains=HMS_PREPARE_OK",
                        "-- @result_contains=${hms_prepared_input_receipt}",
                    ),
            ),
            (
                "malformed static control metadata",
                TEMPLATE.replace(
                    "-- @result_rows_count=1",
                    "-- @result_rows_count=not-an-integer",
                ),
            ),
        ];
        for (label, source) in escaped {
            // Keep slot counts exact: these failures must not merely exercise
            // the duplicate-slot-count check, and only the pure definition has been read.
            assert_eq!(
                source.matches("${hms_first_snapshot_id}").count(),
                2,
                "{label}"
            );
            assert_eq!(
                source.matches("${hms_prepared_input_receipt}").count(),
                1,
                "{label}"
            );
            let (directory, rejected) = definition(&source);
            assert!(rejected.is_err(), "accepted {label}");
            assert_eq!(
                fs::read_dir(directory.path()).unwrap().count(),
                1,
                "{label}"
            );
            assert!(
                !directory
                    .path()
                    .join("tests/sql/.runtime/hms-evidence")
                    .exists()
            );
        }
    }
    #[test]
    fn hms_case_input_manifest_is_closed_and_resource_free() {
        let m = crate::suite_manifest::SuiteManifest::parse(
            "[conditions]\nexplicit_only=true\ncase_input='hms-read-only-compatibility-v1'\nheavy={reason='fixture',detail='fixed HMS fixture input'}",
        )
        .unwrap();
        assert_eq!(
            m.conditions.case_input,
            Some(crate::suite_manifest::CaseInputRecipe::HmsReadOnlyCompatibilityV1)
        );
        assert!(
            crate::suite_manifest::SuiteManifest::parse(
                "[conditions]\nexplicit_only=true\ncase_input='capture-shell'\nheavy={reason='fixture',detail='fixed HMS fixture input'}"
            )
            .is_err()
        );
        assert!(
            crate::suite_manifest::SuiteManifest::parse(
                "[conditions]\ncase_input='hms-read-only-compatibility-v1'"
            )
            .unwrap()
            .conditions
            .resolve(None, Path::new("suite.toml"), CASE)
            .validate_declarations()
            .is_err()
        );
    }

    fn prepared_value() -> Value {
        let root = "s3://fixture/shared/hms/iru7/iru7_owned";
        let snapshot = 4018151980747658674i64;
        json!({
            "schema": "hms-case-input-prepared-v2",
            "namespace": "iru7_owned",
            "new_namespace": "iru7_owned_new",
            "hms_uri": "thrift://127.0.0.1:28005",
            "warehouse": "s3://fixture/shared/hms",
            "facts": {
                "prepared": "iru7_owned",
                "first_append": {"snapshot_id": snapshot, "timestamp_ms": 2, "table_uuid": "uuid"},
                "v2_table_uuid": "uuid",
                "final_snapshots": [
                    {"snapshot_id": 7, "timestamp_ms": 3},
                    {"snapshot_id": snapshot, "timestamp_ms": 2},
                ],
                "actual_locations": {"v1": format!("{root}/v1"), "v2": format!("{root}/v2"), "v3": format!("{root}/v3")},
                "v2_metadata_location": format!("{root}/v2/metadata/00003-uuid.metadata.json"),
            },
        })
    }

    fn binding_variables() -> HashMap<String, String> {
        let mut variables = crate::extension_manifest::literal_placeholder_variables(TEMPLATE);
        variables.insert(
            "suite_run_id".into(),
            "nr_scratch_1793352066131_5547f5050f68e39fc7e1f891835f3da1".into(),
        );
        variables.insert(format!("__case_ordinal.{CASE}"), "0".into());
        variables
    }

    fn write_prepared(path: &Path, value: &Value) {
        fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
    }

    #[test]
    fn explicit_prepared_input_binds_the_original_snapshot_uri_namespace_and_cleanup() {
        let (directory, definition) = definition(TEMPLATE);
        let definition = definition.unwrap();
        let receipt = directory.path().join("prepared.json");
        write_prepared(&receipt, &prepared_value());
        let prepared = PreparedInput::load(&receipt).unwrap();
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let (case, expected_uri) = definition
            .bind_case(&prepared, &binding_variables(), &meta, &marker)
            .unwrap();
        let family = format!("iru7_{}", case.expected_variables["uuid0"]);
        assert_eq!(case.namespace_rewrites[&family], "iru7_owned");
        assert_eq!(
            case.namespace_rewrites[&format!("{family}_new")],
            "iru7_owned_new"
        );
        assert_eq!(case.steps.len(), CASE_STEPS);
        assert_eq!(case.steps[0].meta.result_contains, ["HMS_PREPARE_OK"]);
        assert!(case.steps[0].sql.contains(prepared.path.to_str().unwrap()));
        assert!(case.steps[0].sql.contains("--new-namespace iru7_owned_new"));
        assert_eq!(
            case.steps[10].meta.result_rows_where,
            vec![("snapshot_id".into(), "4018151980747658674".into())]
        );
        assert!(
            case.steps[11]
                .sql
                .contains(" FOR VERSION AS OF 4018151980747658674 ORDER BY id;")
        );
        assert_eq!(
            expected_uri,
            "s3://fixture/shared/hms/iru7/iru7_owned/v1/data"
        );
        assert_eq!(q40_location(&case.steps[39].sql).unwrap(), expected_uri);
        assert!(
            case.steps[39]
                .sql
                .contains("ALTER TABLE ice_hms.iru7_owned.v2")
        );
        assert_eq!(case.steps[52].meta.result_contains, ["INVENTORY_UNCHANGED"]);
        assert!(case.steps[CASE_STEPS - 1].meta.cleanup);
        assert!(
            case.steps[CASE_STEPS - 1]
                .sql
                .contains("cleanup iru7_owned --new-namespace iru7_owned_new")
        );
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
    }

    #[test]
    fn prepared_input_rejects_mismatched_locations_names_and_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let receipt = directory.path().join("prepared.json");
        for (pointer, bad) in [
            ("/new_namespace", json!("iru7_foreign")),
            ("/hms_uri", json!("https://127.0.0.1:28005")),
            ("/facts/actual_locations/v1", json!("s3://fixture/wrong/v1")),
            ("/facts/first_append/snapshot_id", json!(0)),
            ("/facts/final_snapshots/0/timestamp_ms", json!(2)),
        ] {
            let mut value = prepared_value();
            *value.pointer_mut(pointer).unwrap() = bad;
            write_prepared(&receipt, &value);
            assert!(PreparedInput::load(&receipt).is_err(), "accepted {pointer}");
        }
    }

    #[test]
    fn prepared_binding_rejects_a_changed_q40_uri() {
        let changed = TEMPLATE.replace("/v1/data');", "/v2/data');");
        assert_ne!(TEMPLATE, changed);
        let (directory, definition) = definition(&changed);
        let receipt = directory.path().join("prepared.json");
        write_prepared(&receipt, &prepared_value());
        let prepared = PreparedInput::load(&receipt).unwrap();
        let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
        let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
        let bound = definition
            .unwrap()
            .bind_case(&prepared, &binding_variables(), &meta, &marker);
        let Err(error) = bound else {
            panic!("bound a changed q40 URI")
        };
        assert!(format!("{error:#}").contains("q40 location"));
    }
}
