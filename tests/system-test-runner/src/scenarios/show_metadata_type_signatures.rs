// SPDX-License-Identifier: Apache-2.0

use super::result_delivery_support::await_idle;
use crate::scenario::ScenarioFeatures;
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{Scenario, ScenarioContext, ScenarioDeclaration, ScenarioLaunchConfig},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::RoleTarget;
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

pub(super) struct ShowMetadataTypeSignatures;

const WORKERS: usize = 3;
const PAUSED_CATALOG: &str = "trc7_paused_paimon";

impl Scenario for ShowMetadataTypeSignatures {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("trino.protocol")
    }

    fn name(&self) -> &'static str {
        "trino-protocol/show-metadata-type-signatures"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!()).with_workers(WORKERS)
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let warehouse = root.join("paused-paimon");
        let catalogs = [RoleCatalogFixture {
            name: PAUSED_CATALOG.into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "paimon".into()),
                ("paimon.catalog.type".into(), "filesystem".into()),
                (
                    "warehouse".into(),
                    format!("file://{}", warehouse.display()),
                ),
            ]),
            extension: None,
            trino_compatible: false,
        }];
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("show-fe"), &catalogs)?;
        let be = PreparedRoleCatalogDirectory::prepare(&root.join("show-be"), &[])?;
        let mut launch = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::AllBe);
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "SHOW coverage requires 1FE+3BE"
        );
        let epoch = Instant::now();
        await_idle(context, "trino", "before", epoch)?;
        let actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &context.scenario_root().join("trino-http"),
        )?;
        probe_show_signatures(&actor)?;
        probe_number_signatures(&actor)?;
        context.action(
            "verified raw SHOW signatures, NUMBER capability, paused connector and terminal pages",
        );
        await_idle(context, "trino", "after", epoch)?;
        Ok(())
    }
}

fn probe_show_signatures(actor: &TrinoClient) -> Result<()> {
    let (catalogs, catalog_rows) = query(actor, "SHOW CATALOGS")?;
    ensure!(catalogs[0]["name"] == "Catalog");
    ensure!(catalog_rows.iter().any(|row| row[0] == PAUSED_CATALOG));
    check_widths(&catalogs, &catalog_rows)?;
    let (filtered_catalogs, rows) = query(actor, "SHOW CATALOGS LIKE 'system'")?;
    ensure!(rows == [serde_json::json!(["system"])]);
    ensure!(filtered_catalogs == catalogs);
    let (empty_catalogs, rows) = query(actor, "SHOW CATALOGS LIKE 'missing_trc7_catalog'")?;
    ensure!(rows.is_empty() && empty_catalogs == catalogs);

    for (full, filter) in [
        ("SHOW FUNCTIONS", "SHOW FUNCTIONS LIKE 'abs'"),
        ("SHOW SESSION", "SHOW SESSION LIKE 'missing_trc7_property'"),
    ] {
        let (columns, rows) = query(actor, full)?;
        ensure!(!rows.is_empty(), "{full} produced no visible candidates");
        check_widths(&columns, &rows)?;
        if full == "SHOW FUNCTIONS" {
            check_public_forms(&rows)?;
        }
        let (filtered, _) = query(actor, filter)?;
        ensure!(
            filtered == columns,
            "{filter} changed the candidate type signatures"
        );
    }
    let (_, rows) = query(actor, "SHOW FUNCTIONS LIKE 'current_groups'")?;
    let matches = rows
        .iter()
        .filter(|row| row[0] == "current_groups")
        .collect::<Vec<_>>();
    ensure!(
        matches.len() == 1,
        "Unexpected current_groups overloads: {rows:?}"
    );
    let row = matches[0];
    ensure!(
        row[1] == "array(varchar)" && row[2] == "" && row[3] == "scalar" && row[4] == true,
        "Invalid current_groups signature: {row:?}"
    );
    let (columns, rows) = query(
        actor,
        "SHOW FUNCTIONS FROM missing_trc7_catalog.some_schema",
    )?;
    ensure!(rows.is_empty() && columns.len() == 6);
    for (ordinal, column) in columns.iter().enumerate() {
        let expected = if ordinal == 4 {
            serde_json::json!({"rawType": "boolean", "arguments": []})
        } else {
            serde_json::json!({
                "rawType": "varchar",
                "arguments": [{"kind": "LONG", "value": i32::MAX}],
            })
        };
        ensure!(column["typeSignature"] == expected, "{column}");
    }

    let (columns, rows) = query(actor, "SHOW TABLES FROM system.information_schema")?;
    ensure!(columns[0]["name"] == "Table");
    ensure!(
        rows == ["columns", "schemata", "tables", "views"].map(|name| serde_json::json!([name]))
    );

    let (columns, rows) = query(actor, "SHOW FUNCTIONS FROM system.builtin")?;
    ensure!(rows.iter().all(|row| row[3] == "table"));
    if !rows.is_empty() {
        check_widths(&columns, &rows)?;
    }

    let pages = actor.execute(&format!("SHOW SCHEMAS FROM {PAUSED_CATALOG}"))?;
    let final_page = pages
        .last()
        .context("paused catalog omitted its terminal page")?
        .json()?;
    ensure!(
        final_page["error"]["errorName"] == "NOT_SUPPORTED",
        "{final_page}"
    );
    ensure!(final_page.get("nextUri").is_none());
    Ok(())
}

fn check_scalar_forms(rows: &[Value]) -> Result<()> {
    // Trino 484 emits duplicate alias rows. NovaRocks publishes each spelling once.
    let expected = [
        ("current_timezone", "", "varchar"),
        ("human_readable_seconds", "double", "varchar"),
        ("is_json_scalar", "json", "boolean"),
        ("is_json_scalar", "varchar(x)", "boolean"),
        ("json_array_contains", "json, bigint", "boolean"),
        ("json_array_contains", "json, boolean", "boolean"),
        ("json_array_contains", "json, double", "boolean"),
        ("json_array_contains", "json, varchar(x)", "boolean"),
        ("json_array_contains", "varchar(x), bigint", "boolean"),
        ("json_array_contains", "varchar(x), boolean", "boolean"),
        ("json_array_contains", "varchar(x), double", "boolean"),
        ("json_array_contains", "varchar(x), varchar(y)", "boolean"),
        ("json_array_get", "json, bigint", "json"),
        ("json_array_get", "varchar(x), bigint", "json"),
        ("json_array_length", "json", "bigint"),
        ("json_array_length", "varchar(x)", "bigint"),
        ("json_extract_scalar", "json, jsonpath", "varchar"),
        ("json_extract_scalar", "varchar(x), jsonpath", "varchar(x)"),
        ("json_size", "json, jsonpath", "bigint"),
        ("json_size", "varchar(x), jsonpath", "bigint"),
        ("millisecond", "interval day to second", "bigint"),
        ("millisecond", "time(p)", "bigint"),
        ("millisecond", "time(p) with time zone", "bigint"),
        ("millisecond", "timestamp(p)", "bigint"),
        ("millisecond", "timestamp(p) with time zone", "bigint"),
        (
            "parse_duration",
            "varchar(x)",
            "interval day(9) to second(6)",
        ),
        ("timezone", "time(p) with time zone", "varchar"),
        ("timezone", "timestamp(p) with time zone", "varchar"),
        ("timezone_hour", "time(p) with time zone", "bigint"),
        ("timezone_hour", "timestamp(p) with time zone", "bigint"),
        ("timezone_minute", "time(p) with time zone", "bigint"),
        ("timezone_minute", "timestamp(p) with time zone", "bigint"),
        ("to_milliseconds", "interval day(q) to second(r)", "bigint"),
        ("year_of_week", "date", "bigint"),
        ("year_of_week", "timestamp(p)", "bigint"),
        ("year_of_week", "timestamp(p) with time zone", "bigint"),
        ("yow", "date", "bigint"),
        ("yow", "timestamp(p)", "bigint"),
        ("yow", "timestamp(p) with time zone", "bigint"),
    ];
    let mut actual = Vec::new();
    for row in rows {
        let name = row[0].as_str().context("SHOW FUNCTIONS name")?;
        if expected.iter().any(|(target, _, _)| *target == name) {
            ensure!(
                row[3] == "scalar" && row[4] == true,
                "Unexpected scalar function metadata: {row}"
            );
            actual.push((
                name,
                row[2].as_str().context("scalar function arguments")?,
                row[1].as_str().context("scalar function result")?,
            ));
        }
    }
    actual.sort_unstable();
    ensure!(
        actual == expected,
        "Unexpected public scalar forms: {actual:?}"
    );
    Ok(())
}

fn check_public_forms(rows: &[Value]) -> Result<()> {
    check_scalar_forms(rows)?;
    for (name, argument, result) in [
        ("bitwise_and_agg", "bigint", "bigint"),
        ("bitwise_or_agg", "bigint", "bigint"),
        ("bitwise_xor_agg", "bigint", "bigint"),
        ("histogram", "T", "map(T,bigint)"),
        ("map_union", "map(K,V)", "map(K,V)"),
        ("multimap_agg", "K, V", "map(K,array(V))"),
        ("checksum", "T", "varbinary"),
    ] {
        let mut matches = rows.iter().filter(|row| row[0] == name);
        let row = matches.next().with_context(|| format!("Missing {name}"))?;
        ensure!(
            matches.next().is_none()
                && row[1] == result
                && row[2] == argument
                && row[3] == "aggregate"
                && row[4] == true,
            "Expected one deterministic aggregate {name}({argument}) returning {result}, got {row}"
        );
    }
    for (name, forms) in [
        (
            "geometric_mean",
            &[("bigint", "double"), ("double", "double"), ("real", "real")][..],
        ),
        (
            "skewness",
            &[("bigint", "double"), ("double", "double")][..],
        ),
        (
            "kurtosis",
            &[("bigint", "double"), ("double", "double")][..],
        ),
        (
            "regr_slope",
            &[("double, double", "double"), ("real, real", "real")][..],
        ),
        (
            "regr_intercept",
            &[("double, double", "double"), ("real, real", "real")][..],
        ),
    ] {
        let actual = rows.iter().filter(|row| row[0] == name).collect::<Vec<_>>();
        ensure!(
            actual.len() == forms.len(),
            "Unexpected overload count for {name}: {actual:?}"
        );
        for &(args, result) in forms {
            ensure!(
                actual.iter().any(|row| row[1] == result
                    && row[2] == args
                    && row[3] == "aggregate"
                    && row[4] == true),
                "Missing deterministic aggregate {name}({args}) returning {result}: {actual:?}"
            );
        }
    }
    for (name, args, result) in [
        ("count", "", "bigint"),
        (
            "format_datetime",
            "timestamp(p) with time zone, varchar(x)",
            "varchar",
        ),
        ("format_datetime", "timestamp(p), varchar(x)", "varchar"),
        ("from_iso8601_date", "varchar(x)", "date"),
        (
            "from_iso8601_timestamp",
            "varchar(x)",
            "timestamp(3) with time zone",
        ),
        (
            "from_iso8601_timestamp_nanos",
            "varchar(x)",
            "timestamp(9) with time zone",
        ),
        (
            "from_unixtime_nanos",
            "bigint",
            "timestamp(9) with time zone",
        ),
        (
            "from_unixtime_nanos",
            "decimal(p,s)",
            "timestamp(9) with time zone",
        ),
        (
            "parse_datetime",
            "varchar(x), varchar(y)",
            "timestamp(3) with time zone",
        ),
        ("to_iso8601", "date", "varchar(16)"),
        ("to_iso8601", "timestamp(p)", "varchar(n)"),
        ("to_iso8601", "timestamp(p) with time zone", "varchar(n)"),
        ("count", "T", "bigint"),
        ("json_scalar", "varchar(x)", "json"),
        ("json_scalar", "decimal(p,s)", "json"),
        ("approx_percentile", "bigint, double, double", "bigint"),
        ("is_nan", "real", "boolean"),
        ("is_nan", "double", "boolean"),
        ("is_nan", "number", "boolean"),
    ] {
        ensure!(
            rows.iter()
                .filter(|row| row[0] == name && row[2] == args && row[1] == result)
                .count()
                == 1,
            "Expected one public form of {name}({args}) returning {result}"
        );
    }
    for row in rows {
        let name = row[0].as_str().context("SHOW FUNCTIONS name")?;
        let args = row[2].as_str().context("SHOW FUNCTIONS argument types")?;
        ensure!(
            !matches!(name, "cosh" | "version" | "format" | "assert_true"),
            "Unexpected public function {name}({args})"
        );
        if name == "approx_percentile" {
            ensure!(
                args.split(", ").count() < 4,
                "Declared-only percentile became public: {args}"
            );
        }
        if name == "is_nan" {
            ensure!(
                matches!(args, "real" | "double" | "number"),
                "Unexpected public specialization: {args}"
            );
        }
    }
    Ok(())
}

fn probe_number_signatures(actor: &TrinoClient) -> Result<()> {
    use serde_json::json;

    let sql = "SELECT NUMBER '1.5' AS n, CAST(ROW(NUMBER '1.5') AS ROW(v NUMBER)) AS r, \
               ARRAY[NUMBER '1.5', NULL] AS a, \
               MAP(ARRAY['x'], ARRAY[NUMBER '1.5']) AS m, CAST(NULL AS NUMBER) AS z";
    let capable = actor.with_session(&[("x-trino-client-capabilities", "NUMBER")]);
    let digits = "9".repeat(210);
    let selected = format!(
        "SELECT json_format(x), json_extract_scalar(x, '$'), CAST(x AS NUMBER), x = json_parse('{digits}') \
         FROM (VALUES json_array_get('[{digits}]', 0)) t(x)"
    );
    for (client, leaf_name) in [(actor, "varchar"), (&capable, "number")] {
        let (columns, rows) = query(client, sql)?;
        let leaf = json!({"rawType": leaf_name, "arguments": []});
        let key = json!({"rawType": "varchar", "arguments": [{"kind": "LONG", "value": 1}]});
        let expected = [
            ("n", leaf_name.to_owned(), leaf.clone()),
            (
                "r",
                format!("row(v {leaf_name})"),
                json!({"rawType": "row", "arguments": [{"kind": "NAMED_TYPE", "value": {
                    "fieldName": {"name": "v"}, "typeSignature": leaf.clone()
                }}]}),
            ),
            (
                "a",
                format!("array({leaf_name})"),
                json!({"rawType": "array", "arguments": [{"kind": "TYPE", "value": leaf.clone()}]}),
            ),
            (
                "m",
                format!("map(varchar(1), {leaf_name})"),
                json!({"rawType": "map", "arguments": [
                    {"kind": "TYPE", "value": key}, {"kind": "TYPE", "value": leaf.clone()}
                ]}),
            ),
            ("z", leaf_name.to_owned(), leaf.clone()),
        ];
        ensure!(columns.len() == expected.len(), "{columns:?}");
        for (column, (name, ty, signature)) in columns.into_iter().zip(expected) {
            ensure!(column["name"] == name && column["type"] == ty, "{column}");
            ensure!(column["typeSignature"] == signature, "{column}");
        }
        ensure!(
            rows == [json!(["1.5", ["1.5"], ["1.5", null], {"x": "1.5"}, null])],
            "{rows:?}"
        );

        // A NUMBER rendered for a client without the capability has a bare
        // varchar signature, unlike the unbounded SQL VARCHAR beside it.
        let (columns, rows) = query(client, &selected)?;
        ensure!(columns.len() == 4, "{columns:?}");
        ensure!(
            columns[2]["type"] == leaf_name && columns[2]["typeSignature"] == leaf,
            "{columns:?}"
        );
        ensure!(
            rows == [json!([digits, digits, "1E+210", true])],
            "{rows:?}"
        );

        let (columns, rows) = query(
            client,
            r#"SELECT CAST(JSON 'null' AS NUMBER), CAST(JSON 'true' AS NUMBER),
                      CAST(JSON 'false' AS NUMBER), CAST(JSON '" 42.0 "' AS NUMBER),
                      CAST(JSON '1.50' AS NUMBER), TRY_CAST(JSON '{}' AS NUMBER),
                      CAST(json_array_get(json_array(REAL '1.2'), 0) AS NUMBER),
                      CAST(json_array_get(json_array(DOUBLE '1.2'), 0) AS NUMBER)"#,
        )?;
        ensure!(
            columns.len() == 8
                && columns
                    .iter()
                    .all(|c| c["type"] == leaf_name && c["typeSignature"] == leaf),
            "{columns:?}"
        );
        ensure!(
            rows == [json!([null, "1", "0", "42", "1.5", null, "1.2", "1.2"])],
            "{rows:?}"
        );
    }
    Ok(())
}

fn check_widths(columns: &[Value], rows: &[Value]) -> Result<()> {
    for (ordinal, column) in columns.iter().enumerate() {
        let signature = &column["typeSignature"];
        if signature["rawType"] != "varchar" {
            ensure!(signature["rawType"] == "boolean");
            continue;
        }
        let width = rows
            .iter()
            .map(|row| {
                row[ordinal]
                    .as_str()
                    .map(|text| text.chars().count())
                    .context("SHOW text column contains a non-string")
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .max()
            .context("missing full candidate rows")?;
        let arguments = signature["arguments"]
            .as_array()
            .context("missing varchar signature arguments")?;
        ensure!(arguments.len() == 1 && arguments[0]["kind"] == "LONG");
        ensure!(
            arguments[0]["value"].as_u64() == Some(width as u64),
            "{column}"
        );
    }
    Ok(())
}

pub(super) fn query(actor: &TrinoClient, sql: &str) -> Result<(Vec<Value>, Vec<Value>)> {
    let pages = actor.execute(sql)?;
    let terminal = pages.last().context("query omitted its terminal page")?;
    ensure!(
        terminal.next_uri()?.is_none(),
        "{sql} did not finish at its last page"
    );
    let final_json = terminal.assert_success()?;
    ensure!(final_json["stats"]["state"] == "FINISHED", "{final_json}");
    let mut columns = None;
    let mut rows = Vec::new();
    for page in pages {
        let json = page.assert_success()?;
        if let Some(actual_columns) = json["columns"].as_array() {
            let frozen = columns.get_or_insert_with(|| actual_columns.clone());
            ensure!(
                frozen == actual_columns,
                "{sql} changed its returned column signatures"
            );
        }
        if let Some(page_rows) = json["data"].as_array() {
            rows.extend(page_rows.iter().cloned());
        }
    }
    Ok((columns.unwrap_or_default(), rows))
}
