// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Closed, runner-owned assertions over one completed EXPLAIN COSTS response.
//! Inputs are fixture policy and immutable display facts, never catalog reads.

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryStatsContract {
    tables: Vec<TableContract>,
    broadcast: BroadcastContract,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableContract {
    table_suffix: String,
    rows: u64,
    confidence: Confidence,
    source: Source,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum Confidence {
    Measured,
    Exact,
    Estimated,
    Fallback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum Source {
    IcebergManifest,
    IcebergPuffin,
    ManagedLakeMetadata,
    StarRocksTableMetadata,
    ConnectorEstimate,
    Derived,
    Fallback,
    TestFixture,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BroadcastContract {
    distribution: String,
    join_kind: String,
    verdict: String,
    policy: String,
    build_side: String,
    build_bytes: f64,
    grounded_bytes: GroundedBytes,
    limit_bytes: u64,
    costing_workers: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
enum GroundedBytes {
    #[serde(rename = "none")]
    Unknown,
    #[serde(untagged)]
    Known(f64),
}

impl QueryStatsContract {
    pub fn parse(raw: &str) -> Result<Self> {
        let parsed: Self =
            serde_json::from_str(raw).context("invalid @query_stats_contract JSON")?;
        parsed.validate()?;
        Ok(parsed)
    }

    fn validate(&self) -> Result<()> {
        let mut labels = BTreeSet::new();
        for table in &self.tables {
            ensure!(
                !table.table_suffix.is_empty()
                    && !table.table_suffix.chars().any(char::is_whitespace),
                "table_suffix must be a nonempty unambiguous label suffix"
            );
            ensure!(labels.insert(&table.table_suffix), "duplicate table_suffix");
        }
        let expected = &self.broadcast;
        ensure!(
            expected.distribution == "BROADCAST"
                && matches!(
                    expected.join_kind.as_str(),
                    "INNER"
                        | "LEFT OUTER"
                        | "LEFT SEMI"
                        | "LEFT ANTI"
                        | "NULL AWARE LEFT MARK"
                        | "NULL AWARE LEFT ANTI"
                ),
            "invalid broadcast join"
        );
        ensure!(
            matches!(
                expected.verdict.as_str(),
                "feasible" | "forced" | "required"
            ),
            "unknown broadcast verdict"
        );
        ensure!(
            matches!(
                expected.policy.as_str(),
                "AUTOMATIC" | "PARTITIONED" | "BROADCAST"
            ),
            "unknown distribution policy"
        );
        ensure!(
            matches!(expected.build_side.as_str(), "left" | "right"),
            "invalid build side"
        );
        ensure!(
            expected.costing_workers > 0,
            "costing_workers must be positive"
        );
        ensure!(
            expected.build_bytes.is_finite() && expected.build_bytes >= 0.,
            "invalid build size"
        );
        if let GroundedBytes::Known(bytes) = expected.grounded_bytes {
            ensure!(bytes.is_finite() && bytes >= 0., "invalid grounded size");
        }
        if expected.verdict == "feasible" {
            ensure!(
                matches!(expected.grounded_bytes,GroundedBytes::Known(n) if n <= expected.limit_bytes as f64),
                "automatic broadcast requires a grounded size within the limit"
            );
        }
        Ok(())
    }

    /// Reject unsupported statements before the runner executes a fixture step.
    pub fn validate_sql(&self, sql: &str) -> Result<()> {
        use novarocks_sql_parser::ast::{
            Expr, LiteralKind, TrinoExplainFormat, TrinoExplainOptionKind, TrinoExplainType,
            TrinoStatement,
        };
        let pieces = crate::session::split_trino_sql_statements(sql)?;
        let [piece] = pieces.as_slice() else {
            bail!("@query_stats_contract requires exactly one physical EXPLAIN COSTS query");
        };
        let statement = novarocks_sql_parser::parser::parse_statement(piece)?;
        let TrinoStatement::Explain(explain) = statement else {
            bail!("@query_stats_contract requires exactly one physical EXPLAIN COSTS query");
        };
        let TrinoStatement::Query(query) = explain.statement.as_ref() else {
            bail!("@query_stats_contract requires exactly one physical EXPLAIN COSTS query");
        };
        let costs = query.session_properties.iter().any(|property| {
            let [name] = property.name.parts.as_slice() else { return false };
            name.value.eq_ignore_ascii_case("novarocks_explain_detail")
                && matches!(&property.value, Expr::Literal(value)
                    if matches!(&value.kind, LiteralKind::String(level) if level.eq_ignore_ascii_case("COSTS")))
        });
        ensure!(
            costs
                && explain.options.iter().all(|option| matches!(
                    option.kind,
                    TrinoExplainOptionKind::Type(TrinoExplainType::Distributed)
                        | TrinoExplainOptionKind::Format(TrinoExplainFormat::Text)
                )),
            "@query_stats_contract requires exactly one physical EXPLAIN COSTS query"
        );
        Ok(())
    }

    pub fn verify(&self, sql: &str, response: &str) -> Result<()> {
        self.validate_sql(sql)?;
        let mut tables = Vec::new();
        let mut refs = BTreeSet::new();
        let mut decisions = Vec::new();
        for line in response.lines() {
            if let Some(body) = line.trim().strip_prefix("TABLE STATS ") {
                let fields = parse_fields(body, None)?;
                require_keys(&fields, &["ref", "table", "rows", "confidence", "source"])?;
                let stats_ref: u32 = fields["ref"].parse().context("invalid StatsRef")?;
                ensure!(refs.insert(stats_ref), "duplicate TABLE STATS ref");
                let rows: u64 = fields["rows"]
                    .parse()
                    .context("missing or invalid TABLE STATS row count")?;
                let confidence: Confidence = parse_enum(fields["confidence"])?;
                let source: Source = parse_enum(fields["source"])?;
                tables.push((
                    stats_ref,
                    fields["table"].to_string(),
                    rows,
                    confidence,
                    source,
                ));
            }
            if let Some((prefix, after)) = line.split_once("bcast[") {
                let (node_id, operator) = prefix
                    .trim_start()
                    .split_once(':')
                    .context("bcast decision has no physical node label")?;
                ensure!(
                    !node_id.is_empty()
                        && node_id.bytes().all(|byte| byte.is_ascii_digit())
                        && operator.starts_with(&format!(
                            "HASH JOIN (BROADCAST, {},",
                            self.broadcast.join_kind
                        )),
                    "bcast decision must belong to the same broadcast join line"
                );
                let (body, suffix) = after
                    .split_once(']')
                    .context("unterminated bcast decision")?;
                ensure!(
                    !suffix.contains("bcast["),
                    "duplicate bcast decision on one join line"
                );
                let verdicts: Vec<_> = prefix
                    .split_whitespace()
                    .filter(|token| token.starts_with("bcast_verdict="))
                    .collect();
                ensure!(
                    verdicts.as_slice() == [format!("bcast_verdict={}", self.broadcast.verdict)],
                    "missing, duplicate or mismatched broadcast verdict"
                );
                decisions.push(parse_fields(body, Some(','))?);
            }
        }
        ensure!(
            tables.len() == self.tables.len(),
            "TABLE STATS count differs from contract"
        );
        let mut matched = BTreeSet::new();
        for expected in &self.tables {
            let candidates: Vec<_> = tables
                .iter()
                .filter(|(_, label, ..)| label.ends_with(&expected.table_suffix))
                .collect();
            ensure!(
                candidates.len() == 1,
                "missing or ambiguous table suffix {}",
                expected.table_suffix
            );
            let (reference, _, rows, confidence, source) = candidates[0];
            ensure!(
                matched.insert(*reference),
                "one TABLE STATS row matched multiple expectations"
            );
            ensure!(
                *rows == expected.rows
                    && *confidence == expected.confidence
                    && *source == expected.source,
                "table {} row count/confidence/source do not match the same-line facts",
                expected.table_suffix
            );
        }
        ensure!(decisions.len() == 1, "expected exactly one bcast decision");
        let fields = &decisions[0];
        require_keys(
            fields,
            &[
                "verdict",
                "policy",
                "build_side",
                "build_bytes",
                "grounded_bytes",
                "limit_bytes",
                "costing_workers",
            ],
        )?;
        let expected = &self.broadcast;
        let grounded = match fields["grounded_bytes"] {
            "none" => GroundedBytes::Unknown,
            bytes => GroundedBytes::Known(bytes.parse().context("invalid grounded_bytes")?),
        };
        ensure!(
            fields["verdict"] == expected.verdict
                && fields["policy"] == expected.policy
                && fields["build_side"] == expected.build_side
                && fields["costing_workers"].parse::<u32>()? == expected.costing_workers
                && fields["limit_bytes"].parse::<u64>()? == expected.limit_bytes,
            "broadcast policy differs from fixture"
        );
        ensure!(
            fields["build_bytes"].parse::<f64>()? == expected.build_bytes
                && grounded == expected.grounded_bytes,
            "broadcast sizes differ from fixture"
        );
        Ok(())
    }
}

fn parse_enum<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_value(serde_json::Value::String(value.to_string()))
        .context("unknown TABLE STATS enum")
}

fn parse_fields(body: &str, separator: Option<char>) -> Result<BTreeMap<&str, &str>> {
    let tokens: Vec<_> = match separator {
        Some(separator) => body.split(separator).map(str::trim).collect(),
        None => body.split_whitespace().collect(),
    };
    let mut fields = BTreeMap::new();
    for token in tokens {
        let (key, value) = token
            .split_once('=')
            .context("malformed statistics key/value")?;
        ensure!(
            !key.is_empty() && !value.is_empty() && !value.contains('='),
            "malformed statistics field"
        );
        ensure!(
            fields.insert(key, value).is_none(),
            "duplicate statistics field {key}"
        );
    }
    Ok(fields)
}

fn require_keys(fields: &BTreeMap<&str, &str>, required: &[&str]) -> Result<()> {
    ensure!(
        fields.len() == required.len() && required.iter().all(|key| fields.contains_key(key)),
        "statistics record has missing or unknown fields"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    const SQL: &str = "EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'  SELECT 1";

    fn exact_contract() -> String {
        r#"{"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","policy":"AUTOMATIC","build_side":"right","build_bytes":90,"grounded_bytes":90,"limit_bytes":104857600,"costing_workers":3}}"#.to_string()
    }

    fn positive_line() -> String {
        "19:HASH JOIN (BROADCAST, INNER, eq: [p.k = b.k]) bcast_verdict=feasible bcast[verdict=feasible, policy=AUTOMATIC, build_side=right, build_bytes=90, grounded_bytes=90, limit_bytes=104857600, costing_workers=3]".into()
    }

    #[test]
    fn exact_size_contract_accepts_complete_roundtrip_fields() {
        QueryStatsContract::parse(&exact_contract())
            .unwrap()
            .verify(SQL, &positive_line())
            .unwrap();
    }

    #[test]
    fn complete_policy_and_numeric_corruption_is_rejected() {
        let contract = QueryStatsContract::parse(&exact_contract()).unwrap();
        let good = positive_line();
        for bad in [
            good.replace("grounded_bytes=90", "grounded_bytes=none"),
            good.replace("grounded_bytes=90", "grounded_bytes=91"),
            good.replace("costing_workers=3", "costing_workers=1"),
            good.replace("limit_bytes=104857600", "limit_bytes=104857599"),
            good.replace("build_side=right", "build_side=left"),
            good.replace("policy=AUTOMATIC", "policy=BROADCAST"),
            good.replace("build_bytes=90", "build_bytes=NaN"),
            good.replace("build_bytes=90", "build_bytes=inf"),
            good.replace("build_bytes=90", "build_bytes=90junk"),
            good.replace("build_bytes=90", "build_bytes=89"),
            good.replace("bcast_verdict=feasible", "bcast_verdict=forced"),
            good.replace("BROADCAST, INNER", "PARTITIONED, INNER"),
            good.replace("19:HASH JOIN", "19:PROJECT fake HASH JOIN"),
            good.replace("19:HASH JOIN", "not_a_node:HASH JOIN"),
            good.replace("build_bytes=90, ", ""),
            good.replace("build_bytes=90", "build_bytes=90, build_bytes=90"),
            good.replace("build_bytes=90", "build_bytes=90, risk_multiplier=2"),
            format!("{good}\n{good}"),
        ] {
            assert!(contract.verify(SQL, &bad).is_err(), "{bad}");
        }
        assert!(contract.verify("SELECT 1", &good).is_err());
        assert!(
            contract
                .verify("EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'  SELECT 1; EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'  SELECT 2", &good)
                .is_err()
        );
    }

    #[test]
    fn strict_json_schema_rejects_missing_unknown_duplicate_and_invalid_policy() {
        let good = exact_contract();
        for bad in [
            good.replace("\"tables\":[],", ""),
            good.replace("\"tables\":[]", "\"tables\":[],\"unknown\":0"),
            good.replace("\"tables\":[]", "\"tables\":[],\"tables\":[]"),
            good.replace(
                "\"costing_workers\":3",
                "\"costing_workers\":3,\"costing_workers\":3",
            ),
            good.replace("\"costing_workers\":3", "\"costing_workers\":0"),
            good.replace(r#""build_bytes":90,"#, ""),
            good.replace(r#""grounded_bytes":90,"#, ""),
            good.replace(
                r#""policy":"AUTOMATIC""#,
                r#""policy":"AUTOMATIC","forced":false"#,
            ),
            good.replace("\"verdict\":\"feasible\"", "\"verdict\":\"unknown\""),
        ] {
            assert!(QueryStatsContract::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn only_feasible_requires_a_known_size_within_the_limit() {
        for (verdict, policy, kind) in [
            ("feasible", "AUTOMATIC", "INNER"),
            ("forced", "BROADCAST", "INNER"),
            ("required", "PARTITIONED", "NULL AWARE LEFT ANTI"),
        ] {
            for (value, display) in [
                (r#""none""#, "none"),
                ("104857601", "104857601"),
                ("104857600", "104857600"),
            ] {
                let raw = exact_contract()
                    .replace("feasible", verdict)
                    .replace("AUTOMATIC", policy)
                    .replace("INNER", kind)
                    .replace(
                        r#""grounded_bytes":90"#,
                        &format!(r#""grounded_bytes":{value}"#),
                    );
                let line = positive_line()
                    .replace("feasible", verdict)
                    .replace("AUTOMATIC", policy)
                    .replace("INNER", kind)
                    .replace("grounded_bytes=90", &format!("grounded_bytes={display}"));
                assert_eq!(
                    QueryStatsContract::parse(&raw)
                        .and_then(|c| c.verify(SQL, &line))
                        .is_ok(),
                    verdict != "feasible" || value == "104857600",
                    "{raw}"
                );
            }
        }
    }

    fn table_contract() -> String {
        exact_contract().replace("\"tables\":[]", r#""tables":[{"table_suffix":".db.build","rows":500000,"confidence":"Exact","source":"IcebergManifest"}]"#)
    }

    #[test]
    fn same_line_provenance_is_required_and_missing_duplicate_ambiguous_facts_fail() {
        let contract = QueryStatsContract::parse(&table_contract()).unwrap();
        let good = format!(
            "TABLE STATS ref=17 table=ice.db.build rows=500000 confidence=Exact source=IcebergManifest\n{}",
            positive_line()
        );
        for bad in [
            good.replace(" rows=500000", " rows=missing"),
            good.replace("confidence=Exact source=IcebergManifest", "confidence=Fallback source=Derived"),
            good.replace("confidence=Exact", "confidence=Unknown"),
            good.replace(" source=IcebergManifest", ""),
            good.replace("rows=500000", "rows=500000 rows=500000"),
            good.replace("\n", "\nTABLE STATS ref=18 table=other.db.build rows=500000 confidence=Exact source=IcebergManifest\n"),
            good.replace("source=IcebergManifest", "source=Derived\nsource=IcebergManifest"),
        ] { assert!(contract.verify(SQL, &bad).is_err(), "{bad}"); }
        let absent = QueryStatsContract::parse(&exact_contract()).unwrap();
        assert!(
            absent.verify(SQL, &good).is_err(),
            "source-free control must not acquire base TABLE STATS"
        );
    }
}
