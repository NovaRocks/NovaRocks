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

//! Compare original Parquet values, ranks and actual receiving Tasks.
use super::connector::{create_catalog, create_warehouse, with_cleanup};
use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use super::distributed_writer::{local_file_path, writer_file_row_counts};
use super::observation_records::{num, records};
use super::query_output::{
    observe_bound_statement, read_typed_pages, require_three_backends, verify_ordered_input_routes,
};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{self, SqlSession, TrinoValue};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    Array, Float32Array, Float64Array, LargeStringArray, StringArray, StringViewArray,
};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::ObservationAction;
use novarocks_observation_markers::TASK_OPERATOR_LANE;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::Path,
    time::Instant,
};

const SAMPLES: &str = "ordered_window.fixture.samples";
const LEDGER: &str = "ordered_window.fixture.ledger";
const REPEATS: i64 = 4;
const TENANTS: i64 = 64;
const CHAR_INPUT: &str = r#"(
    SELECT tag, CAST(substr(tag,1,1) AS CHAR(3)) AS k FROM ordered_window.fixture.samples WHERE tag='a'
    UNION ALL
    SELECT tag, JSON_VALUE(concat('"',substr(tag,1,1),'  "'),'lax $' RETURNING CHAR(3)) AS k
    FROM ordered_window.fixture.samples WHERE tag='a'
) s"#;

#[derive(Default)]
pub(super) struct OrderedWindow {
    intent: SqlIntentOwner,
}

impl Scenario for OrderedWindow {
    fn name(&self) -> &'static str {
        "window/ordered-inputs"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("window")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "actual senders and receivers of the selected window exchanges",
            ))
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let specs = trials()
            .flat_map(|(_, case)| {
                [
                    StatementSpec {
                        sql: case.sql.clone(),
                        faults: vec![],
                        observations: (0..cluster_size)
                            .map(|be| (be, ObservationAction::ExchangeSnapshot.as_str(), None))
                            .collect(),
                    },
                    StatementSpec {
                        sql: case.analyze(),
                        faults: vec![],
                        observations: (0..cluster_size)
                            .map(|be| (be, ObservationAction::TaskProtocol.as_str(), None))
                            .collect(),
                    },
                ]
            })
            .collect();
        Ok(Some(self.intent.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("missing resource baseline")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "ordered-window")?;
        let result = (|| -> Result<()> {
            create_catalog(&mut session, "ordered_window", &warehouse)?;
            session.execute("CREATE SCHEMA ordered_window.fixture")?;
            samples(&mut session, warehouse.warehouse_path())?;
            verify_ranks(&mut session)?;
            ledger(&mut session)?;
            for (i, (dop, case)) in trials().enumerate() {
                self.observe(context, &mut session, i, dop, case)?;
            }
            Ok(())
        })();
        let cleanup = session
            .execute("DROP CATALOG IF EXISTS ordered_window")
            .map(|_| ())
            .context("drop ordered window catalog");
        let deadline = context.deadline();
        with_cleanup(
            with_cleanup(result, cleanup),
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, deadline),
        )
    }
}

// Hex literals are independent of the engine's SQL serialization of NaN.
const INPUT: [(&str, u32, u64); 8] = [
    ("mz", 0x80000000, 0x8000000000000000),
    ("pz", 0, 0),
    ("a", 0x7fc00001, 0x7ff8000000000001),
    ("b", 0xffc00042, 0xfff8000000000042),
    ("p", 0x3f800000, 0x3ff0000000000000),
    ("m", 0xbf800000, 0xbff0000000000000),
    ("pi", 0x7f800000, 0x7ff0000000000000),
    ("mi", 0xff800000, 0xfff0000000000000),
];

fn samples(session: &mut SqlSession, warehouse: &Path) -> Result<()> {
    session.execute(format!(
        "CREATE TABLE {SAMPLES} (rep INTEGER, tag VARCHAR, r REAL, d DOUBLE)"
    ))?;
    for rep in 0..REPEATS {
        for parity in 0..2 {
            let mut rows = Vec::new();
            for (i, (tag, r, d)) in INPUT.iter().enumerate() {
                if (i < 4 && i % 2 == parity) || (i >= 4 && rep == 0 && parity == 0) {
                    rows.push(format!(
                        "({rep},'{tag}',from_ieee754_32(X'{r:08x}'),from_ieee754_64(X'{d:016x}'))"
                    ));
                }
            }
            if rep == 0 && parity == 0 {
                rows.push("(0,'n',NULL,NULL)".into());
            }
            sql::expect_update_count(
                &session.execute(format!("INSERT INTO {SAMPLES} VALUES {}", rows.join(",")))?,
                rows.len() as u64,
            )?;
        }
    }
    let files = writer_file_row_counts(&session.execute(
        "SELECT file_path, record_count FROM ordered_window.fixture.\"samples$files\"",
    )?)?;
    let mut counts = BTreeMap::<String, i64>::new();
    let root = warehouse.canonicalize()?;
    for (location, records) in files {
        let path = local_file_path(&location)?.canonicalize()?;
        ensure!(path.starts_with(&root), "unexpected file {path:?}");
        let mut seen = BTreeSet::new();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
        let mut rows = 0;
        for batch in reader {
            let batch = batch?;
            let tag = batch.column(1);
            let r = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float32Array>()
                .context("expected REAL")?;
            let d = batch
                .column(3)
                .as_any()
                .downcast_ref::<Float64Array>()
                .context("expected DOUBLE")?;
            for row in 0..batch.num_rows() {
                let name = if let Some(a) = tag.as_any().downcast_ref::<StringArray>() {
                    a.value(row)
                } else if let Some(a) = tag.as_any().downcast_ref::<LargeStringArray>() {
                    a.value(row)
                } else if let Some(a) = tag.as_any().downcast_ref::<StringViewArray>() {
                    a.value(row)
                } else {
                    bail!("unexpected tag type: {:?}", tag.data_type())
                };
                rows += 1;
                *counts.entry(name.to_owned()).or_default() += 1;
                seen.insert(name.to_owned());
                if name == "n" {
                    ensure!(r.is_null(row) && d.is_null(row));
                    continue;
                }
                let (_, rb, db) = INPUT
                    .iter()
                    .find(|(t, _, _)| *t == name)
                    .context("unexpected sample tag")?;
                ensure!(
                    r.is_valid(row)
                        && d.is_valid(row)
                        && r.value(row).to_bits() == *rb
                        && d.value(row).to_bits() == *db,
                    "Parquet changed the original bits for {name}"
                );
            }
        }
        ensure!(rows == records);
        ensure!(
            !(seen.contains("a") && seen.contains("b")
                || seen.contains("mz") && seen.contains("pz")),
            "expected separate files"
        );
    }
    ensure!(counts.get("n") == Some(&1));
    for (i, (tag, _, _)) in INPUT.iter().enumerate() {
        ensure!(
            counts.get(*tag).copied() == Some(if i < 4 { REPEATS } else { 1 }),
            "incorrect file count for {tag}"
        );
    }
    Ok(())
}

fn verify_ranks(session: &mut SqlSession) -> Result<()> {
    for key in ["r", "d"] {
        for (order, groups) in [
            ("ASC NULLS FIRST", "n a,b mi m mz,pz p pi"),
            ("ASC NULLS LAST", "mi m mz,pz p pi a,b n"),
            ("DESC NULLS FIRST", "n pi p mz,pz m mi a,b"),
            ("DESC NULLS LAST", "a,b pi p mz,pz m mi n"),
        ] {
            let mut expected = Vec::new();
            for (i, group) in groups.split_whitespace().enumerate() {
                for tag in group.split(',') {
                    expected.push((tag, i as i64 + 1, group.split(',').count() as i64));
                }
            }
            expected.sort();
            let actual = session.execute(format!(
                "SELECT tag, dense_rank() OVER (ORDER BY {key} {order}),
                        count(*) OVER (PARTITION BY {key})
                 FROM {SAMPLES} WHERE rep=0 ORDER BY tag"
            ))?;
            ensure!(actual.rows.len() == expected.len());
            for (row, (tag, rank, count)) in actual.rows.iter().zip(expected) {
                ensure!(
                    *row == [
                        TrinoValue::Text(tag.into()),
                        TrinoValue::Integer(rank),
                        TrinoValue::Integer(count)
                    ],
                    "{key} {order} {tag}: {row:?}"
                );
            }
        }
        let suffix = session.execute(format!(
            "SELECT count(*) OVER (ORDER BY {key} ASC NULLS LAST
                    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
             FROM {SAMPLES} WHERE rep=0 AND tag IN ('p','a','n') ORDER BY {key}"
        ))?;
        ensure!(sql::integer_column(&suffix)? == [3, 2, 1]);
        let tail = session.execute(format!(
            "SELECT is_nan(last_value({key}) OVER (ORDER BY {key}
                    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING))
             FROM {SAMPLES} WHERE rep=0 AND tag IN ('p','a')"
        ))?;
        ensure!(
            tail.rows
                == [
                    vec![TrinoValue::Boolean(true)],
                    vec![TrinoValue::Boolean(true)]
                ]
        );
    }
    let winner = session.execute(format!(
        "SELECT tag, to_hex(to_ieee754_32(r)), to_hex(to_ieee754_64(d)) FROM {SAMPLES}
        WHERE rep=0 AND tag IN ('mz','pz') ORDER BY d, tag LIMIT 1"
    ))?;
    ensure!(
        winner.rows
            == [vec![
                TrinoValue::Text("mz".into()),
                TrinoValue::Text("80000000".into()),
                TrinoValue::Text("8000000000000000".into())
            ]]
    );
    let grouped = session.execute(format!("SELECT count(*) FROM {CHAR_INPUT} GROUP BY k"))?;
    ensure!(sql::integer_column(&grouped)? == [2 * REPEATS]);
    let joined = session.execute(format!(
        "WITH c AS (SELECT k FROM {CHAR_INPUT}) SELECT count(*) FROM c x JOIN c y ON x.k=y.k"
    ))?;
    ensure!(sql::integer_column(&joined)? == [(2 * REPEATS).pow(2)]);
    Ok(())
}

fn ledger(session: &mut SqlSession) -> Result<()> {
    session.execute(format!(
        "CREATE TABLE {LEDGER} (id BIGINT, tenant BIGINT, account_id BIGINT,
         merchant_id BIGINT, v BIGINT)"
    ))?;
    // Each position in the 2x2 input comes from a distinct insert.
    for (i, v) in [1, 2, 4, 8].into_iter().enumerate() {
        let insert = format!(
            "INSERT INTO {LEDGER} SELECT t*4+{i}, t, t*2+{}, t*2+{}, {v}
            FROM TABLE(sequence(0, {})) tenants(t)",
            i / 2,
            i % 2,
            TENANTS - 1
        );
        sql::expect_update_count(&session.execute(insert)?, TENANTS as u64)?;
    }
    let counts = sql::integer_column(
        &session.execute("SELECT record_count FROM ordered_window.fixture.\"ledger$files\"")?,
    )?;
    ensure!(counts.len() >= 4 && counts.iter().sum::<i64>() == 4 * TENANTS);
    Ok(())
}

struct Case {
    sort: &'static str,
    sql: String,
    expected: Vec<Value>,
    types: &'static [&'static str],
    exchanges: usize,
    distribution: Distribution,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Distribution {
    Hash,
    DistributedHash,
    Singleton,
}

impl Case {
    fn analyze(&self) -> String {
        format!("EXPLAIN ANALYZE VERBOSE {}", self.sql)
    }
}
fn trials() -> impl Iterator<Item = (u64, Case)> {
    [1, 4]
        .into_iter()
        .flat_map(|dop| queries().into_iter().map(move |case| (dop, case)))
}

fn queries() -> Vec<Case> {
    let mut cases = Vec::new();
    for key in ["r", "d"] {
        for (left, right) in [("mz", "pz"), ("a", "b")] {
            let mut tags = [left, right];
            tags.sort();
            cases.push(Case {
                types: &[],
                sort: "Full",
                sql: format!(
                    "SELECT tag, count(*) OVER w, rank() OVER w FROM {SAMPLES}
                     WHERE tag IN ('{left}','{right}') WINDOW w AS (PARTITION BY {key})
                     ORDER BY tag"
                ),
                expected: tags
                    .into_iter()
                    .flat_map(|tag| vec![json!([tag, 2 * REPEATS, 1]); REPEATS as usize])
                    .collect(),
                exchanges: 1,
                distribution: Distribution::Hash,
            });
        }
    }
    cases.push(Case {
        types: &[],
        sort: "Full",
        sql: format!(
            "SELECT tag, count(*) OVER w, rank() OVER w FROM {CHAR_INPUT}
             WINDOW w AS (PARTITION BY k) ORDER BY tag"
        ),
        expected: vec![json!(["a", 2 * REPEATS, 1]); (2 * REPEATS) as usize],
        exchanges: 1,
        distribution: Distribution::Hash,
    });
    for (third, compatible) in [(false, false), (true, false), (false, true)] {
        let prefix = if compatible { "tenant, " } else { "" };
        let from = if compatible {
            format!("(SELECT *, count(*) OVER (PARTITION BY tenant) AS n FROM {LEDGER}) s")
        } else {
            LEDGER.into()
        };
        let other = if third {
            ", sum(v) OVER (PARTITION BY account_id ORDER BY v)"
        } else if compatible {
            ", n"
        } else {
            ""
        };
        let sql = format!(
            "SELECT id, sum(v) OVER (PARTITION BY {prefix}account_id),
            sum(v) OVER (PARTITION BY {prefix}merchant_id){other} FROM {from} ORDER BY id"
        );
        let expected = (0..4 * TENANTS)
            .map(|i| {
                let j = (i % 4) as usize;
                let mut row = vec![i, [3, 3, 12, 12][j], [5, 10, 5, 10][j]];
                if third {
                    row.push([1, 3, 4, 12][j]);
                }
                if compatible {
                    row.push(4);
                }
                json!(row)
            })
            .collect();
        cases.push(Case {
            types: &[],
            sort: "Full",
            sql,
            expected,
            exchanges: if compatible { 1 } else { 2 },
            distribution: Distribution::DistributedHash,
        });
    }
    // Within each tenant the four files supply A, A, B, NULL. The two A
    // events are independent inputs. Only the second event is a payment.
    for grouped in [true, false] {
        let partition = if grouped { "PARTITION BY tenant " } else { "" };
        let sql = format!(
            "SELECT id,
                count(DISTINCT visitor) OVER ({partition}ORDER BY id ROWS UNBOUNDED PRECEDING),
                count(DISTINCT visitor) OVER w, count_if(DISTINCT paid) OVER w
             FROM (SELECT id, tenant, IF(v = 8, NULL, account_id % 2) visitor, v = 2 paid FROM {LEDGER}) s
             WINDOW w AS ({partition}ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
             ORDER BY id"
        );
        let expected = (0..4 * TENANTS)
            .map(|id| {
                let pos = if grouped { id % 4 } else { id };
                let cumulative = if pos < 2 { 1 } else { 2 };
                let rolling = if pos == 0 || pos % 4 == 1 { 1 } else { 2 };
                json!([id, cumulative, rolling, i64::from(pos % 4 != 0)])
            })
            .collect();
        cases.push(Case {
            types: &[],
            // Without partitions the merged exchange delivers the whole order.
            sort: if grouped { "Full" } else { "Direct" },
            sql,
            expected,
            exchanges: 1,
            distribution: if grouped {
                Distribution::DistributedHash
            } else {
                Distribution::Singleton
            },
        });
    }
    // Equal pairs come from different files. On row four the duplicate
    // becomes the representative after the first occurrence leaves.
    cases.push(Case {
        sort: "Full",
        types: &["bigint", "double", "double", "double", "real"],
        sql: format!(
            "SELECT id, var_pop(DISTINCT y) OVER w, covar_samp(DISTINCT y,x) OVER w,
                    round(covar_pop(DISTINCT y,x) OVER w, 6),
                    covar_samp(DISTINCT CAST(y AS REAL),CAST(x AS REAL)) OVER w
             FROM (SELECT id, tenant, IF(v=8,3e0,1e0) AS y,
                          CASE v WHEN 2 THEN 3e0 WHEN 8 THEN 4e0 ELSE 2e0 END AS x
                   FROM {LEDGER}) t
             WINDOW w AS (PARTITION BY tenant ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
             ORDER BY id"
        ),
        expected: (0..4 * TENANTS)
            .map(|id| match id % 4 {
                0 => json!([id, 0.0, null, 0.0, null]),
                1 | 2 => json!([id, 0.0, 0.0, 0.0, 0.0]),
                _ => json!([id, 1.0, 1.0, 0.666667, 1.0]),
            })
            .collect(),
        exchanges: 1,
        distribution: Distribution::DistributedHash,
    });
    // One input row per file and tenant. The first duplicate leaves the
    // three-row frame on the last quote, while the second still contributes.
    cases.push(Case {
        sort: "Full",
        sql: format!(
            "SELECT id, sum(DISTINCT price) OVER w, avg(DISTINCT price) OVER w,
                    sum(DISTINCT CAST(price AS REAL)) OVER w, avg(DISTINCT CAST(price AS REAL)) OVER w,
                    sum(DISTINCT CAST(price AS DECIMAL(10,2))) OVER w,
                    avg(DISTINCT CAST(price AS DECIMAL(10,2))) OVER w
             FROM (SELECT id, tenant, CASE v WHEN 8 THEN NULL WHEN 4 THEN 3 ELSE 1 END price FROM {LEDGER}) s
             WINDOW w AS (PARTITION BY tenant ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
             ORDER BY id"
        ),
        types: &["bigint","bigint","double","real","real","decimal(38, 2)","decimal(10, 2)"],
        expected: (0..4*TENANTS).map(|id| if id % 4 < 2 {
            json!([id,1,1.0,1.0,1.0,"1.00","1.00"])
        } else {
            json!([id,4,2.0,4.0,2.0,"4.00","2.00"])
        }).collect(),
        exchanges: 1,
        distribution: Distribution::DistributedHash,
    });
    // The first A and its duplicate belong to different writes. On the
    // fourth row, the remaining A follows B, and the NULL payload wins
    // independently when its key is raised to ten.
    cases.push(Case {
        types: &[
            "bigint",
            "boolean",
            "integer",
            "integer",
            "varchar(1)",
            "varchar(1)",
            "varchar(1)",
        ],
        sort: "Full",
        sql: format!(
            "SELECT id, every(DISTINCT v <> 8) OVER w,
                    min(DISTINCT score) OVER w, max(DISTINCT score) OVER w,
                    min_by(DISTINCT device, score) OVER w,
                    max_by(DISTINCT device, score) OVER w,
                    max_by(DISTINCT IF(v=8,NULL,device), IF(v=8,10,score)) OVER w
             FROM (SELECT id, tenant, v, IF(v=8,3,9) AS score,
                          CASE v WHEN 2 THEN 'B' WHEN 8 THEN 'C' ELSE 'A' END AS device
                   FROM {LEDGER}) t
             WINDOW w AS (PARTITION BY tenant ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
             ORDER BY id"
        ),
        expected: (0..4 * TENANTS)
            .map(|id| {
                if id % 4 == 3 {
                    json!([id, false, 3, 9, "C", "B", null])
                } else {
                    json!([id, true, 9, 9, "A", "A", "A"])
                }
            })
            .collect(),
        exchanges: 1,
        distribution: Distribution::DistributedHash,
    });
    // Final TopN establishes a single, ordered producer without an H.
    cases.push(Case {
            types: &[],
        sort:"Full",
        sql:format!("SELECT id,sum(v) OVER (PARTITION BY tenant,account_id),sum(v) OVER (PARTITION BY tenant,merchant_id)
                     FROM (SELECT * FROM {LEDGER} ORDER BY id LIMIT 100) s ORDER BY id"),
        expected:(0..100).map(|id| {
            let account=[3,3,12,12][id%4];
            let merchant=[5,10,5,10][id%4];
            json!([id,account,merchant])
        }).collect(),
        exchanges:0,distribution: Distribution::Hash,
    });
    cases.push(Case {
            types: &[],
        sort:"None",
        sql:format!("SELECT tenant,n FROM (SELECT tenant,row_number() OVER (PARTITION BY tenant) AS n FROM {LEDGER}) s WHERE n <= 2 ORDER BY tenant,n"),
        expected:(0..TENANTS).flat_map(|t|[json!([t,1]),json!([t,2])]).collect(),exchanges:1,distribution: Distribution::DistributedHash,
    });
    // Even tenants have 100,95,95,90. Odd tenants have 100,100,95,90.
    for function in ["rank", "dense_rank", "row_number"] {
        let suffix = if function == "row_number" { ",id" } else { "" };
        let mut expected = Vec::new();
        for tenant in 0..TENANTS {
            let tied_first = tenant % 2 == 1;
            let ranks: &[i64] = match function {
                "row_number" => &[1, 2],
                "rank" if tied_first => &[1, 1],
                _ if tied_first => &[1, 1, 2],
                _ => &[1, 2, 2],
            };
            for (offset, rank) in ranks.iter().enumerate() {
                expected.push(json!([tenant, 4 * tenant + offset as i64, rank]));
            }
        }
        cases.push(Case {
            types: &[],
            sort:"PartitionTopN",
            sql:format!("SELECT tenant,id,r FROM
                (SELECT tenant,id,{function}() OVER (PARTITION BY tenant ORDER BY score DESC{suffix}) AS r FROM
                 (SELECT tenant,id,CASE WHEN v=1 OR (v=2 AND tenant%2=1) THEN 100 WHEN v=8 THEN 90 ELSE 95 END AS score
                  FROM {LEDGER}) scores) s WHERE r<=2 ORDER BY tenant,id"),
            expected,exchanges:1,distribution: Distribution::DistributedHash,
        });
    }
    cases.push(Case {
        types: &[],
        sort: "Full",
        sql: format!(
            "SELECT tenant,v,sum(CASE v WHEN 1 THEN 7 WHEN 2 THEN -2 ELSE 4 END)
                      OVER (PARTITION BY tenant ORDER BY v ROWS UNBOUNDED PRECEDING)
                      FROM {LEDGER} WHERE v<=4 ORDER BY tenant,v"
        ),
        expected: (0..TENANTS)
            .flat_map(|t| [json!([t, 1, 7]), json!([t, 2, 5]), json!([t, 4, 9])])
            .collect(),
        exchanges: 1,
        distribution: Distribution::DistributedHash,
    });
    for (direction, sort, prev) in [
        ("ASC", "Direct", [None, Some(1), None, Some(4)]),
        ("DESC", "Incremental", [Some(2), None, Some(8), None]),
    ] {
        cases.push(Case {
            types: &[],
            sort,
            sql:format!("SELECT id,lag(v) OVER (PARTITION BY tenant,account_id ORDER BY id {direction})
                FROM (SELECT * FROM {LEDGER} ORDER BY tenant,account_id,id LIMIT 100) s ORDER BY id"),
            expected:(0..100).map(|id|json!([id,prev[id%4]])).collect(),exchanges:0,distribution: Distribution::Hash,
        });
    }
    cases
}

struct Route {
    source: String,
    destination: String,
    node: String,
}

fn window_routes(plan: &str, distribution: Distribution) -> Result<Vec<Route>> {
    let expected = match distribution {
        Distribution::Singleton => "destination-distribution=singleton",
        Distribution::Hash | Distribution::DistributedHash => "destination-distribution=hash",
    };
    let mut fragments = BTreeMap::new();
    let mut edges = Vec::new();
    let mut id = 0_u32;
    for line in plan.lines() {
        if let Some(header) = line.strip_prefix("PLAN FRAGMENT ") {
            id = header.parse()?;
            fragments.insert(id, Vec::new());
        }
        if let Some(lines) = fragments.get_mut(&id) {
            lines.push(line);
        }
        if line.trim_start().starts_with("inbound edge") && line.contains(expected) {
            let field = |name: &str| {
                line.split_whitespace()
                    .find_map(|entry| entry.strip_prefix(name))
            };
            let source = field("source=f")
                .context("missing source fragment")?
                .parse::<u32>()?;
            let node = field("destination=n")
                .context("missing receiver")?
                .to_owned();
            edges.push((source, id, node));
        }
    }
    let stage = |f| (fragments.range(..f).count() + 1).to_string();
    edges
        .into_iter()
        .map(|(source, destination, node)| {
            let lines = &fragments[&destination];
            let window = lines
                .iter()
                .position(|line| {
                    let line = line.trim_start();
                    line.starts_with("WINDOW [fragment=")
                        || line.starts_with("ROW NUMBER [fragment=")
                })
                .context("expected a window after exchange")?;
            ensure!(
                lines[window..]
                    .iter()
                    .any(|line| line.contains("sort=Direct") || line.contains("sort=None"))
                    || lines[window + 1..]
                        .iter()
                        .any(|line| line.trim_start().starts_with("SORT [fragment=")),
                "missing sort above window exchange"
            );
            ensure!(fragments.contains_key(&source));
            Ok(Route {
                source: stage(source),
                destination: stage(destination),
                node,
            })
        })
        .collect()
}

impl OrderedWindow {
    fn observe(
        &self,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
        index: usize,
        dop: u64,
        case: Case,
    ) -> Result<()> {
        let root = context
            .scenario_root()
            .join(format!("ordered-window-{index}"));
        fs::create_dir_all(&root)?;
        let explain = session.execute(format!(
            "EXPLAIN WITH SESSION novarocks_explain_detail='CONTRACT', task_concurrency={dop} {}",
            case.sql
        ))?;
        let mut plan = String::new();
        for row in explain.rows {
            let [TrinoValue::Text(line)] = row.as_slice() else {
                bail!("unexpected EXPLAIN row: {row:?}")
            };
            plan.push_str(line);
            plan.push('\n');
        }
        fs::write(root.join("plan.txt"), &plan)?;
        ensure!(
            !plan.contains("lane-input ["),
            "plain plan contains runtime samples"
        );
        let mode = case.sort;
        ensure!(
            plan.contains(&format!("sort={mode}")),
            "expected {mode}: {plan}"
        );
        ensure!(
            plan.contains(if dop == 1 {
                "width=TaskDOP(One)"
            } else {
                "width=TaskDOP(Many)"
            }),
            "wrong width: {plan}"
        );
        let routes = window_routes(&plan, case.distribution)?;
        ensure!(
            routes.len() == case.exchanges,
            "wrong number of window exchanges: {plan}"
        );
        let client = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &root,
        )?
        .with_session(&[(
            "x-trino-session",
            &format!("task_concurrency={dop},novarocks_explain_detail=CONTRACT"),
        )]);
        let selected = self.intent.take(index * 2)?;
        let (pages, observed) = observe_bound_statement(context, &client, &selected, &case.sql)?;
        let (columns, rows) = read_typed_pages(&pages, "ordered window")?;
        if !case.types.is_empty() {
            let metadata = columns.as_array().context("missing window metadata")?;
            ensure!(
                metadata.len() == case.types.len(),
                "unexpected columns {columns}"
            );
            for (column, expected) in metadata.iter().zip(case.types) {
                ensure!(
                    column["type"] == *expected,
                    "expected {expected}, got {column}"
                );
            }
        }
        ensure!(
            rows == case.expected,
            "window {index} changed its output: {rows:?}"
        );
        let analyze = self.intent.take(index * 2 + 1)?;
        let (raw, analyzed) =
            observe_bound_statement(context, &client, &analyze, &case.analyze())?;
        // The coordinator keeps 64 observations, fewer than all trials need.
        for observation in [observed, analyzed] {
            context
                .handle()
                .drain_query_lifecycle_statement_observation(&observation)?;
        }
        let (_, output) = read_typed_pages(&raw, "ordered analyze")?;
        let profile = output
            .iter()
            .map(|v| v[0].as_str().context("missing profile text"))
            .collect::<Result<Vec<_>>>()?
            .join("\n");
        fs::write(root.join("analyze.txt"), &profile)?;
        // An unpartitioned window consumes a single stream even in a wider Task.
        let consumer_dop = if case.distribution == Distribution::Singleton {
            1
        } else {
            dop
        };
        verify_lanes(context, &analyze, consumer_dop, &root, &profile, &case)?;
        if routes.is_empty() {
            return Ok(());
        }
        let detail = client.bind_query_details(&pages[0])?;
        let mut receivers = BTreeSet::new();
        for route in routes {
            let edge = root.join(format!(
                "{}-{}-{}",
                route.source, route.destination, route.node
            ));
            fs::create_dir_all(&edge)?;
            let tasks = verify_ordered_input_routes(
                context,
                &selected,
                (&route.source, &route.destination, &route.node),
                &edge,
                case.distribution == Distribution::DistributedHash,
            )?;
            for (process, task) in tasks {
                receivers.insert((
                    route.destination.parse::<u64>()?,
                    process,
                    task.parse::<u64>()?,
                ));
            }
        }
        // The detail belongs to this exact POST. Sum only the original
        // receiving Tasks on the edges that feed window evaluation.
        loop {
            let response = detail.read(Some(false))?;
            ensure!(
                response.status == 200,
                "missing statement detail for {}",
                detail.id()
            );
            let snapshot = response.json()?;
            let mut pending = receivers.clone();
            let mut bytes = 0u64;
            let [execution] = snapshot["nova"]["executions"]
                .as_array()
                .context("missing execution")?
                .as_slice()
            else {
                bail!("expected one execution")
            };
            let [attempt] = execution["attempts"]
                .as_array()
                .context("missing attempt")?
                .as_slice()
            else {
                bail!("expected one attempt")
            };
            let graph = if attempt["stagesRef"] == "/stages" {
                &snapshot["stages"]
            } else {
                &attempt["stages"]
            };
            for stage in graph["stages"].as_array().context("missing stage graph")? {
                let id = stage["nova"]["stageId"]
                    .as_u64()
                    .context("missing stage identity")?;
                for task in stage["tasks"].as_array().into_iter().flatten() {
                    let t = &task["nova"];
                    let Some(size) = t["exitCounters"]["internalNetworkInputDataSize"].as_str()
                    else {
                        continue;
                    };
                    if pending.remove(&(
                        id,
                        t["workerProcessId"]
                            .as_str()
                            .context("missing process")?
                            .to_owned(),
                        t["taskId"].as_u64().context("missing Task ID")?,
                    )) {
                        bytes += size
                            .strip_suffix('B')
                            .context("expected byte count")?
                            .parse::<u64>()?;
                    }
                }
            }
            if pending.is_empty() {
                ensure!(bytes > 0, "no exchange data recorded");
                fs::write(root.join("execution.json"), serde_json::to_vec(&snapshot)?)?;
                context.action(format!(
                    "Window {index} returned {} rows after {} exchanges. {} receivers read {bytes} bytes",
                    rows.len(), case.exchanges, receivers.len()
                ));
                return Ok(());
            }
            let remaining = context.deadline().saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "missing final counters for {pending:?}"
            );
            std::thread::sleep(remaining.min(std::time::Duration::from_millis(25)));
        }
    }
}

// Match only this ANALYZE execution. The denominator is the set of
// observed operator instances, including idle destinations.
fn verify_lanes(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    dop: u64,
    root: &Path,
    profile: &str,
    case: &Case,
) -> Result<()> {
    let owner = context.handle();
    let mut details = Vec::new();
    for worker in 0..owner.be_count() {
        let Some(binding) = owner.selected_execution_observation_binding(
            worker,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let execution = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        let log = owner.be_stdout_contents(worker, usize::MAX)?;
        details.extend(
            records(&log, &[TASK_OPERATOR_LANE])
                .into_iter()
                .filter(|r| r["execution_id"] == execution),
        );
    }
    fs::write(root.join("lanes.json"), serde_json::to_vec(&details)?)?;
    let mut samples = BTreeMap::<_, Vec<u64>>::new();
    let mut tasks = BTreeMap::<_, BTreeMap<u64, u64>>::new();
    let mut ranked = (0, 0);
    let mut numbered = (0, 0);
    let mut window_rows = 0;
    for r in &details {
        let label = r["operator"]
            .as_str()
            .context("missing operator")?
            .replace("%3D", "=")
            .replace("%20", " ")
            .replace("%25", "%");
        if label.starts_with("COMPILED_TOP_N") && case.sort == "PartitionTopN" {
            ranked.0 += num(r, "input_rows")?;
            ranked.1 += num(r, "output_rows")?;
        }
        if label == "ROW_NUMBER" {
            numbered.0 += num(r, "input_rows")?;
            numbered.1 += num(r, "output_rows")?;
        }
        if label.starts_with("COMPILED_ANALYTIC") {
            window_rows += num(r, "input_rows")?;
        }
        if !(label.starts_with("COMPILED_ANALYTIC") || label == "ROW_NUMBER") {
            continue;
        }
        let key = (num(r, "stage")?, num(r, "node")?, label);
        let rows = num(r, "input_rows")?;
        ensure!(num(r, "dop")? == dop, "unexpected consumer width {r}");
        samples.entry(key.clone()).or_default().push(rows);
        let drivers = tasks
            .entry((
                key,
                r["backend"].as_str().context("backend")?.to_owned(),
                num(r, "task")?,
                num(r, "pipeline")?,
            ))
            .or_default();
        ensure!(
            drivers.insert(num(r, "driver")?, rows).is_none(),
            "duplicate lane {r}"
        );
    }
    ensure!(
        !samples.is_empty(),
        "missing original operator measurements"
    );
    let counts = ((4 * TENANTS) as u64, case.expected.len() as u64);
    if case.sort == "PartitionTopN" {
        ensure!(
            ranked == counts && window_rows == ranked.1,
            "unexpected ranking reduction {ranked:?}, window input {window_rows}"
        );
    } else if case.sort == "None" {
        ensure!(
            numbered == counts,
            "unexpected numbering reduction {numbered:?}"
        );
    }
    let mut spread = false;
    for lanes in tasks.values() {
        ensure!(lanes.len() as u64 == dop, "incomplete lane population");
        spread |= lanes.values().filter(|&&v| v > 0).count() > 1;
    }
    if dop > 1 {
        ensure!(
            spread == (case.distribution == Distribution::DistributedHash || case.exchanges == 0),
            "unexpected number of nonempty lanes"
        );
    }
    for ((_, _, operator), values) in samples {
        let n = values.len();
        let occupied = values.iter().filter(|&&v| v > 0).count();
        let mean = values.iter().sum::<u64>() as f64 / n as f64;
        let variance = values
            .iter()
            .map(|&v| (v as f64 - mean).powi(2))
            .sum::<f64>()
            / n as f64;
        let relative = if mean == 0.0 {
            "not applicable".to_owned()
        } else {
            format!("{:.2}%", 100.0 * variance.sqrt() / mean)
        };
        let expected = format!(
            "lane-input [{operator}]: nonempty={occupied}/{n}, avg={mean:.2}, relative-stddev={relative}"
        );
        ensure!(
            profile.contains(&expected),
            "missing {expected} in {profile}"
        );
    }
    Ok(())
}
