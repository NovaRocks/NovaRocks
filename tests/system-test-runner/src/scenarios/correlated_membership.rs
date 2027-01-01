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

//! Keep the member value independent of the partition key and vary only
//! the time cutoff within one key. Separate writes produce real scan splits.
use super::{
    connector::{create_catalog, create_warehouse},
    exchange_flow::{explain_with_settings, retain},
    join_observation::{
        self, Observed, WITNESS_BACKENDS, backend_logs, observe_root_delivery_backing,
        observed_query,
    },
    query_lifecycle::{await_resource_convergence, resource_snapshot},
    sql_execution_controls::{SqlIntentOwner, StatementSpec},
    writer_statement_actor::combine,
};
use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioObservation,
};
use anyhow::{Result, ensure};
use novarocks_observation_markers::ObservationAction;
use serde_json::json;
use std::{path::Path, time::Instant};

const CATALOG: &str = "subquery_warehouse";
const DATABASE: &str = "membership";
#[derive(Default)]
pub(super) struct CorrelatedMembership {
    intent: SqlIntentOwner,
}

#[derive(Debug, Clone, Copy)]
enum Consumer {
    Member,
    Exists,
    Anti,
    Range,
    Independent,
}

impl Consumer {
    fn sql(self) -> String {
        let input = format!("{CATALOG}.{DATABASE}.probe o");
        let table = format!("{CATALOG}.{DATABASE}.history h");
        let scope = "h.k=o.k AND h.ts<o.ts";
        match self {
            Self::Member => format!(
                "SELECT o.ts,o.x IN (SELECT h.v FROM {table} WHERE {scope}) FROM {input} ORDER BY o.ts"
            ),
            Self::Exists => format!(
                "SELECT o.ts,EXISTS (SELECT 1 FROM {table} WHERE {scope}) FROM {input} ORDER BY o.ts"
            ),
            Self::Anti => format!(
                "SELECT o.ts FROM {input} WHERE o.x NOT IN (SELECT h.v FROM {table} WHERE {scope}) ORDER BY o.ts"
            ),
            Self::Range => format!(
                "SELECT o.ts,o.x IN (SELECT h.v FROM {table} WHERE h.ts<o.ts) FROM {input} ORDER BY o.ts"
            ),
            Self::Independent => {
                format!("SELECT o.ts,o.x IN (SELECT h.v FROM {table}) FROM {input} ORDER BY o.ts")
            }
        }
    }

    fn expected(self) -> Vec<Vec<TrinoValue>> {
        use TrinoValue::{Boolean as B, Integer as I, Null};
        let (yes, no) = (B(true), B(false));
        let values = match self {
            Self::Member => [no.clone(), Null, yes, no],
            Self::Exists => [yes.clone(), yes.clone(), yes, no],
            Self::Anti => return vec![vec![I(2)], vec![I(8)]],
            Self::Range => [no, Null, yes, Null],
            Self::Independent => [yes.clone(), yes.clone(), yes, Null],
        };
        [2, 4, 6, 8]
            .into_iter()
            .zip(values)
            .map(|(time, mark)| vec![I(time), mark])
            .collect()
    }
}
fn cases() -> impl Iterator<Item = (&'static str, Consumer, bool)> {
    use Consumer::*;
    // First observe one physical key, then add a probe without history.
    [Member, Exists, Anti]
        .into_iter()
        .map(|case| ("PARTITIONED", case, true))
        .chain(
            ["PARTITIONED", "BROADCAST", "AUTOMATIC"]
                .into_iter()
                .flat_map(|policy| [Member, Exists, Anti].map(|case| (policy, case, false))),
        )
        .chain([
            ("PARTITIONED", Range, false),
            ("PARTITIONED", Independent, false),
        ])
}

impl Scenario for CorrelatedMembership {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "subquery",
            secondary: &["join", "optimizer.distribution"],
        }
    }
    fn name(&self) -> &'static str {
        "subquery/correlated-membership"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        crate::scenarios::join_observation::declaration(file!()).with_observation(
            ScenarioObservation::Prelaunch(
                "observe original correlated join inputs and task handoffs",
            ),
        )
    }
    fn launch_config(&self, root: &Path) -> Result<crate::scenario::ScenarioLaunchConfig> {
        join_observation::launch_config(root)
    }
    fn test_session_plan(
        &self,
        _: &crate::scenario::ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == WITNESS_BACKENDS,
            "join observations require 1FE+3BE"
        );
        let specs = cases()
            .map(|(_, case, _)| StatementSpec {
                sql: case.sql(),
                faults: vec![],
                observations: (0..cluster_size)
                    .flat_map(|index| {
                        [
                            ObservationAction::TaskProtocol,
                            ObservationAction::ExchangeSnapshot,
                        ]
                        .map(|action| (index, action.as_str(), None))
                    })
                    .collect(),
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
        context.recheck_live_process_launch_identities()?;
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "correlated-membership")?;
        create_catalog(&mut control, CATALOG, &warehouse)?;
        context.retain_artifacts();
        let db = format!("{CATALOG}.{DATABASE}");
        let primary = (|| -> Result<()> {
            control.execute(format!("CREATE SCHEMA {db}"))?;
            control.execute(format!(
                "CREATE TABLE {db}.probe (k BIGINT,ts BIGINT,x BIGINT)"
            ))?;
            control.execute(format!(
                "CREATE TABLE {db}.history (k BIGINT,ts BIGINT,v BIGINT)"
            ))?;
            for (time, value) in [(1, "5"), (3, "NULL"), (5, "7")] {
                control.execute(format!(
                    "INSERT INTO {db}.history VALUES (1,{time},{value})"
                ))?;
                control.execute(format!("INSERT INTO {db}.probe VALUES (1,{},7)", time + 1))?;
            }
            let mut has_unmatched = false;
            for (index, (policy, case, single_key)) in cases().enumerate() {
                if !single_key && !has_unmatched {
                    control.execute(format!("INSERT INTO {db}.probe VALUES (2,8,NULL)"))?;
                    has_unmatched = true;
                }
                let baseline = resource_snapshot(context)?;
                let selected = self.intent.take(index)?;
                let settings = vec![
                    format!("SET SESSION join_distribution_type = '{policy}'"),
                    "SET SESSION task_concurrency = 4".into(),
                    "SET SESSION enable_dynamic_filtering = false".into(),
                    // A merging receiver does not log what it hands on.
                    "SET SESSION distributed_sort = false".into(),
                ];
                let plan = explain_with_settings(context, &selected.sql, &settings)?;
                let actual = plan.join_distribution()?;
                let complete = matches!(case, Consumer::Independent | Consumer::Range);
                if complete {
                    ensure!(
                        actual == "SINGLETON",
                        "unscoped member needs a complete build"
                    );
                } else if policy != "AUTOMATIC" {
                    ensure!(actual == policy, "{case:?} used {actual} for {policy}");
                }
                let kind = match case {
                    Consumer::Exists => "LEFT MARK",
                    Consumer::Anti => "NULL AWARE LEFT ANTI",
                    _ => "NULL AWARE LEFT MARK",
                };
                plan.require_contract_text(&format!("HASH JOIN ({actual}, {kind})"))?;
                let (result, terminal) = observed_query(context, &selected, &settings)?;
                await_resource_convergence(context, &baseline)?;
                context.recheck_live_process_launch_identities()?;
                let observed = Observed::from_logs(&backend_logs(context)?, &terminal)?;
                let delivery = observe_root_delivery_backing(context, &observed)?;
                let evidence = match actual {
                    "PARTITIONED" => {
                        let left = plan.exact_join_receiver(true, false)?;
                        let right = plan.exact_join_receiver(true, true)?;
                        ensure!(
                            left.edge != right.edge
                                && left.destination_fragment == right.destination_fragment,
                            "expected separate edges into one join"
                        );
                        let (probe, build) = observed.join(&left, &right)?;
                        if single_key {
                            observed.require_colocated(&left, &right, &probe.destination)?;
                        }
                        ensure!(
                            observed.actual_count(probe.destination.stage) > 1,
                            "single Task cannot witness partitioning"
                        );
                        json!({"inputs":[left,right],"probe":probe,"build":build})
                    }
                    "BROADCAST" => {
                        let build = plan.exact_join_receiver(false, true)?;
                        let output = plan.joined_result_receiver(&build)?;
                        let pair = observed.broadcast(&build, &output, false)?;
                        json!({"build":build,"result":output,"deliveries":pair})
                    }
                    _ => json!({"complete_build":true}),
                };
                retain(
                    context,
                    &format!("membership-{index}-{policy}-{case:?}.json"),
                    &json!({
                        "single_key":single_key,"sql":selected.sql,"settings":settings,"distribution":actual,"query_id":result.query_id,
                        "execution":observed,"evidence":evidence,"root":delivery,"rows":format!("{:?}",result.rows)
                    }),
                )?;
                let mut expected = case.expected();
                if single_key {
                    expected.pop();
                }
                ensure!(
                    result.rows == expected,
                    "{case:?} returned {:?}",
                    result.rows
                );
            }
            Ok(())
        })();
        let mut cleanup = Ok(());
        for sql in [
            format!("DROP TABLE IF EXISTS {db}.probe"),
            format!("DROP TABLE IF EXISTS {db}.history"),
            format!("DROP SCHEMA IF EXISTS {db}"),
            format!("DROP CATALOG {CATALOG}"),
        ] {
            cleanup = combine(
                cleanup,
                control.execute(sql).map(|_| ()).map_err(Into::into),
            );
        }
        combine(primary, cleanup)
    }
}
