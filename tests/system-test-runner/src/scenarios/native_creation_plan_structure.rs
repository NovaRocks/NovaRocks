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

//! A deep expression must reach the original Native Task and return its rows.

use std::{collections::BTreeSet, fs, path::Path, time::Instant};

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_failpoint::observation_marker::ObservationAction;
use novarocks_test_trino_client::{StatementFailure, TrinoValue};
use serde_json::json;

use crate::{
    actors::sql::SqlSession,
    scenario::{Scenario, ScenarioContext, ScenarioDeclaration, ScenarioLaunchConfig},
    scenarios::{
        declarations,
        native_sql_controls::{SelectedStatement, SqlIntentOwner, StatementSpec},
        query_lifecycle, task_evidence,
    },
};

use super::{
    REQUIRED_BACKENDS, constant_capacity::task_markers::await_exact_plan_structure, creation_merge,
    require_three_backends,
};

pub(in crate::scenarios) const NAME: &str = "native-creation/plan-structure";

const DEPTHS: [(&str, usize); 2] = [("shallow", 12), ("deep", 110)];
const INPUT: [i64; 5] = [0, 1, 55, 110, 111];

#[derive(Default)]
pub(super) struct PlanStructure {
    intent: SqlIntentOwner,
}

impl Scenario for PlanStructure {
    fn name(&self) -> &'static str {
        NAME
    }

    fn declaration(&self) -> ScenarioDeclaration {
        declarations::for_module("native_creation", NAME, self.is_explicit_stage(), false)
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            profile == LaunchProfile::FaultScenario,
            "plan structure requires managed Native Task observation"
        );
        Ok(())
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        binary: &Path,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let statements = DEPTHS
            .into_iter()
            .map(|(_, depth)| StatementSpec {
                sql: nested_if(depth),
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|index| (index, ObservationAction::TaskProtocol.as_str(), None))
                    .collect(),
            })
            .collect();
        Ok(Some(self.intent.freeze(
            statements,
            &[],
            cluster_size,
            binary,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let ids = context.process_ids();
        ensure!(
            std::iter::once(ids.frontend)
                .chain(ids.backends)
                .collect::<BTreeSet<_>>()
                .len()
                == REQUIRED_BACKENDS + 1,
            "plan structure requires independent Native role processes",
        );
        let idle = query_lifecycle::resource_snapshot(context)?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let primary = (|| {
            for (ordinal, (label, depth)) in DEPTHS.into_iter().enumerate() {
                let selected = self.intent.take(ordinal)?;
                run_statement(context, &mut session, &selected, label, depth)?;
            }
            Ok(())
        })();
        creation_merge(
            primary,
            query_lifecycle::await_resource_convergence(context, &idle),
        )
    }
}

fn nested_if(depth: usize) -> String {
    let mut expression = String::from("-1");
    for value in (1..=depth).rev() {
        expression = format!("IF(x = {value}, {value}, {expression})");
    }
    format!("SELECT x, {expression} AS y FROM (VALUES 0, 1, 55, 110, 111) AS t(x) ORDER BY x")
}

fn run_statement(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    selected: &SelectedStatement,
    label: &str,
    depth: usize,
) -> Result<()> {
    let root = context.scenario_root().to_owned();
    fs::write(root.join(format!("{label}.sql")), &selected.sql)?;
    let pending = session.submit(&selected.sql)?;
    let query_id = pending.query_id.clone();
    let continuation = pending.initial_next_uri.is_some();
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = session.run_pending(pending);
    let needs_cancel =
        matches!(&result, Err(error) if !matches!(error, StatementFailure::Trino(_)));
    let deadline = context.deadline();
    let primary = (|| {
        let output =
            result.with_context(|| format!("read the {label} statement to its terminal page"))?;
        ensure!(
            continuation && output.query_id == query_id && output.pages >= 2,
            "missing original Trino terminal GET"
        );
        let expected = INPUT.map(|x| {
            vec![
                TrinoValue::Integer(x),
                TrinoValue::Integer(if (1..=depth as i64).contains(&x) {
                    x
                } else {
                    -1
                }),
            ]
        });
        ensure!(
            output.rows == expected,
            "{label} result differs: {:?}",
            output.rows
        );
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        let backends =
            task_evidence::assert_query_completed_across_boundary(context, &terminal, label)?;
        let execution = terminal
            .execution_id
            .as_deref()
            .context("missing terminal Native execution")?;
        // The baseline source-depth refusal for this very statement is
        // recorded separately. The running Task reports its actual use depth.
        let expected_depth = if depth == 12 {
            12..=96
        } else {
            110..=usize::MAX
        };
        let tasks =
            await_exact_plan_structure(context, selected, execution, &backends, expected_depth)?;
        fs::write(
            root.join(format!("{label}.json")),
            serde_json::to_vec_pretty(&json!({
                "query_id": query_id, "execution_id": execution, "pages": output.pages,
                "rows": format!("{:?}", output.rows), "terminal_page": true, "released_tasks": tasks,
            }))?,
        )?;
        Ok(())
    })();
    let cancelled = if needs_cancel {
        cancel.delete(deadline).map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    let drained = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    creation_merge(primary, creation_merge(cancelled, drained))
}
