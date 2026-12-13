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

//! Array concat preserves byte views and rejects a real List offset overflow.

use super::execution_failure::{
    INDEPENDENT_SQL, NEXT_SQL, assert_text_rows, run_original_pending, run_rejection_policy,
};
use super::sql_execution_controls::{SqlIntentOwner, StatementSpec};
use crate::actors::sql::SqlSession;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::QueryLifecycleStructuredSnapshot;
use novarocks_execution_types::failure::{
    FailureClass, FailureEvidence, RepresentationBoundary, domain,
};
use std::{path::Path, time::Instant};

// Each level repeats the same inexpensive UNKNOWN child list. The last concat
// needs 2^31 child slots, which one List offset cannot represent.
const REQUIRED_BACKENDS: usize = 3;

fn representation_sql() -> String {
    let inputs = ["items"; 32].join(", ");
    format!(
        "WITH leaf AS (SELECT repeat(NULL, 65535 + CAST(sleep(0) AS BIGINT)) AS items \
                      FROM TABLE(sequence(1, 1))), \
                middle AS (SELECT concat({inputs}) AS items FROM leaf), \
                large AS (SELECT concat({inputs}) AS items FROM middle) \
         SELECT CAST(cardinality(concat({inputs})) AS VARCHAR) AS payload FROM large"
    )
}

// These aliases have 2 GiB of logical text and only 2048 child slots.
fn repeated_view_bytes_sql() -> String {
    let elements = ["cell"; 32].join(", ");
    let inputs = ["items"; 64].join(", ");
    format!(
        "SELECT CAST(cardinality(concat({inputs})) AS VARCHAR) AS payload \
         FROM (SELECT ARRAY[{elements}] AS items \
               FROM (SELECT rpad('', 1048575 + CAST(sleep(0) AS BIGINT), 'x') AS cell \
                     FROM TABLE(sequence(1, 1))) AS text_source) AS array_source"
    )
}

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![Box::new(RepresentationRecoveryPolicy::default())]
}
#[derive(Default)]
struct RepresentationRecoveryPolicy {
    intent: SqlIntentOwner,
}
impl Scenario for RepresentationRecoveryPolicy {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "original SQL and typed representation rejection",
            ))
    }
    fn name(&self) -> &'static str {
        "execution-failure/representation-recovery-policy"
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == REQUIRED_BACKENDS,
            "representation rejection requires 1FE+3BE"
        );
        let rejected = StatementSpec {
            sql: representation_sql(),
            faults: vec![],
            observations: (0..cluster_size)
                .flat_map(|index| {
                    [1, 2].map(move |attempt| {
                        (
                            index,
                            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                            Some(attempt),
                        )
                    })
                })
                .collect(),
        };
        let healthy = |sql: &str| StatementSpec {
            sql: sql.into(),
            faults: vec![],
            observations: (0..cluster_size)
                .map(|index| {
                    (
                        index,
                        novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                        None,
                    )
                })
                .collect(),
        };
        Ok(Some(self.intent.freeze(
            vec![rejected, healthy(NEXT_SQL), healthy(INDEPENDENT_SQL)],
            &[],
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_rejection_policy(
            context,
            &self.intent,
            FailureClass::Representation,
            assert_list_concat_single_output,
        )?;
        let deadline = context.deadline();
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = session.submit(repeated_view_bytes_sql())?;
        let result = run_original_pending(&mut session, pending, deadline)?;
        assert_text_rows(&result, &["2048"])?;
        context.action("verified the original repeated-text array cardinality");
        Ok(())
    }
}

fn assert_list_concat_single_output(terminal: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    ensure!(
        terminal.execution_id.is_some() && terminal.attempt_id == 1,
        "List concatenation rejection replaced its original attempt"
    );
    let fact = terminal
        .failure_fact
        .context("selected terminal omitted its authoritative Representation facts")?;
    ensure!(
        fact.class() == FailureClass::Representation
            && fact.evidence() == FailureEvidence::Originating
            && fact.reason().domain() == domain::KERNEL.get()
            && fact.reason().code() == 320,
        "List concatenation rejected with another original cause: {fact:?}"
    );
    ensure!(
        fact.resource().is_none(),
        "List concatenation extent acquired invented resource measurements"
    );
    // The List offset author reports the complete output extent before
    // constructing the output. There is no row-specific error to journal.
    ensure!(
        fact.row_position().is_none(),
        "outer List extent acquired an unauthored row position"
    );
    let representation = fact
        .representation()
        .context("List concatenation extent lost its physical boundary facts")?;
    ensure!(
        representation.boundary == RepresentationBoundary::SingleOutput
            && representation.layout.domain == domain::KERNEL
            && representation.layout.code.get() == 63
            && representation.required == Some(i32::MAX as u64 + 1)
            && representation.extent_limit == Some(i32::MAX as u64)
            && representation.representable_prefix.is_none(),
        "List concatenation extent changed its required size, limit, layout, or prefix: {representation:?}"
    );
    ensure!(
        terminal.worker_participations_converged,
        "Representation failure lacked actual Worker context convergence"
    );
    Ok(())
}
