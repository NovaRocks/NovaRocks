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

//! Explicit, immutable reference warehouse only. Keep the unsorted LIMIT
//! relation separate from deterministic SQL goldens.
use super::*;

pub(super) struct Pushdown;
impl Scenario for Pushdown {
    fn name(&self) -> &'static str {
        "connector/paimon-pushdown"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&SHARED_PAIMON_INPUTS)
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        paimon_launch_config(root, "paimon_push", &load_shared_fixture("schema")?, None)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        verify_fixture(&load_shared_fixture("schema")?.root)?;
        let baseline = resource_baseline(context)?;
        let mut sql = connect(context, "connect Paimon pushdown control")?;
        let off = "WITH SESSION allow_pushdown_into_connectors = false ";
        for prefix in [off, "", "", off] {
            let data = "paimon_push.fixture.orders_limit";
            let residual = format!(
                "{prefix}SELECT order_id FROM {data} WHERE dt = DATE '2026-12-30' AND mod(amount,30)=10 LIMIT 2"
            );
            let mut rows = sql.execute(residual).and_then(paimon_integer_rows)?;
            rows.sort_unstable();
            ensure!(
                rows == [3, 4],
                "LIMIT removed candidates for the residual predicate"
            );
            let query = format!("{prefix}SELECT * FROM {data} LIMIT 2");
            let plan = sql.execute(format!("EXPLAIN {query}"))?;
            let text = format!("{:?}", plan.rows);
            context.action(format!("Paimon LIMIT plan {} {text}", plan.query_id));
            ensure!(
                text.contains("connector-operations") == prefix.is_empty(),
                "unexpected remote operations"
            );
            ensure!(text.contains("LIMIT"), "lost the global LIMIT");
            let result = sql.execute(query)?;
            context.action(format!("Paimon LIMIT query {}", result.query_id));
            ensure!(result.rows.len() == 2, "wrong LIMIT row count");
            let mut seen = std::collections::BTreeSet::new();
            for row in result.rows {
                let [TrinoValue::Integer(id), amount, _] = row.as_slice() else {
                    bail!("unexpected order row")
                };
                ensure!(
                    seen.insert(*id)
                        && matches!(
                            (id, amount),
                            (1, TrinoValue::Integer(50))
                                | (2, TrinoValue::Null)
                                | (3 | 4, TrinoValue::Integer(10))
                        ),
                    "duplicate or unknown order"
                );
            }
            let narrow=sql.execute(format!("{prefix}SELECT order_id FROM paimon_push.fixture.orders_wide WHERE dt=DATE '2026-12-30' ORDER BY order_id"))?;
            context.action(format!("Paimon narrow read {}", narrow.query_id));
            ensure!(
                paimon_integer_rows(narrow)? == [1, 2],
                "partition filter lost a row"
            );
        }
        await_resource_convergence(context, &baseline, "Paimon pushdown reads")
    }
}
