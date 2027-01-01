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

//! Read selectors from the verified publication. Never assume that snapshot
//! numbering starts at one or that crossing a schema barrier advances data.
use super::*;

pub(super) fn history(control: &mut SqlSession, catalog: &str, root: &Path) -> Result<()> {
    let formats: Value = serde_json::from_slice(&fs::read(root.join("formats.json"))?)?;
    let inputs = &formats["history"];
    let id = inputs["id"]
        .as_i64()
        .filter(|v| *v > 0)
        .context("missing historical snapshot")?;
    let instant = inputs["instant"]
        .as_str()
        .context("missing historical instant")?;
    ensure!(
        instant.len() == 23
            && instant
                .bytes()
                .all(|c| c.is_ascii_digit() || b" -:.".contains(&c)),
        "invalid receipt timestamp"
    );
    let table = format!("{catalog}.fixture.append_rename");
    for selector in [
        format!("VERSION AS OF {id}"),
        "VERSION AS OF 'before_rename'".into(),
        format!("TIMESTAMP AS OF TIMESTAMP '{instant} UTC'"),
    ] {
        let rows = control
            .execute(format!(
                "SELECT id, old_name FROM {table} FOR {selector} ORDER BY id"
            ))
            .and_then(paimon_int_text)?;
        ensure!(
            rows == [(1, "before-a".into()), (2, "before-b".into())],
            "historical fields or rows changed"
        );
    }
    let joined=control.execute(format!("SELECT c.id,c.name,h.old_name FROM {table} c JOIN {table} FOR VERSION AS OF {id} AS h ON c.id=h.id ORDER BY c.id")).and_then(paimon_int_text_text)?;
    ensure!(
        joined
            == [
                (1, "before-a".into(), "before-a".into()),
                (2, "before-b".into(), "before-b".into())
            ],
        "current and historical definitions collapsed"
    );
    Ok(())
}

pub(super) struct SystemTables;
impl Scenario for SystemTables {
    fn name(&self) -> &'static str {
        "connector/paimon-system-tables"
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
        paimon_launch_config(root, "paimon_sys", &load_shared_fixture("schema")?, None)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixture = load_shared_fixture("schema")?;
        verify_fixture(&fixture.root)?;
        let baseline = resource_baseline(context)?;
        let mut control = connect(context, "connect Paimon history session")?;
        history(&mut control, "paimon_sys", &fixture.root)?;
        for suffix in ["schemas", "snapshots", "partitions", "files"] {
            let name = format!("append_rename${suffix}");
            for columns in ["*", "count(*)"] {
                expect_error_any(
                    control.execute(format!(
                        "SELECT {columns} FROM paimon_sys.fixture.\"{name}\""
                    )),
                    &[
                        "paimon system reads require",
                        "unsupported",
                        "not found",
                        "does not exist",
                        "invalid paimon",
                    ],
                    "unbudgeted Paimon system read",
                )?;
            }
            let rows = control
                .execute(format!(
                    "WITH \"{name}\" AS (SELECT 7 AS n) SELECT n FROM \"{name}\""
                ))
                .and_then(paimon_integer_rows)?;
            ensure!(rows == [7], "system suffix overrode a CTE");
        }
        await_resource_convergence(context, &baseline, "Paimon historical reads")
    }
}
