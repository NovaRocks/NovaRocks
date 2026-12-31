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

use super::{
    CATALOG, ManagedMvRestFixture, Scenario, ScenarioContext, ScenarioDeclaration,
    ScenarioFeatures, ScenarioFixture, ScenarioLaunchConfig, SqlSession, TrinoValue, WORKERS,
    connect, require_preconfigured_catalog, require_three_backends, select_catalog_and_database,
};
use crate::actors::sql::{integer_column, single_integer};
use anyhow::{Context, Result, ensure};
use std::{path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct SnapshotRecovery(Mutex<Option<ManagedMvRestFixture>>);

impl Scenario for SnapshotRecovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("table-maintenance")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PrivateStockRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
    }
    fn name(&self) -> &'static str {
        "table-maintenance/snapshot-recovery"
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let (rest, launch) = ManagedMvRestFixture::start_stock(root, CATALOG, deadline)?;
        *self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Recovery fixture lock poisoned"))? = Some(rest);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        if let Some(mut rest) = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Recovery fixture lock poisoned"))?
            .take()
        {
            rest.shutdown()?;
        }
        Ok(())
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut sql = connect(context)?;
        require_preconfigured_catalog(&mut sql, CATALOG, context.deadline())?;
        sql.execute(format!("CREATE SCHEMA {CATALOG}.ns"))?;
        select_catalog_and_database(context, &mut sql, CATALOG)?;
        context.action("capture the two independent roots of a replaced Iceberg table");
        sql.execute("CREATE TABLE orders AS SELECT 7 AS id, 120 AS amount")?;
        let a = head(&mut sql)?;
        sql.execute("ALTER TABLE orders EXECUTE create_tag(name => 'saved', replace => false, if_not_exists => false)")?;
        sql.execute("CREATE OR REPLACE TABLE orders AS SELECT 8 AS id, 'second' AS remark")?;
        let b = head(&mut sql)?;
        ensure!(a != b);
        ensure!(
            single_integer(
                &sql.execute("SELECT count(*) FROM \"orders$snapshots\" WHERE parent_id IS NULL")?
            )? == 2
        );
        ensure!(single_integer(&sql.execute("SELECT id FROM orders")?)? == 8);

        context
            .action("recover a non-ancestor with ALTER and verify current and historical schemas");
        let result = sql.execute(format!(
            "ALTER TABLE orders EXECUTE rollback_to_snapshot(snapshot_id => {a})"
        ))?;
        ensure!(
            result.is_result_set()
                && result.rows.is_empty()
                && result.columns.len() == 2
                && result.columns[0].name == "metric_name"
                && result.columns[1].name == "metric_value"
                && result.update_count.is_none(),
            "unexpected rollback metrics {result:?}"
        );
        verify_restored(&mut sql, a, b)?;
        history(&mut sql, &[a, b, a])?;
        sql.execute(format!(
            "ALTER TABLE orders EXECUTE rollback_to_snapshot({a})"
        ))?;
        history(&mut sql, &[a, b, a])?;

        context.action("switch roots through the catalog CALL with positional and named arguments");
        let result = sql.execute(format!(
            "CALL {CATALOG}.system.rollback_to_snapshot('ns','orders',{b})"
        ))?;
        ensure!(
            result.update_type.as_deref() == Some("CALL") && result.update_count.is_none(),
            "unexpected CALL completion {result:?}"
        );
        ensure!(head(&mut sql)? == b);
        sql.execute(format!("CALL {CATALOG}.system.rollback_to_snapshot(snapshot_id => {a}, \"TABLE\" => 'orders', \"SCHEMA\" => 'ns')"))?;
        verify_restored(&mut sql, a, b)?;
        history(&mut sql, &[a, b, a, b, a])?;

        context.action("write with the current schema using the restored parent");
        sql.execute("INSERT INTO orders VALUES (9, 'new')")?;
        let c = head(&mut sql)?;
        ensure!(
            single_integer(&sql.execute(format!(
                "SELECT parent_id FROM \"orders$snapshots\" WHERE snapshot_id={c}"
            ))?)?
                == a
        );
        ensure!(integer_column(&sql.execute("SELECT id FROM orders ORDER BY id")?)? == [7, 9]);
        Ok(())
    }
}

fn head(sql: &mut SqlSession) -> Result<i64> {
    single_integer(&sql.execute("SELECT snapshot_id FROM \"orders$refs\" WHERE name='main'")?)
        .context("read main snapshot ID")
}
fn history(sql: &mut SqlSession, expected: &[i64]) -> Result<()> {
    let actual = integer_column(
        &sql.execute("SELECT snapshot_id FROM \"orders$history\" ORDER BY made_current_at")?,
    )?;
    ensure!(
        actual == expected,
        "unexpected main history {actual:?}, expected {expected:?}"
    );
    Ok(())
}
fn verify_restored(sql: &mut SqlSession, a: i64, b: i64) -> Result<()> {
    ensure!(head(sql)? == a);
    let rows = sql.execute("SELECT id, remark FROM orders")?.rows;
    ensure!(
        rows == [vec![TrinoValue::Integer(7), TrinoValue::Null]],
        "unexpected current rows {rows:?}"
    );
    ensure!(
        single_integer(&sql.execute(format!("SELECT amount FROM orders FOR VERSION AS OF {a}"))?)?
            == 120
    );
    ensure!(
        single_integer(&sql.execute(format!("SELECT id FROM orders FOR VERSION AS OF {b}"))?)? == 8
    );
    ensure!(
        single_integer(
            &sql.execute("SELECT snapshot_id FROM \"orders$refs\" WHERE name='saved'")?
        )? == a
    );
    ensure!(
        integer_column(&sql.execute(
            "SELECT DISTINCT snapshot_id FROM \"orders$history\" WHERE is_current_ancestor"
        )?)? == [a]
    );
    Ok(())
}
