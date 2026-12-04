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

use super::distinct_fixture::uuid;
use super::*;
use serde_json::json;

const NEGATIVE_ZERO: u32 = 0x8000_0000;
const POSITIVE_ZERO: u32 = 0x0000_0000;

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
) -> Result<()> {
    let rest = fixture.rest_uri();
    sql.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let mut proof = Vec::new();
    for (name, removed, keep_both, expected_bits) in [
        ("remove_negative_zero", 1, true, POSITIVE_ZERO),
        ("remove_positive_zero", 2, true, NEGATIVE_ZERO),
        ("replace_negative_zero", 1, false, POSITIVE_ZERO),
    ] {
        let source = format!("source_{name}");
        let result = format!("mv_{name}");
        let source_sql = format!("system_mv_external.ns.{source}");
        let result_sql = format!("system_mv_external.ns.{result}");
        execute(
            context,
            &mut sql,
            "create an independent REAL extremum source",
            &format!(
                "CREATE TABLE {source_sql} (id BIGINT NOT NULL, reading REAL) WITH (format_version = 3)"
            ),
        )?;
        let values = if keep_both {
            "ROW(1, REAL '-0.0'), ROW(2, REAL '0.0')"
        } else {
            "ROW(1, REAL '-0.0')"
        };
        execute(
            context,
            &mut sql,
            "seed independently addressed signed zero rows",
            &format!("INSERT INTO {source_sql} VALUES {values}"),
        )?;
        let before_rows = source_bits(context, &mut sql, &source_sql)?;
        let expected_before = if keep_both {
            vec![(1, NEGATIVE_ZERO), (2, POSITIVE_ZERO)]
        } else {
            vec![(1, NEGATIVE_ZERO)]
        };
        ensure!(
            before_rows == expected_before,
            "the original file did not preserve both REAL bit patterns"
        );
        let from = load_metadata(context, rest, "ns", &source)?;
        let from_id = window_snapshot(&from)?;
        execute(
            context,
            &mut sql,
            "declare the floating extremum view without a representative proof",
            &format!(
                "CREATE MATERIALIZED VIEW {result_sql} AS SELECT MIN(reading) AS mn, MAX(reading) AS mx FROM {source_sql}"
            ),
        )?;
        let empty = EmptyMaterialization::observe(context, rest, &result)?;
        let refresh = format!("REFRESH MATERIALIZED VIEW {result_sql}");
        let first = empty.require_refusal(context, &mut sql, rest, proxy, &refresh)?;

        execute(
            context,
            &mut sql,
            "retract only the specified signed zero by original source ID",
            &format!("DELETE FROM {source_sql} WHERE id = {removed}"),
        )?;
        if !keep_both {
            execute(
                context,
                &mut sql,
                "insert the opposite sign at the same original ID before the next refresh",
                &format!("INSERT INTO {source_sql} VALUES ROW(1, REAL '0.0')"),
            )?;
        }
        let to = load_metadata(context, rest, "ns", &source)?;
        let to_id = window_snapshot(&to)?;
        ensure!(uuid(&from)? == uuid(&to)? && from_id != to_id);
        let expected_id = if keep_both { 3 - removed } else { removed };
        ensure!(source_bits(context, &mut sql, &source_sql)? == [(expected_id, expected_bits)]);
        let ordinary = query(
            context,
            &mut sql,
            &format!(
                "SELECT MIN(reading), MAX(reading) FROM {source_sql} FOR VERSION AS OF {to_id}"
            ),
            "evaluate the original ordinary extremum at the frozen To snapshot",
        )?;
        let [row] = ordinary.rows.as_slice() else {
            bail!("ordinary extrema did not return their one global group");
        };
        let [TrinoValue::Real(min), TrinoValue::Real(max)] = row.as_slice() else {
            bail!("ordinary extrema did not retain their two REAL result carriers");
        };
        let oracle = [min.to_bits(), max.to_bits()];
        ensure!(oracle == [expected_bits; 2]);
        let second = empty.require_refusal(context, &mut sql, rest, proxy, &refresh)?;
        proof.push(json!({
            "case": name, "from": from_id, "to": to_id, "source_uuid": uuid(&from)?,
            "initial_bits": before_rows, "ordinary_extrema_bits": oracle,
            "result": result, "result_uuid": uuid(&empty.result)?,
            "state": empty.state_name, "state_uuid": uuid(&empty.state)?,
            "initial_refusal": first, "later_refusal": second,
        }));
        execute(
            context,
            &mut sql,
            "drop the unsupported view through its normal owner",
            &format!("DROP MATERIALIZED VIEW {result_sql}"),
        )?;
        execute(
            context,
            &mut sql,
            "drop its independent REAL source",
            &format!("DROP TABLE {source_sql}"),
        )?;
    }
    execute(
        context,
        &mut sql,
        "drop the floating-extremum test namespace",
        "DROP SCHEMA system_mv_external.ns",
    )?;
    fs::write(
        context
            .scenario_root()
            .join("floating-extrema-refusal.json"),
        serde_json::to_vec_pretty(&proof)?,
    )?;
    Ok(())
}

fn source_bits(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    source: &str,
) -> Result<Vec<(i64, u32)>> {
    query(
        context,
        sql,
        &format!("SELECT id, reading FROM {source} ORDER BY id"),
        "read the original typed REAL payloads",
    )?
    .rows
    .iter()
    .map(|row| match row.as_slice() {
        [TrinoValue::Integer(id), TrinoValue::Real(value)] => Ok((*id, value.to_bits())),
        _ => bail!("source signed-zero bit oracle returned different row types: {row:?}"),
    })
    .collect()
}

struct EmptyMaterialization {
    storage: String,
    result: Value,
    state_name: String,
    state: Value,
}

impl EmptyMaterialization {
    fn observe(context: &ScenarioContext, rest: &str, result_name: &str) -> Result<Self> {
        let storage = current_mv_storage_name(context, rest, "ns", result_name)?;
        let result = load_metadata(context, rest, "ns", &storage)?;
        let (state_name, state_uuid) = state_binding(&result)?;
        let state = load_metadata(context, rest, "ns", &state_name)?;
        ensure!(uuid(&state)? == state_uuid);
        for metadata in [&result, &state] {
            let snapshotless = match metadata.get("snapshots") {
                None | Some(Value::Null) => true,
                Some(Value::Array(snapshots)) => snapshots.is_empty(),
                _ => false,
            };
            let no_current = match metadata.get("current-snapshot-id") {
                None | Some(Value::Null) => true,
                Some(Value::Number(id)) => id.as_i64() == Some(-1),
                _ => false,
            };
            ensure!(snapshotless && no_current && metadata["refs"].get("main").is_none());
        }
        Ok(Self {
            storage,
            result,
            state_name,
            state,
        })
    }

    fn require_refusal(
        &self,
        context: &mut ScenarioContext,
        sql: &mut SqlSession,
        rest: &str,
        proxy: &FixtureControl,
        refresh: &str,
    ) -> Result<novarocks_test_trino_client::TrinoError> {
        let before_s = proxy.mutation_counts("ns", &self.storage);
        let before_t = proxy.mutation_counts("ns", &self.state_name);
        let action = "require an unsupported floating extremum before any T or S mutation";
        context.remaining(action)?;
        context.action(action);
        let error = match sql.execute(refresh) {
            Err(StatementFailure::Trino(error)) => error,
            other => bail!("refresh did not return a typed public refusal: {other:?}"),
        };
        ensure!(
            error.error_name == "NOT_SUPPORTED"
                && error.error_type == "USER_ERROR"
                && error.error_code == 13
                && error.message
                    == "[query.execution.unsupported] Unsupported: Aggregate definition has no complete private state computation",
            "refresh did not reach the private aggregate eligibility boundary: {error:?}"
        );
        ensure!(proxy.mutation_counts("ns", &self.storage) == before_s);
        ensure!(proxy.mutation_counts("ns", &self.state_name) == before_t);
        ensure!(load_metadata(context, rest, "ns", &self.storage)? == self.result);
        ensure!(load_metadata(context, rest, "ns", &self.state_name)? == self.state);
        Ok(error)
    }
}
