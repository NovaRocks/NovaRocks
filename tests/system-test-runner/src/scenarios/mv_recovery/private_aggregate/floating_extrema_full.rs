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
            "declare the floating extremum view for full recomputation",
            &format!(
                "CREATE MATERIALIZED VIEW {result_sql} AS SELECT MIN(reading) AS mn, MAX(reading) AS mx FROM {source_sql}"
            ),
        )?;
        let storage = current_mv_storage_name(context, rest, "ns", &result)?;
        let initial = load_metadata(context, rest, "ns", &storage)?;
        let refresh = format!("REFRESH MATERIALIZED VIEW {result_sql}");
        let before = proxy.mutation_counts("ns", &storage);
        expect_update_count(
            &query(
                context,
                &mut sql,
                &refresh,
                "publish the first REAL extrema",
            )?,
            1,
        )?;
        require_content_commit_count(before, proxy.mutation_counts("ns", &storage), 1)?;
        let first = load_metadata(context, rest, "ns", &storage)?;
        ensure!(uuid(&initial)? == uuid(&first)?);
        require_result_only(&first, from_id)?;
        let first_bits = result_bits(context, &mut sql, &result_sql)?;
        // Equal inputs can tie on either sign. The single survivor below cannot.
        ensure!(
            first_bits
                .iter()
                .all(|bits| *bits == NEGATIVE_ZERO || (keep_both && *bits == POSITIVE_ZERO))
        );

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
        let before = proxy.mutation_counts("ns", &storage);
        let plan = mv_text_lines(&sql.execute(format!("EXPLAIN {refresh}"))?)?;
        ensure!(
            plan.iter().any(|(line,)| line == "MV refresh: FullReplace"),
            "{plan:?}"
        );
        ensure!(before == proxy.mutation_counts("ns", &storage));
        expect_update_count(
            &query(
                context,
                &mut sql,
                &refresh,
                "recompute after a signed zero retraction",
            )?,
            1,
        )?;
        require_content_commit_count(before, proxy.mutation_counts("ns", &storage), 1)?;
        let second = load_metadata(context, rest, "ns", &storage)?;
        ensure!(
            uuid(&first)? == uuid(&second)?
                && window_snapshot(&first)? != window_snapshot(&second)?
        );
        require_result_only(&second, to_id)?;
        let actual = result_bits(context, &mut sql, &result_sql)?;
        ensure!(
            actual == oracle,
            "stored extrema {actual:?} differ from ordinary extrema {oracle:?}"
        );
        proof.push(json!({
            "case": name, "from": from_id, "to": to_id, "source_uuid": uuid(&from)?,
            "initial_bits": before_rows, "ordinary_extrema_bits": oracle,
            "result": result, "result_uuid": uuid(&second)?, "plan": plan,
            "first": window_snapshot(&first)?, "second": window_snapshot(&second)?,
            "first_bits": first_bits, "second_bits": actual,
        }));
        execute(
            context,
            &mut sql,
            "drop the fully recomputed view through its normal owner",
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
        context.scenario_root().join("floating-extrema-full.json"),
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

fn require_result_only(metadata: &Value, source: i64) -> Result<()> {
    require_window_metadata_watermark(metadata, source)?;
    let graph = crate::scenarios::mv_uea7_documents::wire::Graph::from_metadata(metadata)?;
    let binding = window_record(metadata)?
        .binding
        .context("missing binding")?;
    let body = graph
        .versions
        .get(&binding)
        .context("missing binding document")?
        .bytes()?;
    ensure!(
        !proto_fields(&body)?.iter().any(|(tag, _)| *tag == 7),
        "floating extrema unexpectedly allocated private state"
    );
    Ok(())
}

fn result_bits(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    result: &str,
) -> Result<[u32; 2]> {
    let stored = query(
        context,
        sql,
        &format!("SELECT mn, mx FROM {result}"),
        "read the published extrema",
    )?;
    let [row] = stored.rows.as_slice() else {
        bail!("expected one published global group")
    };
    let [TrinoValue::Real(min), TrinoValue::Real(max)] = row.as_slice() else {
        bail!("published extrema did not retain REAL carriers")
    };
    Ok([min.to_bits(), max.to_bits()])
}
