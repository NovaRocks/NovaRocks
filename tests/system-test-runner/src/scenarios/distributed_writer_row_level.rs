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

//! MySQL logical mutation counts, selected-action multiplicity and atomicity.
//!
//! These checks extend the original row-level scenario, using its isolated
//! warehouse, connection, process topology and resource/exit owners. SQL
//! golden output does not expose a DML OK packet's affected rows. Expected
//! rows below are calculated from the stated I/U/D inputs, never from writer
//! artifacts, a profile or a second implementation of event expansion.
use super::*;
use crate::scenarios::statement_usage::{self, Check};
#[path = "distributed_writer_dop_observation.rs"]
pub(super) mod dop_observation;
#[path = "distributed_writer_same_file.rs"]
mod same_file;

pub(super) const CATALOG: &str = "row_level_writer";
pub(super) const DATABASE: &str = "row_level_writer_db";

fn unmatched_merge_sql(catalog: &str, database: &str, dop: i32) -> String {
    let table = format!("{catalog}.{database}.unmatched_target_{dop}");
    let source = format!("{catalog}.{database}.unmatched_source_{dop}");
    format!(
        "MERGE INTO {table} t USING {source} s ON t.id=s.id \
         WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v \
         WHEN NOT MATCHED AND s.selected THEN INSERT (id,v) VALUES(s.id,s.v)"
    )
}

fn mixed_merge_sql(catalog: &str, database: &str, dop: i32) -> String {
    format!(
        "MERGE INTO {catalog}.{database}.logical_mix_{dop} t \
         USING {catalog}.{database}.logical_mix_source_{dop} s ON t.id=s.id \
         WHEN MATCHED AND s.id<>3 THEN UPDATE SET v=s.v \
         WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)"
    )
}

pub(super) const MULTI_FILE_DV_OBSERVATION: usize = 4;
pub(super) const V2_POSITION_OBSERVATION: usize = 5;
pub(super) const INITIAL_DELETE_DOP: i32 = 4;
const MIXED_MERGE_OBSERVATION_START: usize = 6;
const DUPLICATE_START: usize = MIXED_MERGE_OBSERVATION_START + 2;
const DUPLICATES_PER_DOP: usize = 5;
const CLAUSE_START: usize = DUPLICATE_START + 2 * DUPLICATES_PER_DOP;
pub(super) const OBSERVATION_COUNT: usize = CLAUSE_START + 2;

fn insert_only_sql(table: &str, source: &str) -> String {
    format!(
        "MERGE INTO {table} t USING {source} s ON t.id=s.id WHEN NOT MATCHED AND s.selected THEN INSERT (id,v) VALUES(s.id,s.v)"
    )
}

fn duplicate_observations(dop: i32) -> impl Iterator<Item = StatementSpec> {
    let actions = [MatchedAction::Update, MatchedAction::Delete]
        .into_iter()
        .flat_map(move |action| {
            let label = action.label();
            let table = format!("{CATALOG}.{DATABASE}.selected_{label}_{dop}");
            let source = format!("{CATALOG}.{DATABASE}.selected_source_{label}_{dop}");
            [3, 4].map(|case| selected_action_sql(&table, &source, action, case))
        });
    let insert = insert_only_sql(
        &format!("{CATALOG}.{DATABASE}.unmatched_target_{dop}"),
        &format!("{CATALOG}.{DATABASE}.unmatched_source_{dop}"),
    );
    actions.chain([insert]).map(|sql| StatementSpec {
        sql,
        faults: vec![],
        observations: vec![],
    })
}

pub(super) fn initial_delete_sql(v3: bool) -> String {
    let target = if v3 {
        "row_level_dv"
    } else {
        "row_level_positional"
    };
    format!("DELETE FROM {CATALOG}.{DATABASE}.{target} WHERE id IN (1, 5, 9)")
}

fn writer_observation(sql: String, cluster_size: usize) -> StatementSpec {
    use novarocks_observation_markers::ObservationAction;
    StatementSpec {
        sql,
        faults: vec![],
        observations: (0..cluster_size)
            .flat_map(|index| {
                [
                    (index, ObservationAction::WriterMarker.as_str(), None),
                    (index, ObservationAction::TaskProtocol.as_str(), None),
                ]
            })
            .collect(),
    }
}

pub(super) fn observation_specs(cluster_size: usize) -> Vec<StatementSpec> {
    [1, 4]
        .into_iter()
        .map(|dop| writer_observation(unmatched_merge_sql(CATALOG, DATABASE, dop), cluster_size))
        .chain(same_file::observation_specs(cluster_size))
        .chain([true, false].map(|v3| writer_observation(initial_delete_sql(v3), cluster_size)))
        .chain(
            [1, 4].map(|dop| {
                writer_observation(mixed_merge_sql(CATALOG, DATABASE, dop), cluster_size)
            }),
        )
        .chain([1, 4].into_iter().flat_map(duplicate_observations))
        .chain([2, 3].map(|version| {
            writer_observation(ordered_merge(CATALOG, DATABASE, version), cluster_size)
        }))
        .collect()
}

pub(super) fn assert_affected(
    result: &StatementResult,
    expected: u64,
    subject: &str,
) -> Result<()> {
    sql::expect_update_count(result, expected)
        .with_context(|| format!("{subject}: expected logical I+U+D={expected}"))
}

fn mutate(
    control: &mut SqlSession,
    table: &str,
    sql: &str,
    affected: u64,
    snapshots: i64,
    subject: &str,
) -> Result<()> {
    let before = snapshot_count(control, table)?;
    mutate_after_snapshot(
        control, table, sql, affected, snapshots, subject, before, None,
    )
}
fn mutate_after_snapshot(
    control: &mut SqlSession,
    table: &str,
    sql: &str,
    affected: u64,
    snapshots: i64,
    subject: &str,
    before: i64,
    pending: Option<(PendingStatement, Instant)>,
) -> Result<()> {
    let result = match pending {
        Some((pending, deadline)) => {
            let cancel = pending.cancel_handle();
            let outcome = control.run_pending(pending);
            let cleanup = if matches!(&outcome, Err(error) if !matches!(error, StatementFailure::Trino(_))) {
                cancel.delete(deadline).map_err(anyhow::Error::from)
            } else { Ok(()) };
            writer_statement_actor::combine(outcome.map_err(anyhow::Error::from), cleanup)
        }
        None => control.execute(sql).map_err(anyhow::Error::from),
    }
    .with_context(|| subject.to_owned())?;
    // Check this actual successful result before any metadata/read statement.
    assert_affected(&result, affected, subject)?;
    let after = snapshot_count(control, table)?;
    anyhow::ensure!(
        after - before == snapshots,
        "{subject}: snapshot delta={}, expected {snapshots}",
        after - before
    );
    Ok(())
}

fn assert_rows(
    control: &mut SqlSession,
    table: &str,
    expected: &[(i64, i64)],
    subject: &str,
) -> Result<()> {
    let actual: Vec<(i64, i64)> = writer_bigint_pairs(
        &control
            .execute(format!("SELECT id, v FROM {table} ORDER BY id, v"))
            .with_context(|| format!("{subject}: read complete target row bag"))?,
    )?;
    anyhow::ensure!(
        actual == expected,
        "{subject}: target rows={actual:?}, expected {expected:?}"
    );
    Ok(())
}

pub(super) fn run(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    observations: &SqlIntentOwner,
    partition_diagnostic: Option<(SelectedStatement, SelectedStatement)>,
    selected_update_diagnostic: Option<SelectedStatement>,
) -> Result<()> {
    for (index, dop) in [1, 4].into_iter().enumerate() {
        context.action(format!(
            "check logical row-level write contracts with requested DOP {dop}"
        ));
        control.execute(format!("SET SESSION task_concurrency = {dop}"))?;
        mixed_actions(
            context,
            control,
            catalog,
            database,
            dop,
            observations.take(MIXED_MERGE_OBSERVATION_START + index)?,
        )?;
        partition_movement(
            context,
            control,
            catalog,
            database,
            dop,
            partition_diagnostic.as_ref().filter(|_| dop == 1),
        )?;
        context.action(format!(
            "check old-file/current-spec Replace routing and COW peer retention with DOP {dop}"
        ));
        partition_replacement_after_spec_evolution(control, catalog, database, dop)?;
        let offset = DUPLICATE_START + index * DUPLICATES_PER_DOP;
        for (pair, action) in [MatchedAction::Update, MatchedAction::Delete]
            .into_iter()
            .enumerate()
        {
            selected_actions(
                context,
                control,
                catalog,
                database,
                dop,
                action,
                [
                    observations.take(offset + 2 * pair)?,
                    observations.take(offset + 2 * pair + 1)?,
                ],
                selected_update_diagnostic
                    .as_ref()
                    .filter(|_| dop == 1 && matches!(action, MatchedAction::Update)),
            )?;
        }
        unmatched_inserts(
            context,
            control,
            catalog,
            database,
            dop,
            observations.take(index)?,
            observations.take(offset + 4)?,
        )?;
        same_file::run(
            context,
            control,
            catalog,
            database,
            dop,
            observations.take(index + 2)?,
        )?;
    }
    for (index, version) in [2, 3].into_iter().enumerate() {
        ordered_effects(
            context,
            control,
            catalog,
            database,
            version,
            observations.take(CLAUSE_START + index)?,
        )?;
    }
    Ok(())
}

fn ordered_merge(catalog: &str, database: &str, version: i32) -> String {
    format!("MERGE INTO {catalog}.{database}.ordinal_target_{version} t USING {catalog}.{database}.ordinal_source_{version} s ON t.id=s.id
        WHEN MATCHED AND s.op=1 THEN DELETE
        WHEN MATCHED AND s.op=2 THEN DELETE
        WHEN MATCHED AND s.op=3 THEN UPDATE SET v=t.v+10
        WHEN MATCHED AND s.op=4 THEN UPDATE SET v=t.v+20")
}

fn ordered_effects(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    version: i32,
    selected: SelectedStatement,
) -> Result<()> {
    let target = format!("{catalog}.{database}.ordinal_target_{version}");
    let source = format!("{catalog}.{database}.ordinal_source_{version}");
    control.execute(format!(
        "CREATE TABLE {target} (id BIGINT,v BIGINT) WITH (format_version={version})"
    ))?;
    control.execute(format!(
        "CREATE TABLE {source} (id BIGINT,op INTEGER) WITH (format_version={version})"
    ))?;
    control.execute(format!(
        "INSERT INTO {target} VALUES (1,100),(2,200),(3,300),(4,400)"
    ))?;
    // Match the same three positions from distinct files in opposite order.
    let mut files = ["(1,1),(2,1),(3,3)", "(1,2),(2,3),(3,4)"];
    if version == 3 {
        files.reverse();
    }
    for file in files {
        control.execute(format!("INSERT INTO {source} VALUES {file}"))?;
    }
    let sources =
        writer_bigint(&control.execute(format!("SELECT COUNT(DISTINCT _file) FROM {source}"))?)?;
    anyhow::ensure!(sources == 2, "expected two independently committed sources");
    let before = all_write_counters(context)?;
    dop_observation::mutate_observed(
        context,
        control,
        &selected,
        &target,
        &ordered_merge(catalog, database, version),
        &before,
        dop_observation::MutationExpectation {
            dop: 4,
            affected: 6,
            reader_rows: None,
            geometry: if version == 2 {
                dop_observation::Geometry::OrderedV2
            } else {
                dop_observation::Geometry::OrderedV3
            },
            subject: "ordered clauses count six actions over three original rows",
        },
    )?;
    assert_rows(
        control,
        &target,
        &[(2, 210), (3, 310), (3, 320), (4, 400)],
        "only UPDATE actions produce new values",
    )?;
    let positions = writer_bigint(&control.execute(format!(
        "SELECT sum(record_count) FROM {} WHERE content=1",
        metadata_table(&target)
    ))?)?;
    anyhow::ensure!(positions == 3, "expected three positions, got {positions}");
    Ok(())
}

fn mixed_actions(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    dop: i32,
    selected: SelectedStatement,
) -> Result<()> {
    let table = format!("{catalog}.{database}.logical_mix_{dop}");
    let source = format!("{catalog}.{database}.logical_mix_source_{dop}");
    control.execute(format!(
        "CREATE TABLE {table} (id BIGINT, v BIGINT) WITH (format_version = 3, extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['true', 'merge-on-read']))"
    ))?;
    control.execute(format!("CREATE TABLE {source} (id BIGINT, v BIGINT)"))?;
    control.execute(format!(
        "INSERT INTO {table} VALUES (1, 10), (2, 20), (3, 30), (4, 40)"
    ))?;
    let seeded = writer_file_row_counts(&control.execute(format!(
        "SELECT _file, count(*) FROM {table} GROUP BY _file"
    ))?)?;
    anyhow::ensure!(
        seeded.len() == 1 && seeded[0].1 == 4,
        "mixed DELETE/Replace must select positions from one original file: {seeded:?}"
    );
    // Separate physical source files match rows in the same original target
    // file. The first statement has U=2/I=3 and one matched no-action row.
    for rows in [
        "(1, 101), (10, 1000)",
        "(2, 202), (11, 1100)",
        "(3, 0), (12, 1200)",
    ] {
        control.execute(format!("INSERT INTO {source} VALUES {rows}"))?;
    }
    let before = all_write_counters(context)?;
    dop_observation::mutate_observed(
        context,
        control,
        &selected,
        &table,
        &mixed_merge_sql(catalog, database, dop),
        &before,
        dop_observation::MutationExpectation {
            dop,
            affected: 5,
            reader_rows: None,
            geometry: dop_observation::Geometry::MixedSameFile,
            subject: "mixed MERGE U=2/I=3 across one old file",
        },
    )?;
    assert_rows(
        control,
        &table,
        &[
            (1, 101),
            (2, 202),
            (3, 30),
            (4, 40),
            (10, 1000),
            (11, 1100),
            (12, 1200),
        ],
        "matched no-action row survives the mixed MERGE",
    )?;
    mutate(
        control,
        &table,
        &format!(
            "MERGE INTO {table} t USING {source} s ON t.id=s.id \
             WHEN MATCHED AND s.id=3 THEN DELETE"
        ),
        1,
        1,
        "delete one more position from the same original file",
    )?;
    let deletes = writer_live_files(&control.execute(format!(
        "SELECT content, file_path, file_format, record_count FROM {metadata} WHERE content=1",
        metadata = metadata_table(&table)
    ))?)?;
    anyhow::ensure!(
        deletes.len() == 1 && deletes[0].2 == "PUFFIN" && deletes[0].3 == 3,
        "same-file Replace followed by Delete requires one cumulative DV with three positions: {deletes:?}"
    );
    assert_rows(
        control,
        &table,
        &[
            (1, 101),
            (2, 202),
            (4, 40),
            (10, 1000),
            (11, 1100),
            (12, 1200),
        ],
        "mixed update/insert",
    )?;
    mutate(
        control,
        &table,
        &format!(
            "MERGE INTO {table} t USING {source} s ON t.id=s.id \
         WHEN MATCHED AND s.id < 3 THEN DELETE"
        ),
        2,
        1,
        "matched MERGE D=2",
    )?;
    let remaining = [(4, 40), (10, 1000), (11, 1100), (12, 1200)];
    assert_rows(control, &table, &remaining, "matched delete")?;
    for (subject, sql) in [
        (
            "no-match UPDATE",
            format!("UPDATE {table} SET v=0 WHERE id=-1"),
        ),
        (
            "no-match DELETE",
            format!("DELETE FROM {table} WHERE id=-1"),
        ),
        (
            "no-match MERGE",
            format!(
                "MERGE INTO {table} t USING {source} s ON t.id=s.id WHEN MATCHED AND s.id < 0 THEN DELETE"
            ),
        ),
    ] {
        mutate(control, &table, &sql, 0, 0, subject)?;
        assert_rows(control, &table, &remaining, subject)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum MatchedAction {
    Update,
    Delete,
}
impl MatchedAction {
    fn label(self) -> &'static str {
        match self {
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
    fn clause(self) -> &'static str {
        match self {
            Self::Update => "UPDATE SET v=s.new_v",
            Self::Delete => "DELETE",
        }
    }
}

fn selected_action_sql(table: &str, source: &str, action: MatchedAction, case_id: i64) -> String {
    format!(
        "MERGE INTO {table} t USING {source} s ON t.id=s.id AND s.case_id={case_id} \
         WHEN MATCHED AND s.selected THEN {}",
        action.clause()
    )
}
pub(super) fn selected_update_case2_sql(catalog: &str, database: &str) -> String {
    selected_action_sql(
        &format!("{catalog}.{database}.selected_update_1"),
        &format!("{catalog}.{database}.selected_source_update_1"),
        MatchedAction::Update,
        2,
    )
}
fn selected_actions(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    dop: i32,
    action: MatchedAction,
    duplicates: [SelectedStatement; 2],
    diagnostic: Option<&SelectedStatement>,
) -> Result<()> {
    let label = action.label();
    let table = format!("{catalog}.{database}.selected_{label}_{dop}");
    let source = format!("{catalog}.{database}.selected_source_{label}_{dop}");
    control.execute(format!(
        "CREATE TABLE {table} (id BIGINT, v BIGINT) WITH (format_version = 3, extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['true', 'merge-on-read']))"
    ))?;
    control.execute(format!(
        "INSERT INTO {table} VALUES (1,10),(2,20),(3,30),(4,40)"
    ))?;
    control.execute(format!(
        "CREATE TABLE {source} (id BIGINT, new_v BIGINT, selected BOOLEAN, case_id BIGINT)"
    ))?;
    // Candidate pairs are split across independent files, so an inactive row
    // cannot disappear merely because its duplicate was in the same batch.
    for rows in [
        "(1,101,TRUE,1),(2,202,TRUE,2),(4,404,TRUE,4),(3,303,TRUE,4)",
        "(1,999,FALSE,1),(2,999,NULL,2),(3,999,NULL,3),(4,444,TRUE,4)",
        "(3,999,FALSE,3)",
    ] {
        control.execute(format!("INSERT INTO {source} VALUES {rows}"))?;
    }
    let sql = |case_id| selected_action_sql(&table, &source, action, case_id);
    let mut expected = vec![(1, 10), (2, 20), (3, 30), (4, 40)];
    for (case_id, subject) in [(1, "TRUE+FALSE"), (2, "TRUE+NULL")] {
        let before = snapshot_count(control, &table)?;
        let statement = sql(case_id);
        let armed = if case_id == 2
            && let Some(selected) = diagnostic
        {
            Some(arm_diagnostic(
                context,
                control,
                selected,
                &statement,
                "selected-update-case2-submission.json",
                dop,
            )?)
        } else {
            None
        };
        let (pending, observation) = match armed {
            Some((pending, observation)) => {
                (Some((pending, context.deadline())), Some(observation))
            }
            None => (None, None),
        };
        let primary = (|| -> Result<()> {
            mutate_after_snapshot(
                control,
                &table,
                &statement,
                1,
                1,
                &format!("{label} {subject}"),
                before,
                pending,
            )?;
            match action {
                MatchedAction::Update => expected[case_id as usize - 1].1 = case_id * 101,
                MatchedAction::Delete => expected.retain(|(id, _)| *id != case_id),
            }
            assert_rows(control, &table, &expected, subject)?;
            Ok(())
        })();
        settle_diagnostic(context, diagnostic, observation, primary)?;
    }
    reject_duplicate_matches(
        context,
        control,
        &table,
        &duplicates[0],
        &sql(3),
        &format!("{label} FALSE+NULL"),
    )?;
    assert_rows(control, &table, &expected, "inactive duplicate pair")?;

    // A valid id=3 action accompanies the two active id=4 matches. Even if
    // another route stages its output first, the statement must publish none.
    reject_duplicate_matches(
        context,
        control,
        &table,
        &duplicates[1],
        &sql(4),
        &format!("{label} TRUE+TRUE"),
    )?;
    assert_rows(
        control,
        &table,
        &expected,
        "duplicate active matches leave every original row",
    )?;
    Ok(())
}

fn reject_duplicate_matches(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    table: &str,
    selected: &SelectedStatement,
    statement: &str,
    label: &str,
) -> Result<()> {
    let before = snapshot_count(control, table)?;
    let before_terminals = publication_terminals(context, MUTATION_FAMILY)?;
    let pending = control.submit(statement)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, statement)?;
    let primary = (|| -> Result<()> {
        match control.run_pending(pending) {
            Err(StatementFailure::Trino(error)) => anyhow::ensure!(
                error.error_code == 119
                    && error.error_name == "MERGE_TARGET_ROW_MULTIPLE_MATCHES"
                    && error.error_type == "USER_ERROR"
                    && error.message
                        == "One MERGE target table row matched more than one source row",
                "{label} returned the wrong public failure: {error:?}"
            ),
            Err(error) => {
                return writer_statement_actor::combine(
                    Err(error.into()),
                    cancel.delete(selected.deadline).map_err(Into::into),
                );
            }
            other => bail!("{label} must reject duplicate physical target matches, got {other:?}"),
        }
        let after_terminals = publication_terminals(context, MUTATION_FAMILY)?;
        assert_initial_uncommitted(before_terminals, after_terminals, label)?;
        assert_no_finish(
            context
                .handle()
                .statement_finish_invocations(&observation, selected.deadline)?,
            label,
        )?;
        super::writer_statement_actor::require_public_error_reentry(control)?;
        anyhow::ensure!(
            snapshot_count(control, table)? == before,
            "{label} partially committed"
        );
        Ok(())
    })();
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, selected.deadline);
    writer_statement_actor::combine(primary, drain)
}

fn unmatched_inserts(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    dop: i32,
    selected: SelectedStatement,
    duplicate: SelectedStatement,
) -> Result<()> {
    let table = format!("{catalog}.{database}.unmatched_target_{dop}");
    let source = format!("{catalog}.{database}.unmatched_source_{dop}");
    control.execute(format!(
        "CREATE TABLE {table} (id BIGINT, v BIGINT) WITH (format_version = 3, extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['true', 'merge-on-read']))"
    ))?;
    control.execute(format!(
        "CREATE TABLE {source} (id BIGINT, v BIGINT, selected BOOLEAN)"
    ))?;
    // A nonempty scan on six independently sealed files feeds the unkeyed
    // data route. Target identity is absent for every row, including the two
    // equal SQL keys: neither may enter matched-key duplicate detection.
    let mut expected = Vec::new();
    for file in 0..6_i64 {
        let base = file * 64;
        control.execute(format!(
            "INSERT INTO {source} SELECT sequential_number, sequential_number*10, TRUE \
             FROM TABLE(sequence({},{}))",
            base + 1,
            base + 64
        ))?;
        expected.extend((base + 1..=base + 64).map(|id| (id, id * 10)));
    }
    control.execute(format!("INSERT INTO {source} VALUES (500,5000,TRUE),(500,5001,TRUE),(600,6000,FALSE),(601,6010,NULL)"))?;
    expected.extend([(500, 5000), (500, 5001)]);
    let before = all_write_counters(context)?;
    dop_observation::mutate_observed(
        context,
        control,
        &selected,
        &table,
        &unmatched_merge_sql(catalog, database, dop),
        &before,
        dop_observation::MutationExpectation {
            dop,
            affected: 386,
            reader_rows: None,
            geometry: dop_observation::Geometry::DataAndEmptyDelete,
            subject: "unmatched inserts retain duplicate SQL keys and omit FALSE/NULL actions",
        },
    )?;
    let after = all_write_counters(context)?;
    // No target row matched. Nonzero finished-writer rows therefore identify
    // the data route on that exact backend; empty delete writers do not count.
    let data_backends = before
        .iter()
        .zip(&after)
        .enumerate()
        .filter(|(_, (before, after))| after.rows > before.rows)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    anyhow::ensure!(
        data_backends.len() >= 2,
        "unmatched data route used only {data_backends:?}; before={before:?} after={after:?}"
    );
    println!(
        "unmatched MERGE requested_dop={dop} actual_nonempty_data_backends={data_backends:?} writer_opens={:?}",
        write_delta(&before, &after).opens
    );
    assert_rows(
        control,
        &table,
        &expected,
        "unmatched distributed insert row bag",
    )?;
    // All inserted inputs now match. The duplicate source key 500 therefore
    // selects the same physical target position twice, even without a matched
    // clause; the no-clause group participates in Trino's uniqueness check.
    reject_duplicate_matches(
        context,
        control,
        &table,
        &duplicate,
        &insert_only_sql(&table, &source),
        "insert-only matched duplicate targets",
    )?;
    assert_rows(
        control,
        &table,
        &expected,
        "inactive unmatched inputs preserve the target",
    )?;

    Ok(())
}

pub(super) fn partition_insert_sql(catalog: &str, database: &str, dop: i32) -> String {
    format!("INSERT INTO {catalog}.{database}.partition_move_{dop} VALUES(1,10,0),(2,20,0)")
}

pub(super) fn partition_move_update_sql(catalog: &str, database: &str, dop: i32) -> String {
    format!("UPDATE {catalog}.{database}.partition_move_{dop} SET p=1,v=11 WHERE id=1")
}
fn arm_diagnostic(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    selected: &SelectedStatement,
    sql: &str,
    artifact: &str,
    dop: i32,
) -> Result<(
    PendingStatement,
    novarocks_cluster_harness::QueryLifecycleStatementObservation,
)> {
    let pending = control.submit(sql)?;
    let cancel = pending.cancel_handle();
    let retained = (|| -> Result<()> {
        std::fs::write(
            context.scenario_root().join(artifact),
            serde_json::to_vec_pretty(&serde_json::json!({
                "statement_run_token": selected.token, "client_query_id": pending.query_id,
                "sql": sql, "requested_dop": dop, "phase": "preparing-original-arm-and-query",
            }))?,
        )?;
        Ok(())
    })();
    if let Err(primary) = retained {
        return writer_statement_actor::combine(
            Err(primary),
            cancel.delete(selected.deadline).map_err(Into::into),
        );
    }
    selected.arm_pending(context, pending, sql)
}
// The returned nomination handle remains owned through the original SQL and
// result oracles, then uses its original journal and frozen deadline to drain.
fn settle_diagnostic(
    context: &mut ScenarioContext,
    selected: Option<&SelectedStatement>,
    observation: Option<novarocks_cluster_harness::QueryLifecycleStatementObservation>,
    primary: Result<()>,
) -> Result<()> {
    let Some(observation) = observation else {
        return primary;
    };
    let selected =
        selected.context("diagnostic observation lost its original selected statement")?;
    let cleanup = if primary.is_ok() {
        let observed = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, selected.deadline)
            .map(|_| ());
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, selected.deadline);
        writer_statement_actor::combine(observed, drained)
    } else {
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, selected.deadline)
    };
    writer_statement_actor::combine(primary, cleanup)
}
fn partition_movement(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    dop: i32,
    diagnostics: Option<&(SelectedStatement, SelectedStatement)>,
) -> Result<()> {
    let table = format!("{catalog}.{database}.partition_move_{dop}");
    let diagnostic = diagnostics.map(|(_, update)| update);
    control.execute(format!(
        "CREATE TABLE {table} (id BIGINT, v BIGINT, p BIGINT) WITH (format_version = 3, partitioning = ARRAY['p'], extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['true', 'merge-on-read']))"
    ))?;
    let insert = partition_insert_sql(catalog, database, dop);
    if let Some((selected, _)) = diagnostics {
        let before = snapshot_count(control, &table)?;
        let (pending, observation) = arm_diagnostic(
            context,
            control,
            selected,
            &insert,
            "partition-insert-selected-submission.json",
            dop,
        )?;
        let primary = mutate_after_snapshot(
            control,
            &table,
            &insert,
            2,
            1,
            "seed two partition rows",
            before,
            Some((pending, context.deadline())),
        )
        .and_then(|()| statement_usage::verify(context, &selected.token, Check::Insert));
        settle_diagnostic(context, Some(selected), Some(observation), primary)?;
    } else {
        control.execute(insert)?;
    }
    let original: Vec<(i64, String, i64)> = writer_row_ids(
        &control.execute(format!("SELECT id,_file,_row_id FROM {table} ORDER BY id"))?,
    )?;
    anyhow::ensure!(
        original.len() == 2,
        "cross-partition fixture lost an original row: {original:?}"
    );
    // Nominate immediately before the original UPDATE, after its metadata
    // read, so that no intervening SQL can take the selected input identity.
    let before = snapshot_count(control, &table)?;
    let sql = partition_move_update_sql(catalog, database, dop);
    let armed = if let Some(selected) = diagnostic {
        Some(arm_diagnostic(
            context,
            control,
            selected,
            &sql,
            "partition-move-selected-submission.json",
            dop,
        )?)
    } else {
        None
    };
    let (pending, observation) = match armed {
        Some((pending, observation)) => (Some((pending, context.deadline())), Some(observation)),
        None => (None, None),
    };
    let primary = (|| -> Result<()> {
        mutate_after_snapshot(
            control,
            &table,
            &sql,
            1,
            1,
            "Replace moves one row across table partitions",
            before,
            pending,
        )?;
        let rows: Vec<(i64, i64, i64)> = writer_partition_rows(
            &control.execute(format!("SELECT id,v,p FROM {table} ORDER BY id"))?,
        )?;
        anyhow::ensure!(
            rows == [(1, 11, 1), (2, 20, 0)],
            "cross-partition Replace returned {rows:?}"
        );
        let rewritten: Vec<(i64, String, i64)> = writer_row_ids(
            &control.execute(format!("SELECT id,_file,_row_id FROM {table} ORDER BY id"))?,
        )?;
        anyhow::ensure!(
            rewritten.len() == 2,
            "cross-partition Replace lost a physical row: {rewritten:?}"
        );
        anyhow::ensure!(
            rewritten[0].1 != original[0].1,
            "cross-partition Replace kept its old data location"
        );
        anyhow::ensure!(
            rewritten[0].2 == original[0].2 && rewritten[1] == original[1],
            "cross-partition Replace changed logical lineage or its untouched peer: before={original:?} after={rewritten:?}"
        );
        let new_partition: Vec<i64> = sql::integer_column(
            &control.execute(format!("SELECT id FROM {table} WHERE p=1 ORDER BY id"))?,
        )?;
        let old_partition: Vec<i64> = sql::integer_column(
            &control.execute(format!("SELECT id FROM {table} WHERE p=0 ORDER BY id"))?,
        )?;
        anyhow::ensure!(
            new_partition == [1] && old_partition == [2],
            "partition-qualified reads returned new={new_partition:?}, old={old_partition:?}"
        );
        if let Some(selected) = diagnostic {
            statement_usage::verify(context, &selected.token, Check::Update)?;
        }
        Ok(())
    })();
    settle_diagnostic(context, diagnostic, observation, primary)
}

fn metadata_table(table: &str) -> String {
    let (namespace, name) = table
        .rsplit_once('.')
        .expect("row-level table has a namespace");
    format!("{namespace}.\"{name}$files\"")
}

fn partition_replacement_after_spec_evolution(
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    dop: i32,
) -> Result<()> {
    let table = format!("{catalog}.{database}.partition_replace_evolved_{dop}");
    control.execute(format!(
            "CREATE TABLE {table} (id BIGINT,v BIGINT,p BIGINT) WITH (format_version = 3, partitioning = ARRAY['p'], extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['true', 'merge-on-read']))"
        ))?;
    // Singleton applies only to this tiny fixture's seeding. Actual file
    // observations prove its shape; the tested mutation restores DOP below.
    control.execute("SET SESSION task_concurrency = 1")?;
    let seed_result = control.execute(format!(
        "INSERT INTO {table} SELECT sequential_number,sequential_number,0 \
             FROM TABLE(sequence(1,3)) ORDER BY sequential_number"
    ))?;
    assert_affected(
        &seed_result,
        3,
        "seed three original rows for partition Replace",
    )?;
    let old_rows: Vec<(i64, String, i64)> = writer_row_ids(
        &control.execute(format!("SELECT id,_file,_row_id FROM {table} ORDER BY id"))?,
    )?;
    anyhow::ensure!(
        old_rows.len() == 3
            && old_rows[0].0 == 1
            && old_rows[1].0 == 2
            && old_rows[2].0 == 3
            && old_rows.iter().all(|row| row.1 == old_rows[0].1),
        "merge-on-read: partition Replace seed must have three observed rows in one original file: {old_rows:?}"
    );
    let old_file = old_rows[0].1.clone();
    let old_files: Vec<(String, i32, i64)> = writer_file_partitions(&control.execute(format!(
        "SELECT file_path,spec_id,record_count FROM {metadata} WHERE content=0 ORDER BY file_path",
        metadata = metadata_table(&table)
    ))?)?;
    anyhow::ensure!(
        old_files.len() == 1 && old_files[0].0 == old_file && old_files[0].2 == 3,
        "merge-on-read: original manifest does not prove the seed file: {old_files:?}"
    );
    let old_spec = old_files[0].1;
    // Both operations use the maintained partition-evolution SQL surface.
    // The original data file keeps its old spec; new writes use bucket[8].
    control.execute(format!(
        "ALTER TABLE {table} SET PROPERTIES partitioning = ARRAY[]"
    ))?;
    control.execute(format!(
        "ALTER TABLE {table} SET PROPERTIES partitioning = ARRAY['bucket(p, 8)']"
    ))?;
    let seed_result = control.execute(format!("INSERT INTO {table} VALUES(4,4,30)"))?;
    assert_affected(&seed_result, 1, "seed one row under the new default spec")?;
    let before: Vec<(i64, String, i64)> = writer_row_ids(
        &control.execute(format!("SELECT id,_file,_row_id FROM {table} ORDER BY id"))?,
    )?;
    anyhow::ensure!(
        before.len() == 4 && before[..3] == old_rows && before[3].0 == 4,
        "merge-on-read: partition evolution changed original rows or lost the new row: {before:?}"
    );
    let evolved_files: Vec<(String, i32)> = writer_file_specs(&control.execute(format!(
        "SELECT file_path,spec_id FROM {metadata} WHERE content=0 ORDER BY file_path",
        metadata = metadata_table(&table)
    ))?)?;
    let current_spec = evolved_files
        .iter()
        .find(|(path, _)| path == &before[3].1)
        .context("new default-spec row is absent from actual manifest")?
        .1;
    anyhow::ensure!(
        current_spec != old_spec,
        "merge-on-read: fixture did not establish different old/current partition specs: {evolved_files:?}"
    );
    control.execute(format!("SET SESSION task_concurrency={dop}"))?;
    // Iceberg bucket[8] for BIGINT 11 and 21 is respectively 7 and 1.
    // Both moved rows come from the same observed old file, while row 3
    // remains an untouched peer in that file and row 4 is outside it.
    mutate(
        control,
        &table,
        &format!("UPDATE {table} SET p=id*10+1,v=v+100 WHERE id IN (1,2)"),
        2,
        1,
        "two Replace actions move one old file's rows into distinct current partitions",
    )?;
    let rows: Vec<(i64, i64, i64)> = writer_partition_rows(
        &control.execute(format!("SELECT id,v,p FROM {table} ORDER BY id"))?,
    )?;
    anyhow::ensure!(
        rows == [(1, 101, 11), (2, 102, 21), (3, 3, 0), (4, 4, 30)],
        "merge-on-read: cross-spec replacement changed the exact logical row bag: {rows:?}"
    );
    for (partition_value, expected) in [(11_i64, 1_i64), (21, 2), (0, 3), (30, 4)] {
        let ids: Vec<i64> = sql::integer_column(&control.execute(format!(
            "SELECT id FROM {table} WHERE p={partition_value} ORDER BY id"
        ))?)?;
        anyhow::ensure!(
            ids == [expected],
            "merge-on-read: current partition pruning lost or duplicated p={partition_value}: {ids:?}"
        );
    }
    let after: Vec<(i64, String, i64)> = writer_row_ids(
        &control.execute(format!("SELECT id,_file,_row_id FROM {table} ORDER BY id"))?,
    )?;
    anyhow::ensure!(
        after.len() == 4
            && after
                .iter()
                .zip(&before)
                .all(|(a, b)| a.0 == b.0 && a.2 == b.2)
            && after[0].1 != old_file
            && after[1].1 != old_file
            && after[0].1 != after[1].1
            && after[3] == before[3],
        "merge-on-read: replacement lost original lineage, distinct destinations or the unrelated peer: before={before:?} after={after:?}"
    );
    let files: Vec<(i32, String, i32, i64)> = writer_file_spec_counts(&control.execute(format!(
            "SELECT content,file_path,spec_id,record_count FROM {metadata} ORDER BY content,file_path",
        metadata = metadata_table(&table)
))?)?;
    // Read the whole published partition ROW. Selecting its child in SQL
    // would need an unrelated struct-subfield function implementation.
    let rendered_partitions = writer_partition_values(&control.execute(format!(
        "SELECT file_path,\"partition\" FROM {metadata} ORDER BY file_path",
        metadata = metadata_table(&table)
    ))?)?;
    let mut partitions = std::collections::BTreeMap::new();
    for (path, partition) in rendered_partitions {
        anyhow::ensure!(
            partitions.insert(path, partition).is_none(),
            "merge-on-read: duplicate physical artifact in partition observation"
        );
    }
    for (row, bucket) in [(&after[0], 7_i32), (&after[1], 1), (&after[3], 3)] {
        let expected = serde_json::json!({"p":null,"p_bucket":bucket});
        anyhow::ensure!(
            partitions.get(&row.1) == Some(&expected),
            "merge-on-read: physical current-spec partition differs from the independent bucket oracle: file={} expected={expected} actual={:?}",
            row.1,
            partitions.get(&row.1)
        );
    }
    for row in [&after[0], &after[1], &after[3]] {
        anyhow::ensure!(
            files.iter().any(|file| file.0 == 0
                && file.1 == row.1
                && file.2 == current_spec
                && file.3 == 1),
            "merge-on-read: replacement data did not retain its exact current-spec manifest: {files:?}"
        );
    }

    anyhow::ensure!(
        after[2] == before[2]
            && files.len() == 5
            && files.iter().filter(|file| file.0 == 1).count() == 1
            && files
                .iter()
                .any(|file| file.0 == 0 && file.1 == old_file && file.2 == old_spec && file.3 == 3)
            && files
                .iter()
                .any(|file| file.0 == 1 && file.2 == old_spec && file.3 == 2),
        "MOR must retain one old data file and exactly one old-spec DV for both moved rows: {files:?}"
    );
    let expected = serde_json::json!({"p":0,"p_bucket":null});
    let old_delete = files
        .iter()
        .find(|file| file.0 == 1)
        .context("original old-spec deletion vector is absent")?;
    anyhow::ensure!(
        partitions.get(&old_file) == Some(&expected)
            && partitions.get(&old_delete.1) == Some(&expected),
        "MOR old data and DV must retain the original physical partition: {partitions:?}"
    );

    control.execute(format!("DROP TABLE {table}"))?;

    Ok(())
}
