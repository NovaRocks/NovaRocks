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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Stop the actual JDBC commit after REST requirements were evaluated. A
//! second catalog sees the same objects through an independent planning pin.

use super::*;
use crate::actors::sql::{expect_update_count, integer_column};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};

pub(super) fn input() -> OwnedInput {
    crate::scenario::definition_input(file!(), InputKind::Member)
}

const COMPETITOR: &str = "publication_competitor.ns.orders";

fn history(metadata: &Value, id: i64) -> Result<&Value> {
    metadata["snapshots"]
        .as_array()
        .context("missing snapshot history")?
        .iter()
        .find(|snapshot| snapshot["snapshot-id"] == id)
        .with_context(|| format!("missing snapshot {id}"))
}

fn head(metadata: &Value) -> Result<i64> {
    metadata["current-snapshot-id"]
        .as_i64()
        .context("missing main snapshot")
}

fn assert_new_root(before: &Value, after: &Value) -> Result<()> {
    let previous = head(before)?;
    let current = head(after)?;
    ensure!(
        current != previous && history(after, current)?["parent-snapshot-id"].is_null(),
        "replacement must publish a new root, even without rows"
    );
    ensure!(
        before["table-uuid"].is_string()
            && before["table-uuid"] == after["table-uuid"]
            && before["location"].is_string()
            && before["location"] == after["location"],
        "replacement moved the table or changed its UUID"
    );
    ensure!(
        history(before, previous)? == history(after, previous)?,
        "replacement changed its predecessor"
    );
    Ok(())
}

fn replace_from_self(context: &ScenarioContext, fixture: &PublicationFixture) -> Result<()> {
    sql(context, &format!("ALTER TABLE {TABLE} ADD COLUMN v BIGINT"))?;
    sql(
        context,
        &format!("INSERT INTO {TABLE} VALUES (7,100),(8,200)"),
    )?;
    let before = metadata(fixture)?;
    let a = head(&before)?;
    let start = history(&before, a)?["parent-snapshot-id"]
        .as_i64()
        .context("missing initial snapshot before the two inserts")?;
    let changes = format!(
        "TABLE({CATALOG}.system.table_changes('ns','orders',BIGINT '{start}',BIGINT '{a}'))"
    );
    set_ref(fixture, "orders", &before, "keep_a", "tag", Value::Null, a)?;
    let mut hold = fixture.service().arm("ns.orders")?;
    let query = service_sql(
        context,
        "replace-self",
        &mut hold,
        format!(
            "CREATE OR REPLACE TABLE {TABLE} AS SELECT k, CAST(v AS VARCHAR) AS label FROM {changes} WHERE k = 7"
        ),
        None,
    )?;
    let held = (|| -> Result<()> {
        hold.wait_until_held(context.deadline())?;
        ensure!(
            head(&metadata(fixture)?)? == a,
            "main moved before replacement committed"
        );
        ensure!(
            rows(context, "orders", None)? == [7, 8],
            "partial replacement became visible"
        );
        Ok(())
    })();
    let (_, result, original) = finish_service(
        context,
        "replace-self",
        &mut hold,
        held,
        query,
        false,
        |_| Ok(()),
    )?;
    expect_update_count(&result?, 1)?;
    ensure!(
        original == CommitOutcome::Succeeded,
        "replacement did not commit"
    );
    let after = metadata(fixture)?;
    save(
        context,
        "replace-self-history.json",
        &json!({"before":before,"after":after}),
    )?;
    assert_new_root(&before, &after)?;
    ensure!(
        after["refs"]["keep_a"]["snapshot-id"] == a,
        "replacement changed a tag"
    );
    let result = execute_sql(
        &mut new_session(context)?,
        format!("SELECT k,label FROM {TABLE}"),
        context.deadline(),
    )?;
    ensure!(
        result.rows.len() == 1
            && matches!(result.rows[0].as_slice(),
        [TrinoValue::Integer(7),TrinoValue::Text(label)] if label=="100"),
        "replacement must read A and publish only (7,'100'): {result:?}"
    );
    ensure!(
        rows(context, "orders", Some(&a.to_string()))? == [7, 8],
        "old root is not readable"
    );
    let events = execute_sql(
        &mut new_session(context)?,
        format!("SELECT k FROM {changes} ORDER BY k"),
        context.deadline(),
    )?;
    ensure!(
        integer_column(&events)? == [7, 8],
        "replacement changed the original event window"
    );
    Ok(())
}

// The winning append must never be lost to a replacement prepared from an
// earlier main. Neither a retry on the new head nor a name-based CREATE is safe.
fn append_wins(context: &ScenarioContext, fixture: &PublicationFixture) -> Result<()> {
    let mut hold = fixture.service().arm("ns.orders")?;
    let query = service_sql(
        context,
        "append-wins",
        &mut hold,
        format!("CREATE OR REPLACE TABLE {TABLE} AS SELECT k FROM {TABLE}"),
        None,
    )?;
    let phase = (|| -> Result<i64> {
        hold.wait_until_held(context.deadline())?;
        sql(
            context,
            &format!("INSERT INTO {COMPETITOR} VALUES (9,'900')"),
        )?;
        head(&metadata(fixture)?)
    })();
    let (won, result, original) = finish_service(
        context,
        "append-wins",
        &mut hold,
        phase,
        query,
        false,
        |_| Ok(()),
    )?;
    ensure!(
        original == CommitOutcome::Conflict,
        "stale replacement did not encounter an actual conflict"
    );
    public_sql_error(
        &result
            .err()
            .context("stale replacement unexpectedly committed")?,
    )?;
    ensure!(
        head(&metadata(fixture)?)? == won && rows(context, "orders", None)? == [7, 9],
        "stale replacement overwrote the competing append"
    );
    Ok(())
}

fn replacement_wins(
    context: &ScenarioContext,
    fixture: &PublicationFixture,
    compatible: bool,
) -> Result<()> {
    let before = metadata(fixture)?;
    let (name, columns) = if compatible {
        (
            "compatible-append",
            "k INTEGER, label VARCHAR, note VARCHAR",
        )
    } else {
        (
            "incompatible-append",
            "k ARRAY(INTEGER), label VARCHAR, note VARCHAR",
        )
    };
    let mut hold = fixture.service().arm("ns.orders")?;
    let query = service_sql(
        context,
        name,
        &mut hold,
        format!("INSERT INTO {TABLE} (k) VALUES 11"),
        None,
    )?;
    let phase = (|| -> Result<i64> {
        hold.wait_until_held(context.deadline())?;
        sql(
            context,
            &format!("CREATE OR REPLACE TABLE {COMPETITOR} ({columns})"),
        )?;
        let replacement = metadata(fixture)?;
        assert_new_root(&before, &replacement)?;
        save(context, &format!("{name}-replacement.json"), &replacement)?;
        head(&replacement)
    })();
    let (root, result, original) =
        finish_service(context, name, &mut hold, phase, query, false, |_| Ok(()))?;
    ensure!(
        original == CommitOutcome::Conflict,
        "held append missed the replacement"
    );
    let after = metadata(fixture)?;
    if compatible {
        expect_update_count(&result?, 1)?;
        ensure!(
            history(&after, head(&after)?)?["parent-snapshot-id"] == root,
            "compatible append did not rebase on the new root"
        );
        let result = execute_sql(
            &mut new_session(context)?,
            format!("SELECT k,note FROM {TABLE}"),
            context.deadline(),
        )?;
        ensure!(
            result.rows.len() == 1
                && matches!(
                    result.rows[0].as_slice(),
                    [TrinoValue::Integer(11), TrinoValue::Null]
                ),
            "old file was not read by field ID: {result:?}"
        );
    } else {
        public_sql_error(
            &result
                .err()
                .context("incompatible append unexpectedly committed")?,
        )?;
        ensure!(head(&after)? == root, "incompatible append modified main");
        let result = execute_sql(
            &mut new_session(context)?,
            format!("SELECT k FROM {TABLE}"),
            context.deadline(),
        )?;
        ensure!(result.rows.is_empty(), "incompatible file was published");
    }
    Ok(())
}

pub(super) fn run(context: &ScenarioContext, fixture: &PublicationFixture) -> Result<()> {
    replace_from_self(context, fixture)?;
    append_wins(context, fixture)?;
    replacement_wins(context, fixture, true)?;
    replacement_wins(context, fixture, false)
}
