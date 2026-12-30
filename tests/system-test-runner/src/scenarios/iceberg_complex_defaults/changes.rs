// SPDX-License-Identifier: Apache-2.0

//! Use the catalog's real parent chain. Snapshot IDs and commit clocks are not ordered.
use super::{CATALOG, dates};
use crate::actors::sql::{SqlSession, TrinoValue, integer_column};
use anyhow::{Context, Result, ensure};

fn number(sql: &mut SqlSession, query: &str) -> Result<i64> {
    let values = integer_column(&sql.execute(query).with_context(|| query.to_owned())?)?;
    ensure!(values.len() == 1, "{query}: {values:?}");
    Ok(values[0])
}

fn write(sql: &mut SqlSession, statement: &str, count: u64) -> Result<()> {
    let result = sql
        .execute(statement)
        .with_context(|| statement.to_owned())?;
    ensure!(
        result.update_count == Some(count),
        "{statement}: {result:?}"
    );
    Ok(())
}

pub(super) fn verify(sql: &mut SqlSession) -> Result<()> {
    let db = format!("{CATALOG}.defaults");
    let table = format!("{db}.orders");
    let snapshots = format!(r#"{db}."orders$snapshots""#);
    sql.execute(format!(
        "CREATE TABLE {table} (id BIGINT, state VARCHAR) WITH (format_version=2)"
    ))?;
    let start = number(sql, &format!("SELECT snapshot_id FROM {snapshots}"))?;
    write(
        sql,
        &format!("INSERT INTO {table} VALUES (7,'paid'),(7,'paid')"),
        2,
    )?;
    let added = number(
        sql,
        &format!("SELECT snapshot_id FROM {snapshots} WHERE parent_id={start}"),
    )?;
    sql.execute(format!("DELETE FROM {table}"))?;
    let end = number(
        sql,
        &format!("SELECT snapshot_id FROM {snapshots} WHERE parent_id={added}"),
    )?;
    let window = |a, b| {
        format!(
            "TABLE({CATALOG}.system.table_changes('defaults','orders',BIGINT '{a}',BIGINT '{b}'))"
        )
    };
    let events = window(start, end);
    let audit = format!("{db}.audit");
    let empty = format!("{db}.empty_log");
    let totals = format!("{db}.totals");
    let verify_events = |sql: &mut SqlSession, from: &str, copies: i64| -> Result<()> {
        let observed = sql.execute(format!(
            "SELECT _change_type,_change_ordinal,count(*) FROM {from} e
            JOIN {snapshots} s ON e._change_version_id=s.snapshot_id
            WHERE e._change_timestamp=s.committed_at AND id=7 AND state='paid'
            GROUP BY 1,2 ORDER BY 2"
        ))?;
        ensure!(
            observed.rows
                == [
                    vec![
                        TrinoValue::Text("insert".into()),
                        TrinoValue::Integer(0),
                        TrinoValue::Integer(copies * 2)
                    ],
                    vec![
                        TrinoValue::Text("delete".into()),
                        TrinoValue::Integer(1),
                        TrinoValue::Integer(copies * 2)
                    ],
                ],
            "event window {start}..{end} via {from}: {observed:?}"
        );
        Ok(())
    };
    verify_events(sql, &events, 1)?;
    write(
        sql,
        &format!("CREATE TABLE {audit} AS SELECT * FROM {events}"),
        4,
    )?;
    verify_events(sql, &audit, 1)?;
    let inspect = sql.execute(format!("SELECT _change_timestamp FROM {audit}"))?;
    ensure!(
        inspect.columns[0].type_name == "timestamp(6) with time zone",
        "{inspect:?}"
    );
    write(
        sql,
        &format!("INSERT INTO {audit} SELECT * FROM {events}"),
        4,
    )?;
    verify_events(sql, &audit, 2)?;
    write(
        sql,
        &format!("CREATE TABLE {empty} AS SELECT * FROM {events} WITH NO DATA"),
        0,
    )?;
    ensure!(
        number(sql, &format!("SELECT count(*) FROM {empty}"))? == 0,
        "WITH NO DATA scanned events"
    );
    write(
        sql,
        &format!("INSERT INTO {empty} (_change_timestamp) VALUES (NULL)"),
        1,
    )?;
    write(
        sql,
        &format!(
            "CREATE OR REPLACE TABLE {empty} AS SELECT * FROM {} UNION ALL SELECT * FROM {}",
            window(start, added),
            window(added, end)
        ),
        4,
    )?;
    ensure!(
        number(
            sql,
            &format!("SELECT count(*) FROM {empty} WHERE _change_ordinal=0")
        )? == 4,
        "each window must start at zero"
    );
    sql.execute(format!(
        "CREATE TABLE {totals} (id BIGINT, n BIGINT) WITH (format_version=3)"
    ))?;
    let source = format!("SELECT id FROM {events} WHERE _change_type='insert'");
    write(
        sql,
        &format!(
            "MERGE INTO {totals} t USING (SELECT id,count(*) n FROM ({source}) GROUP BY id) s ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id,n) VALUES (s.id,s.n)"
        ),
        1,
    )?;
    dates::fails(
        sql,
        &format!(
            "MERGE INTO {totals} t USING ({source}) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET n=0"
        ),
        "MERGE_TARGET_ROW_MULTIPLE_MATCHES",
    )?;
    ensure!(
        number(sql, &format!("SELECT n FROM {totals} WHERE id=7"))? == 2,
        "duplicate updates changed the target"
    );
    write(
        sql,
        &format!("CREATE OR REPLACE TABLE {table} AS SELECT id,state FROM {events}"),
        4,
    )?;
    verify_events(sql, &events, 1)?;
    let root = number(
        sql,
        &format!(
            "SELECT snapshot_id FROM {snapshots} WHERE parent_id IS NULL AND snapshot_id <> {start}"
        ),
    )?;
    dates::fails(
        sql,
        &format!("SELECT * FROM {}", window(end, root)),
        "INVALID_FUNCTION_ARGUMENT",
    )?;
    write(
        sql,
        &format!("UPDATE {table} SET state='sent' WHERE id=7"),
        4,
    )?;
    let updated = number(
        sql,
        &format!("SELECT snapshot_id FROM {snapshots} WHERE parent_id={root}"),
    )?;
    let unreadable = window(root, updated);
    write(
        sql,
        &format!("CREATE TABLE {db}.described AS SELECT * FROM {unreadable} WITH NO DATA"),
        0,
    )?;
    for statement in [
        format!("SELECT * FROM {unreadable}"),
        format!("INSERT INTO {audit} SELECT * FROM {unreadable}"),
        format!("CREATE OR REPLACE TABLE {audit} AS SELECT * FROM {unreadable}"),
    ] {
        dates::fails(sql, &statement, "NOT_SUPPORTED")?;
    }
    verify_events(sql, &audit, 2)?;
    Ok(())
}
pub(super) const SOURCE: &str = file!();
