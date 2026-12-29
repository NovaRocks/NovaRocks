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

//! Exercise the interval between the last table load and the REST requirement check.
use super::super::{catalog_publication::run_held_table_commit, connector::rest_catalog_sql};
use super::{LocalWarehouseRestFixture, ScenarioContext, SqlSession, load_rest_metadata};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::publication_catalog::PublicationCatalogFixture;

pub(super) fn declare(
    mut declaration: crate::scenario::ScenarioDeclaration,
) -> crate::scenario::ScenarioDeclaration {
    declaration
        .owned_inputs
        .push(crate::scenario::definition_input(
            file!(),
            novarocks_test_functional_catalog::InputKind::Member,
        ));
    declaration
}

pub(super) fn run(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    rest: &LocalWarehouseRestFixture,
    direct: &str,
    database: &str,
) -> Result<()> {
    let mut proxy = PublicationCatalogFixture::start(rest.uri().to_owned())?;
    let result = (|| {
        sql.execute(rest_catalog_sql(
            "held_writer",
            proxy.uri(),
            rest.warehouse_uri(),
        ))?;
        let control = proxy.control()?;
        for (operation, statement) in [
            ("insert", "INSERT INTO # @review VALUES (3, 30)"),
            ("update", "UPDATE # @review SET v=21 WHERE id=1"),
            ("delete", "DELETE FROM # @review WHERE id=1"),
            (
                "merge",
                "MERGE INTO # @review t USING (SELECT 1 AS id) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=22",
            ),
        ] {
            for advance in [true, false] {
                let name = format!(
                    "ref_{operation}_{}",
                    if advance { "advanced" } else { "same" }
                );
                let table = format!("{direct}.{database}.{name}");
                sql.execute(format!(
                    "CREATE TABLE {table} (id BIGINT, v BIGINT) WITH (format_version = 3)"
                ))?;
                sql.execute(format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))?;
                sql.execute(format!("CREATE BRANCH review IN TABLE {table}"))?;
                let read =
                    || Ok::<_, anyhow::Error>(load_rest_metadata(rest, database, &name)?.table);
                let original = read()?;
                let branch = original
                    .refs()
                    .get("review")
                    .context("missing original branch")?;
                ensure!(branch.is_branch());
                let guard = control.arm_next_for_table(
                    "table-commit",
                    "before-requirement-check-hold-for-concurrent-shell",
                    database,
                    &name,
                )?;
                let statement = statement.replace('#', &format!("held_writer.{database}.{name}"));
                let (competitor, outcome) = run_held_table_commit(
                    context,
                    &name,
                    guard,
                    statement,
                    || {
                        if advance {
                            sql.execute(format!("INSERT INTO {table} VALUES (4, 40)"))?;
                        }
                        sql.execute(format!("DROP BRANCH review IN TABLE {table}"))?;
                        sql.execute(format!("ALTER TABLE {table} EXECUTE create_tag(name => 'review', replace => false, if_not_exists => false)"))?;
                        let changed = read()?;
                        let tag = changed
                            .refs()
                            .get("review")
                            .context("missing competing tag")?;
                        ensure!(
                            !tag.is_branch() && (branch.snapshot_id != tag.snapshot_id) == advance
                        );
                        ensure!(original.uuid() == changed.uuid());
                        Ok(changed)
                    },
                )?;
                let after = read()?;
                let tag = &competitor.refs()["review"];
                let observed = after
                    .refs()
                    .get("review")
                    .context("lost the competing reference")?;
                context.action(format!(
                    "{name} UUID={} branch={} tag={} final={observed:?} main={:?} SQL={:?}",
                    after.uuid(),
                    branch.snapshot_id,
                    tag.snapshot_id,
                    after.current_snapshot_id(),
                    outcome.as_ref().map(|_| ())
                ));
                ensure!(competitor.uuid() == after.uuid());
                ensure!(competitor.current_snapshot_id() == after.current_snapshot_id());
                match outcome {
                    Err(message) => {
                        ensure!(observed == tag, "refused commit moved the tag");
                        if advance {
                            ensure!(
                                message.contains("is a tag"),
                                "retry must observe the tag: {message}"
                            );
                        }
                    }
                    Ok(_) => {
                        // The standard UUID and snapshot assertions cannot distinguish a
                        // same-head type change. Record acceptance only for this exact case.
                        ensure!(
                            !advance
                                && observed.is_branch()
                                && observed.snapshot_id != tag.snapshot_id,
                            "a commit advanced a different head or failed to publish its branch"
                        );
                    }
                }
            }
        }
        Ok(())
    })();
    let shutdown = proxy.shutdown();
    result.and(shutdown)
}
