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

//! Which references each kind of statement publishes, and when. No worker is
//! active, so a statement that would run stops after its access was checked.

use super::*;
use novarocks_access_control::{AccessError, CatalogAction, TableName};
use novarocks_access_control_testkit::Call;

const NO_WAIT: (&str, &str) = ("required_workers_max_wait_time", "0s");

fn tables(outcome: &Outcome) -> Option<Vec<(String, String, bool)>> {
    outcome.references.as_ref().map(|found| {
        found
            .relations
            .iter()
            .map(|r| {
                assert_eq!((r.catalog.as_str(), r.schema.as_str()), ("ice", "db"));
                let user = r.user.as_deref().unwrap();
                (r.table.clone(), user.to_owned(), r.direct)
            })
            .collect()
    })
}

fn direct(names: &[&str]) -> Vec<(String, String, bool)> {
    names
        .iter()
        .map(|name| ((*name).to_owned(), "alice".to_owned(), true))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_statement_describes_its_own_sources_and_never_its_target() {
    with_lake(async |lake| {
        lake.workers.set_active(0);
        for (sql, expected, functions) in [
            (
                "SELECT cardinality(id) FROM ice.db.source",
                direct(&["source"]),
                vec!["cardinality"],
            ),
            (
                "EXPLAIN ANALYZE SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "EXPLAIN SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "EXPLAIN (TYPE LOGICAL) SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "EXPLAIN (TYPE VALIDATE) SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "EXPLAIN (TYPE IO) SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "EXPLAIN (TYPE IO) INSERT INTO ice.db.target SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            (
                "INSERT INTO ice.db.target SELECT id FROM ice.db.target",
                direct(&["target"]),
                vec![],
            ),
            (
                "UPDATE ice.db.target SET id = NULL WHERE cardinality(id) = 1",
                vec![],
                vec!["cardinality"],
            ),
            (
                "MERGE INTO ice.db.target t USING ice.db.source s ON t.id IS NULL \
                 WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
                direct(&["source"]),
                vec![],
            ),
            (
                "DELETE FROM ice.db.target WHERE cardinality(id) IN \
                 (SELECT cardinality(id) FROM ice.db.source)",
                direct(&["source"]),
                vec!["cardinality"],
            ),
            (
                "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source",
                direct(&["source"]),
                vec![],
            ),
            ("SHOW TABLES FROM ice.db", vec![], vec![]),
        ] {
            let outcome = lake.run_with(&[NO_WAIT], sql).await;
            assert_eq!(
                tables(&outcome),
                Some(expected),
                "{sql}: {:?}",
                outcome.result
            );
            let found = outcome.references.unwrap();
            let found: Vec<_> = found.functions.iter().map(|f| f.name.as_str()).collect();
            assert_eq!(found, functions, "{sql}");
        }

        let outcome = lake
            .run_with(&[NO_WAIT], "SELECT id FROM ice.db.source_view")
            .await;
        assert_eq!(
            tables(&outcome),
            Some(vec![
                ("source".to_owned(), "alice".to_owned(), false),
                ("source_view".to_owned(), "alice".to_owned(), true),
            ]),
            "{:?}",
            outcome.result
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_statement_describes_nothing() {
    with_lake(async |lake| {
        lake.workers.set_active(0);
        let outcome = lake
            .run_with(&[NO_WAIT], "SELECT missing FROM ice.db.source")
            .await;
        assert!(outcome.result.is_err() && outcome.references.is_none());

        // The read itself is allowed. Only naming the table in the plan is not.
        lake.policy
            .hide_table("ice", TableName::new("db", "source"));
        for sql in [
            "EXPLAIN (TYPE IO) SELECT cardinality(id) FROM ice.db.source",
            "EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) SELECT id FROM ice.db.source",
        ] {
            let outcome = lake.run_with(&[NO_WAIT], sql).await;
            let error = outcome.result.as_ref().unwrap_err();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.permission_denied",
                "{sql}: {error:?}"
            );
            assert!(outcome.references.is_none(), "{sql}");
        }

        lake.policy.decide(|_, call| match call {
            Call::Catalog(_, CatalogAction::SelectFromColumns { table, .. })
                if table.table == "source" =>
            {
                Err(AccessError::Denied("source is private".into()))
            }
            _ => Ok(()),
        });
        for sql in [
            "SELECT id FROM ice.db.source",
            "EXPLAIN (TYPE LOGICAL) SELECT id FROM ice.db.source",
            "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
            "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source",
        ] {
            let outcome = lake.run_with(&[NO_WAIT], sql).await;
            assert!(outcome.result.is_err(), "{sql}");
            assert!(outcome.references.is_none(), "{sql}");
        }
    })
    .await;
}
