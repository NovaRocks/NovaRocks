// SPDX-License-Identifier: Apache-2.0

//! Compare Trino HTTP completions with independent Glue and object observations.
use super::{
    connector::{require_three_backends, sql_endpoint},
    glue_native_lifecycle::GlueNativeLifecycle,
    mv_uea7::require_preconfigured_catalog,
};
use crate::{
    actors::sql::{SqlSession, expect_update_count, integer_column},
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{path::Path, time::Instant};

#[derive(Default)]
pub(super) struct GlueNativePublication(GlueNativeLifecycle);

impl Scenario for GlueNativePublication {
    fn name(&self) -> &'static str {
        "connector/glue-native-publication"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.publication")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = self.0.declaration();
        declaration.owned_inputs = ScenarioDeclaration::member(file!()).owned_inputs;
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        self.0.launch_config_until(root, deadline)
    }
    fn teardown(&self) -> Result<()> {
        self.0.teardown()
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        require_preconfigured_catalog(&mut sql, "lake", context.deadline())?;
        let fixture = self.0.fixtures.lock().unwrap();
        let fixture = fixture.as_ref().context("missing publication fixture")?;
        let catalog = || fixture.state.lock().unwrap();
        let pointer = |name: &str| -> Result<String> {
            Ok(catalog().tables[name]["Parameters"]["metadata_location"]
                .as_str()
                .context("missing Glue pointer")?
                .to_string())
        };
        let object = |path: &str| {
            fixture
                .storage
                .object_snapshot_for_test()
                .into_iter()
                .find(|o| format!("s3://{}/{}", o.bucket, o.key) == path)
        };
        let document = |path: &str| -> Result<Value> {
            Ok(serde_json::from_slice(
                &object(path).context("missing committed metadata")?.bytes,
            )?)
        };
        sql.execute("CREATE SCHEMA lake.orders")?;
        sql.execute("CREATE TABLE lake.orders.items (id bigint) WITH (max_previous_versions=1, delete_after_commit_enabled=true)")?;
        let initial = pointer("items")?;
        context.action("lose the first conditional response and reconcile its exact candidate");
        catalog().lose_update = true;
        expect_update_count(&sql.execute("INSERT INTO lake.orders.items VALUES 7,8")?, 2)?;
        let append = pointer("items")?;
        {
            let state = catalog();
            ensure!(
                state.updates.len() == 2,
                "expected one conditional replay, got {}",
                state.updates.len()
            );
            ensure!(state.updates[0] == state.updates[1]);
            ensure!(state.updates[0]["VersionId"] == "1");
            ensure!(
                state.updates[0]["TableInput"]["Parameters"]["previous_metadata_location"]
                    == initial
            );
        }
        let inserted = document(&append)?;
        ensure!(inserted["metadata-log"][0]["metadata-file"] == initial);
        ensure!(inserted["snapshots"].as_array().context("snapshots")?.len() == 2);
        context.action("alter without a snapshot, then check exact history retirement");
        let alter = sql.execute("ALTER TABLE lake.orders.items ADD COLUMN label varchar")?;
        ensure!(alter.update_count.is_none());
        let altered = pointer("items")?;
        let after = document(&altered)?;
        ensure!(after["current-snapshot-id"] == inserted["current-snapshot-id"]);
        ensure!(
            after["metadata-log"]
                .as_array()
                .context("metadata log")?
                .len()
                == 1
        );
        ensure!(after["metadata-log"][0]["metadata-file"] == append);
        ensure!(object(&initial).is_none() && object(&append).is_some());
        sql.execute(
            "ALTER TABLE lake.orders.items SET PROPERTIES delete_after_commit_enabled=false",
        )?;
        ensure!(object(&append).is_some());
        let before = pointer("items")?;
        ensure!(
            sql.execute(
                "ALTER TABLE lake.orders.items SET PROPERTIES max_previous_versions=DEFAULT"
            )
            .is_err()
        );
        ensure!(pointer("items")? == before);
        context.action("leave a rejected ALTER candidate for orphan cleanup");
        catalog().reject_update = true;
        let attempts = catalog().updates.len();
        ensure!(
            sql.execute("ALTER TABLE lake.orders.items ADD COLUMN rejected bigint")
                .is_err()
        );
        ensure!(catalog().updates.len() == attempts + 1);
        ensure!(pointer("items")? == before);
        let rejected =
            catalog().updates[attempts]["TableInput"]["Parameters"]["metadata_location"].clone();
        ensure!(object(rejected.as_str().context("candidate")?).is_some());
        ensure!(
            integer_column(&sql.execute("SELECT id FROM lake.orders.items ORDER BY id")?)?
                == [7, 8]
        );

        context.action("verify that each CTAS starts with a complete version zero");
        let updates = catalog().updates.len();
        let creates = catalog().creates;
        for (name, filter, count) in [("copied", "true", 2), ("empty_copy", "id<0", 0)] {
            catalog().lose_create = count > 0;
            let result = sql.execute(format!(
                "CREATE TABLE lake.orders.{name} AS SELECT id FROM lake.orders.items WHERE {filter}"
            ))?;
            expect_update_count(&result, count)?;
            let location = pointer(name)?;
            ensure!(location.contains("/metadata/00000-"));
            let first = document(&location)?;
            ensure!(
                first["snapshots"]
                    .as_array()
                    .context("initial snapshots")?
                    .len()
                    == 1
            );
            let snapshot = &first["snapshots"][0];
            ensure!(snapshot["parent-snapshot-id"].is_null());
            ensure!(snapshot["summary"]["operation"] == "append");
            ensure!(snapshot["snapshot-id"] == first["refs"]["main"]["snapshot-id"]);
            ensure!(
                object(
                    snapshot["manifest-list"]
                        .as_str()
                        .context("manifest list")?
                )
                .is_some()
            );
            ensure!(
                integer_column(&sql.execute(format!("SELECT count(*) FROM lake.orders.{name}"))?)?
                    == [count as i64]
            );
        }
        ensure!(catalog().creates == creates + 2);
        ensure!(catalog().updates.len() == updates);
        ensure!(!catalog().invalid);
        ensure!(fixture.glue.events().iter().all(|e| e.matched));
        ensure!(
            fixture
                .storage
                .request_log()
                .iter()
                .all(|r| r.credential_key_id.as_deref() == Some("data-id"))
        );
        Ok(())
    }
}
