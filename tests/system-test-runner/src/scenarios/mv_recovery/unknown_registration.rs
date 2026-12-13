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
    MvContentEffect, MvNameGraceRestart, assert_content_refresh_explain,
    assert_rest_snapshot_state_unchanged, assert_rows, connect, current_mv_storage_name,
    load_mv_storage_metadata, prepare_content_effect_source, refresh, require_three_backends,
};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::publication_catalog::{PublicationFault, RetainedMvCommit};
use serde_json::json;
use std::{fs, path::Path};

const CATALOG: &str = "system_mv_name_grace";
const TARGET: &str = "orders_mv";
const PENDING_PREFIX: &str = "novarocks.doc.v2.mark.novarocks.mv~pending~";
const RELEASE_PREFIX: &str = "novarocks.doc.v2.mark.novarocks.mv~pending-released~";

#[derive(Default)]
pub(super) struct MvPendingReleaseProof {
    fixture: MvNameGraceRestart,
}

impl Scenario for MvPendingReleaseProof {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(super::WORKERS)
    }

    fn name(&self) -> &'static str {
        "mv/content-unknown-pending-release"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        self.fixture.launch_config_until(scenario_root, deadline)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (rest, control) = {
            let fixture = self
                .fixture
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
            let (rest, proxy) = fixture.as_ref().context("managed MV fixture is missing")?;
            (rest.rest_uri().to_owned(), proxy.control()?)
        };
        let mut conn = connect(context)?;
        prepare_content_effect_source(context, &mut conn, CATALOG)?;
        let original = load_mv_storage_metadata(context, &rest, "ns", TARGET)?;
        let storage = current_mv_storage_name(context, &rest, "ns", TARGET)?;
        let before = control.mutation_counts("ns", &storage);
        let refusal = control.fault_mv_commit(
            "ns",
            &storage,
            RetainedMvCommit::Publication,
            PublicationFault::BeforeDispatchForbidden,
        )?;
        let failed = conn
            .execute(MvContentEffect::REFRESH)
            .expect_err("the original forbidden publication succeeded");
        let _ = super::mv_public_error(&failed)?;
        let refused = refusal.finish()?;
        ensure!(
            refused.summary().contains("forbidden-not-dispatched")
                && !refused.summary().contains("request-forwarded"),
            "refused publication was forwarded: {}",
            refused.summary()
        );
        let after = load_mv_storage_metadata(context, &rest, "ns", TARGET)?;
        assert_rest_snapshot_state_unchanged(&original, &after)?;
        let properties = after["properties"]
            .as_object()
            .context("missing table properties")?;
        let pending: Vec<_> = properties
            .keys()
            .filter(|key| key.starts_with(PENDING_PREFIX))
            .collect();
        ensure!(
            pending.len() == 1,
            "deterministic refusal lost the exact original Pending"
        );
        ensure!(
            !properties.keys().any(|key| key.starts_with(RELEASE_PREFIX)),
            "a local commit refusal emitted a shared PendingReleased"
        );
        super::require_content_commit_count(before, control.mutation_counts("ns", &storage), 1)?;
        assert_content_refresh_explain(context, &mut conn, "StrictRecovery")?;
        refresh(context, &mut conn, TARGET)?;
        let committed = load_mv_storage_metadata(context, &rest, "ns", TARGET)?;
        ensure!(
            committed["current-snapshot-id"] != original["current-snapshot-id"]
                && committed["properties"].get(pending[0]).is_none(),
            "strict replay did not consume the exact original obligation"
        );
        fs::write(
            context.scenario_root().join("pending-release-proof.json"),
            serde_json::to_vec_pretty(
                &json!({"reference": pending[0], "refused_dispatch": refused.summary(),
              "parent": original["current-snapshot-id"], "published": committed["current-snapshot-id"]}),
            )?,
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, v2 FROM orders_mv ORDER BY k1",
            &[(2, 20), (3, 30)],
            "verify the observed strict replay result",
        )
    }

    fn teardown(&self) -> Result<()> {
        self.fixture.teardown()
    }
}
