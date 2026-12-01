// SPDX-License-Identifier: Apache-2.0

use super::connector::{configure_vended_callers, role_local_vended_catalog};
use super::mv_uea7::install_role_local_catalogs;
use crate::actors::sql::{self, SqlSession};
use crate::scenario::{Scenario, ScenarioContext, ScenarioDeclaration, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::isolated_iceberg_rest::{
    IsolatedIcebergRestFixture, IsolatedStsS3Identity,
};
use novarocks_cluster_harness::vended_rest_catalog::{
    VendedRestCatalogConfig, VendedRestCatalogFixture, VendedS3Credential,
};
use novarocks_secret::SecretValue;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

const REST_TOKEN_ENV: &str = "NOVA_TEST_ROLE_LOCAL_REST_TOKEN";
const ROLE_TOKENS: [&str; 4] = ["catalog-fe", "catalog-be-0", "catalog-be-1", "catalog-be-2"];

#[derive(Default)]
pub(super) struct RoleLocalRestIdentity {
    fixture: Mutex<Option<(VendedRestCatalogFixture, IsolatedIcebergRestFixture)>>,
}

impl Scenario for RoleLocalRestIdentity {
    fn name(&self) -> &'static str {
        "connector/role-local-rest-identity"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration =
            super::declarations::for_module("connector", self.name(), true, false);
        declaration.impact.paths.extend([
            "novarocks/connector/iceberg/src/execution_authority.rs".into(),
            "novarocks/connector/iceberg/src/rest_protocol/**".into(),
            "tests/cluster-harness/src/vended_rest_catalog.rs".into(),
            "tests/system-test-runner/src/scenarios/role_local_rest_identity.rs".into(),
        ]);
        declaration.initial_state = Some(
            "Private REST and MinIO project with real STS sessions and scoped delegated table access",
        );
        declaration
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let (mut rest, _) =
            IsolatedIcebergRestFixture::start_private_with_budget(root, budget, false)?;
        rest.provision_empty_table("role_identity", "data")?;
        let endpoints = rest.endpoints().clone();
        let sessions = rest.provision_vended_s3_identities()?;
        let proxy = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: credential(sessions.initial)?,
            rotated: credential(sessions.rotated)?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })?;
        proxy.observe_callers(ROLE_TOKENS.into_iter().map(SecretValue::new).collect())?;

        let catalog = role_local_vended_catalog(
            "role_authority",
            proxy.uri(),
            &endpoints,
            REST_TOKEN_ENV,
            None,
        )?;
        let mut launch = ScenarioLaunchConfig {
            native_trust_fixture: novarocks_cluster_harness::NativeTrustFixture::pem_ip(),
            ..Default::default()
        };
        install_role_local_catalogs(root, &mut launch, &[catalog])?;
        configure_vended_callers(
            &mut launch,
            REST_TOKEN_ENV,
            ROLE_TOKENS[0],
            ROLE_TOKENS[1..].iter().copied().map(str::to_owned),
        );
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("role-local REST fixture poisoned"))?;
        ensure!(slot.is_none(), "role-local REST fixture launched twice");
        *slot = Some((proxy, rest));
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == 3,
            "role-local REST identity requires native 1FE+3BE"
        );
        let baseline = super::connector::resource_baseline(context)?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let output = session
            .execute("INSERT INTO role_authority.role_identity.data VALUES (7), (11), (19)")?;
        sql::expect_update_count(&output, 3)?;
        context.action("wrote three rows through the role-local REST catalog");
        let rows = sql::integer_column(
            &session.execute("SELECT v FROM role_authority.role_identity.data ORDER BY v")?,
        )?;
        ensure!(
            rows == [7, 11, 19],
            "unexpected role-local vended read-back: {rows:?}"
        );
        super::connector::await_resource_convergence(
            context,
            &baseline,
            "role-local REST identity",
        )?;
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("role-local REST fixture poisoned"))?;
        let (proxy, _) = slot.as_ref().context("missing role-local REST fixture")?;
        let (callers, unknown) = proxy.caller_audit()?;
        let (fe, backends) = callers
            .split_first()
            .context("missing expected FE caller")?;
        ensure!(
            unknown == 0
                && fe.configuration > 0
                && fe.table_load > 0
                && backends.iter().all(|be| be.configuration == 0)
                && backends
                    .iter()
                    .any(|be| be.credential_endpoint + be.table_load > 0),
            "roles did not use their own catalog identities and frozen routes: {callers:?}, unknown={unknown}"
        );
        std::fs::write(
            context
                .scenario_root()
                .join("role-local-rest-requests.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "frontend": fe,
                "backends": backends,
                "unknown_caller_count": unknown,
                "rows": rows,
            }))?,
        )?;
        drop(slot);
        context.action("Verified actual REST control and vended storage calls used independent role identities");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("role-local REST fixture poisoned"))?
            .take();
        if let Some((proxy, mut rest)) = fixture {
            drop(proxy);
            rest.shutdown()?;
        }
        Ok(())
    }
}

fn credential(identity: IsolatedStsS3Identity) -> Result<VendedS3Credential> {
    VendedS3Credential::new(
        identity.access_key_id,
        SecretValue::new(identity.secret_access_key),
        SecretValue::new(identity.session_token),
    )?
    .with_not_after_unix_ms(identity.not_after_unix_ms)
}
