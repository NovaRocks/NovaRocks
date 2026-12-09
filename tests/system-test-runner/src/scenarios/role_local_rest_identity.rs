// SPDX-License-Identifier: Apache-2.0

use super::connector::{configure_vended_callers, role_local_vended_catalog};
use super::declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED};
use super::mv_uea7::install_role_local_catalogs;
use crate::actors::sql::{self, SqlSession, StatementFailure};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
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
    fixture: Mutex<Option<RoleRestFixture>>,
}

struct RoleRestFixture {
    same_origin: Option<VendedRestCatalogFixture>,
    external_catalog: Option<VendedRestCatalogFixture>,
    external_credentials: Option<VendedRestCatalogFixture>,
    rest: IsolatedIcebergRestFixture,
}

impl Scenario for RoleLocalRestIdentity {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.rest")
    }

    fn name(&self) -> &'static str {
        "connector/role-local-rest-identity"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::member(file!())
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::DuringExecution(
                "caller and request evidence at each exact REST credential origin",
            ))
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("role-local REST fixture poisoned"))?;
        ensure!(slot.is_none(), "role-local REST fixture launched twice");
        let (rest, _) = IsolatedIcebergRestFixture::start_private_with_budget(root, budget, false)?;
        let fixture = slot.insert(RoleRestFixture {
            same_origin: None,
            external_catalog: None,
            external_credentials: None,
            rest,
        });
        let rest = &mut fixture.rest;
        rest.provision_empty_table("role_identity", "data")?;
        let endpoints = rest.endpoints().clone();
        let sessions = rest.provision_vended_s3_identities()?;
        let fixture_config = VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: credential(sessions.initial)?,
            rotated: credential(sessions.rotated)?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        };
        let same_origin = fixture
            .same_origin
            .insert(VendedRestCatalogFixture::start(fixture_config.clone())?);
        let external_catalog = fixture
            .external_catalog
            .insert(VendedRestCatalogFixture::start(fixture_config.clone())?);
        let external_credentials = fixture
            .external_credentials
            .insert(VendedRestCatalogFixture::start(fixture_config)?);
        let endpoint = format!(
            "{}/_fixture/vended-credentials/refresh",
            external_credentials.uri()
        );
        external_catalog.advertise_external_refresh_endpoint(endpoint.clone())?;
        for fixture in [&*same_origin, &*external_catalog, &*external_credentials] {
            fixture.observe_callers(ROLE_TOKENS.into_iter().map(SecretValue::new).collect())?;
        }

        let catalogs = [
            role_local_vended_catalog(
                "role_authority",
                same_origin.uri(),
                &endpoints,
                REST_TOKEN_ENV,
                None,
            )?,
            role_local_vended_catalog(
                "role_allowed",
                external_catalog.uri(),
                &endpoints,
                REST_TOKEN_ENV,
                Some(&endpoint),
            )?,
            role_local_vended_catalog(
                "role_denied",
                external_catalog.uri(),
                &endpoints,
                REST_TOKEN_ENV,
                None,
            )?,
        ];
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: novarocks_cluster_harness::RpcTrustFixture::pem_ip(),
            ..Default::default()
        };
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
        configure_vended_callers(
            &mut launch,
            REST_TOKEN_ENV,
            ROLE_TOKENS[0],
            ROLE_TOKENS[1..].iter().copied().map(str::to_owned),
        );
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == super::connector::ACCEPTANCE_WORKERS,
            "role-local REST identity requires 1FE+3BE"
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
        let cross_rows = sql::integer_column(
            &session.execute("SELECT v FROM role_allowed.role_identity.data ORDER BY v")?,
        )?;
        ensure!(
            cross_rows == rows,
            "authorized external route did not return the original rows"
        );
        super::connector::await_resource_convergence(
            context,
            &baseline,
            "allowed credential origin",
        )?;
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("role-local REST fixture poisoned"))?;
        let fixture = slot.as_ref().context("missing role-local REST fixture")?;
        let same_origin = fixture
            .same_origin
            .as_ref()
            .context("same-origin REST fixture not prepared")?;
        let external_catalog = fixture
            .external_catalog
            .as_ref()
            .context("external catalog fixture not prepared")?;
        let external_credentials = fixture
            .external_credentials
            .as_ref()
            .context("external credential fixture not prepared")?;

        let (callers, unknown) = same_origin.caller_audit()?;
        let (fe, backends) = callers
            .split_first()
            .context("missing expected FE caller")?;
        ensure!(
            unknown == 0
                && fe.configuration > 0
                && fe.table_load > 0
                && backends.iter().all(|be| be.configuration == 0)
                && backends.iter().any(|be| be.credential_endpoint > 0),
            "roles did not use their own catalog identities and frozen routes: {callers:?}, unknown={unknown}"
        );
        let (authorized, authorized_unknown) = external_credentials.caller_audit()?;
        ensure!(
            authorized_unknown == 0
                && authorized[0].credential_endpoint == 0
                && authorized[1..].iter().any(|be| be.credential_endpoint > 0)
                && authorized
                    .iter()
                    .all(|caller| caller.configuration + caller.table_load + caller.other == 0),
            "the authorized credential origin has unexpected callers: {authorized:?}, unknown={authorized_unknown}"
        );
        let before_refusal = external_credentials.audit().refreshes;
        let (metadata_before_refusal, metadata_unknown_before_refusal) =
            external_catalog.caller_audit()?;
        let denied = session
            .execute("SELECT v FROM role_denied.role_identity.data ORDER BY v")
            .err()
            .context("untrusted origin must fail the original read")?;
        let StatementFailure::Trino(failure) = denied else {
            anyhow::bail!("untrusted origin did not produce a Trino error: {denied}");
        };
        ensure!(
            failure.error_code == 0
                && failure.error_name == "GENERIC_USER_ERROR"
                && failure.error_type == "USER_ERROR"
                && failure
                    .message
                    .starts_with("[query.execution.invalid_data]"),
            "unexpected untrusted credential origin error: {failure:?}"
        );
        let (after_refusal, unknown_after_refusal) = external_credentials.caller_audit()?;
        ensure!(
            external_credentials.audit().refreshes == before_refusal
                && unknown_after_refusal == authorized_unknown
                && after_refusal == authorized,
            "the denied catalog made a request to an untrusted credential origin"
        );
        let (metadata_callers, metadata_unknown) = external_catalog.caller_audit()?;
        ensure!(
            metadata_unknown == 0
                && metadata_unknown == metadata_unknown_before_refusal
                && metadata_before_refusal[0].table_load > 0
                && metadata_callers[0].table_load > metadata_before_refusal[0].table_load
                && metadata_callers[1..]
                    .iter()
                    .all(|be| be.configuration + be.table_load + be.credential_endpoint == 0),
            "cross-origin reads unexpectedly used the catalog session from a BE"
        );
        std::fs::write(
            context
                .scenario_root()
                .join("role-local-rest-requests.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "coordinator": fe,
                "backends": backends,
                "unknown_caller_count": unknown,
                "rows": rows,
                "authorized_credential_origin_callers": authorized,
                "authorized_catalog_origin_callers": metadata_callers,
                "denied_credential_origin_requests": 0,
                "denied_error_name": failure.error_name,
            }))?,
        )?;
        drop(slot);
        super::connector::await_resource_convergence(
            context,
            &baseline,
            "denied credential origin",
        )?;
        context.action("Verified independent REST roles and credential calls for same, authorized and refused origins");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("role-local REST fixture poisoned"))?
            .take();
        if let Some(RoleRestFixture {
            same_origin,
            external_catalog,
            external_credentials,
            mut rest,
        }) = fixture
        {
            drop((same_origin, external_catalog, external_credentials));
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
