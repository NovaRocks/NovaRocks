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

//! Process-boundary RPC trust acceptance scenarios.
//!
//! These scenarios deliberately use the existing cross-process harness rather
//! than constructing a second mini-cluster. Raw HTTP/2 probes exercise the
//! listener-wide admission layer before routing, while public SQL proves the
//! normal FE-to-BE production path continues through the same 1FE+3BE launch.

use super::connector::{configure_vended_callers, role_local_vended_catalog};
use super::mv_uea7::{install_role_local_catalogs, require_preconfigured_catalog};
use crate::actors::sql;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::sql_execution_controls::SqlIntentOwner;
use crate::scenarios::task_evidence;

#[path = "rpc_trust_controls.rs"]
mod rpc_trust_controls;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use h2::client;
use http::{Request, header};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::vended_rest_catalog::{
    VendedRefreshBehavior, VendedRestCatalogConfig, VendedRestCatalogFixture, VendedS3Credential,
};
use novarocks_cluster_harness::{
    QueryLifecycleStructuredSnapshot, RpcTrustFixture, RpcTrustFixtureMode, TestClusterOwner,
};
use novarocks_cluster_types::RpcEndpoint;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_trust::{RpcEndpointConnector, RpcTrust};
use novarocks_secret::SecretValue;
use prost::Message;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

const REQUIRED_BACKENDS: usize = 3;
const GRPC_UNAUTHENTICATED: u16 = 16;
const GRPC_UNIMPLEMENTED: u16 = 12;
const UNKNOWN_RPC_PATH: &str = "/novarocks.NovaRocksGrpc/Nwt3Unknown";
const HEARTBEAT_PATH: &str = "/novarocks.NovaRocksGrpc/Heartbeat";
const APPLY_TASK_OPERATIONS_PATH: &str = "/novarocks.NovaRocksGrpc/ApplyTaskOperations";
const AUTOMATIC_ENCODED_IP: &str = "rpc-trust/automatic-encoded-ip";
const PEM_ENCODED_IP: &str = "rpc-trust/pem-encoded-ip";
const ENVIRONMENT_BLOCK: &str = "abcdefghijklmnopqrstuvwxyz0123456789_abcdefghijklmnopqrstuvwxyz0";
const BLUE_DOMAIN: &str = "env1.2bujhlsjzcxpjt6ugipg4pra4shzro33qlg4eirfezzpwbhm7xpq";
const DOMAIN_65_BYTES: &str = "env1.cqs23aymyalj353bzdnbchegzqn6bd5l2zilmhb2qcm33g7s6dwa";
const DOMAIN_257_BYTES: &str = "env1.di2v7vzdxx7ycmpsb4q7cc725l5qow3oiv7jezrqwa6nzrtvjriq";
const VENDED_PARITY_BEARER_ENV: &str = "NOVAROCKS_RPC_TRUST_REST_BEARER";
const VENDED_PARITY_CATALOG: &str = "vended_parity";

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    let environment_65 = format!("{ENVIRONMENT_BLOCK}x");
    let environment_257 = format!("{}_", ENVIRONMENT_BLOCK.repeat(4));
    vec![
        Box::new(RpcTrustPositive {
            name: "rpc-trust/plaintext-ip",
            fixture: RpcTrustFixture::plaintext_ip(),
            environment: "blue_".to_owned(),
            expected_domain: BLUE_DOMAIN,
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustPositive {
            name: "rpc-trust/automatic-dns",
            fixture: RpcTrustFixture::automatic_dns(),
            environment: environment_65.clone(),
            expected_domain: DOMAIN_65_BYTES,
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustPositive {
            name: AUTOMATIC_ENCODED_IP,
            fixture: RpcTrustFixture::automatic_encoded_ip(),
            environment: environment_65,
            expected_domain: DOMAIN_65_BYTES,
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustPositive {
            name: "rpc-trust/pem-ip",
            fixture: RpcTrustFixture::pem_ip(),
            environment: environment_257.clone(),
            expected_domain: DOMAIN_257_BYTES,
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustPositive {
            name: PEM_ENCODED_IP,
            fixture: RpcTrustFixture::pem_encoded_ip(),
            environment: environment_257,
            expected_domain: DOMAIN_257_BYTES,
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustNegative::domain_mismatch()),
        Box::new(RpcTrustNegative::plaintext_tls_mismatch()),
        Box::new(RpcTrustNegative::automatic_pem_mismatch()),
        Box::new(VendedCredentialTransportParity::plaintext()),
        Box::new(VendedCredentialTransportParity::automatic()),
        Box::new(VendedCredentialTransportParity::pem()),
    ]
}

struct RpcTrustPositive {
    name: &'static str,
    fixture: RpcTrustFixture,
    environment: String,
    expected_domain: &'static str,
    intent: SqlIntentOwner,
}

impl Scenario for RpcTrustPositive {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("native.trust")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the original RPC trust witness for the selected role fixture",
            ))
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            rpc_trust_fixture: self.fixture.clone().with_deployment_id(&self.environment)?,
            ..Default::default()
        })
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        self.intent
            .freeze(
                rpc_trust_controls::baseline_statements(),
                &[],
                cluster_size,
                original_deadline,
            )
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        ensure!(
            context.handle().rpc_trust_mode() == self.fixture.mode(),
            "RPC trust harness launched a different transport profile"
        );
        let data_endpoint = context.handle().rpc_be_endpoint(0)?;
        let control_endpoint = context.handle().rpc_be_control_endpoint(0)?;
        let trust = context.handle().rpc_probe_trust()?;
        ensure!(
            trust.deployment_id().as_str() == self.expected_domain,
            "RPC trust deployment id differs from the independent digest for {:?}",
            self.environment
        );
        assert_node_environment(context, &self.environment)?;

        for (endpoint, path) in [
            (&data_endpoint, APPLY_TASK_OPERATIONS_PATH),
            (&control_endpoint, HEARTBEAT_PATH),
        ] {
            assert_authentication_order(context, endpoint, &trust, self.fixture.mode(), path)?;
        }
        context.action(
            "proved missing/invalid/valid JWT ordering on both real BE Data and Control listeners",
        );

        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let mut queries = Vec::new();
        let mut participating = BTreeSet::new();
        for index in 0..3 {
            let ordinal = index + 1;
            let selected = self.intent.take(index)?;
            let (rows, snapshot) = rpc_trust_controls::observed_query(
                context,
                &selected,
                &mut connection,
                rpc_trust_controls::BASELINE_SQL,
                &format!("distributed RPC trust acceptance query {ordinal}"),
            )?;
            ensure!(
                rows == vec![1, 2],
                "RPC trust acceptance query {ordinal} returned unexpected rows: {rows:?}"
            );
            let backends =
                assert_query_crossed_trust_boundary(context, &snapshot, "RPC trust query")?;
            queries.push(serde_json::json!({
                "ordinal": ordinal,
                "rows": rows,
                "execution_id": snapshot.execution_id,
                "established_and_released_backends": backends,
                "worker_participations_converged": snapshot.worker_participations_converged,
            }));
            participating.extend(backends);
        }
        // Replaces a per-backend `NOVAROCKS_QUERY_INIT_APPLIED` loop, whose
        // subject -- the retired InitQuery -- no production query sends any
        // more. Its stated property was FE-to-BE admission across every BE,
        // and the task protocol cannot restate that through queries: a query
        // context is established only where the scheduler placed a task, and
        // the constant query above places tasks on one backend. Reading the
        // coordinator's registry proves this reach independently of placement.
        // Eligibility follows authenticated HTTP registration and a successful
        // RPC pull over the worker transport profile under test.
        let topology = context
            .handle()
            .coordinator_worker_topology()
            .context("read the coordinator backend registry over the RPC trust profile")?;
        ensure!(
            topology.len() == REQUIRED_BACKENDS
                && topology.iter().all(|row| row.is_eligible_live()),
            "coordinator registry does not hold {REQUIRED_BACKENDS} eligible-live backends over transport={:?}: {topology:?}",
            self.fixture.mode()
        );
        if matches!(self.name, AUTOMATIC_ENCODED_IP | PEM_ENCODED_IP) {
            assert_encoded_worker_references(context, self.fixture.mode())?;
        }
        context.action(format!(
            "proved real 1FE+3BE topology, authenticated FE-to-BE reach on every BE, and a completed FE/BE query round trip with transport={:?}; terminal snapshots={}, participating backends={participating:?}",
            self.fixture.mode()
            , queries.len()
        ));
        let backends = topology
            .iter()
            .map(|backend| {
                serde_json::json!({
                    "process_id": backend.process_id,
                    "grpc_port": backend.grpc_port,
                    "build_identity": backend.build_identity,
                    "node_version": backend.node_version,
                    "eligible_live": backend.is_eligible_live(),
                })
            })
            .collect::<Vec<_>>();
        let output = context.scenario_root().join("rpc-trust-acceptance.json");
        let runtime = context.handle().runtime();
        let configured_ports = runtime
            .be
            .iter()
            .map(|backend| backend.grpc)
            .collect::<Vec<_>>();
        let evidence = serde_json::json!({
            "sql": rpc_trust_controls::BASELINE_SQL,
            "queries": queries,
            "coordinator_http_port": runtime.fe_http_port,
            "configured_backend_rpc_ports": configured_ports,
            "backends": backends,
        });
        std::fs::write(output, serde_json::to_vec_pretty(&evidence)?)
            .context("retain RPC trust query and topology evidence")?;
        Ok(())
    }
}

fn assert_node_environment(context: &mut ScenarioContext, expected: &str) -> Result<()> {
    let (fe, backends) = context.handle().process_launch_identities();
    for process in std::iter::once(fe).chain(backends) {
        let ready = process
            .ready
            .as_ref()
            .context("missing role READY identity")?;
        ensure!(
            ready.environment == expected,
            "role {} PID {} reported a different environment in READY",
            process.role,
            process.pid
        );
    }
    let timeout = context.remaining("read the FE node environment")?;
    let response = context
        .handle()
        .coordinator_management_get("/v1/info", timeout)?;
    ensure!(response.status == 200, "failed to read FE node info");
    let info: serde_json::Value = serde_json::from_str(&response.body)?;
    ensure!(
        info["environment"].as_str() == Some(expected),
        "FE node info reported a different environment"
    );
    context.action(format!(
        "verified all four role READY environments and FE node info for the exact {}-byte environment",
        expected.len()
    ));
    Ok(())
}

fn assert_encoded_worker_references(
    context: &mut ScenarioContext,
    mode: RpcTrustFixtureMode,
) -> Result<()> {
    let control = context.handle().rpc_be_control_endpoint(0)?;
    let connector = context
        .handle()
        .rpc_probe_connector(control.clone(), mode)?;
    connect_probe(connector).context("dial worker Control using the encoded reference")?;

    let timeout = context.remaining("read admitted encoded RPC endpoints")?;
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/workers", timeout)?;
    ensure!(
        response.status == 200,
        "failed to read the FE backend projection"
    );
    let snapshot: serde_json::Value = serde_json::from_str(&response.body)?;
    let announced = snapshot["workers"]
        .as_array()
        .context("FE backend projection omitted the announced backends")?
        .iter()
        .map(|row| {
            row["endpoint"]
                .as_str()
                .context("FE backend projection omitted an announced endpoint")?
                .parse::<RpcEndpoint>()
                .map_err(anyhow::Error::msg)
        })
        .collect::<Result<BTreeSet<_>>>()?;
    let expected = (0..REQUIRED_BACKENDS)
        .map(|index| context.handle().rpc_be_endpoint(index))
        .collect::<Result<BTreeSet<_>>>()?;
    ensure!(
        announced == expected,
        "FE did not retain the encoded BE references: {announced:?}"
    );
    context.action(format!("connected over {mode:?} TLS to worker Control {control} and observed the encoded BE endpoints in the admitted topology"));
    Ok(())
}

struct RpcTrustNegative {
    name: &'static str,
    fixture: RpcTrustFixture,
    probe_mode: RpcTrustFixtureMode,
    wrong_reference: bool,
}

impl RpcTrustNegative {
    fn domain_mismatch() -> Self {
        Self {
            name: "rpc-trust/reject-jwt-domain-mismatch",
            fixture: RpcTrustFixture::automatic_dns(),
            probe_mode: RpcTrustFixtureMode::Automatic,
            wrong_reference: true,
        }
    }

    fn plaintext_tls_mismatch() -> Self {
        Self {
            name: "rpc-trust/reject-plaintext-tls-mismatch",
            fixture: RpcTrustFixture::plaintext_ip(),
            probe_mode: RpcTrustFixtureMode::Automatic,
            wrong_reference: false,
        }
    }

    fn automatic_pem_mismatch() -> Self {
        Self {
            name: "rpc-trust/reject-automatic-pem-mismatch",
            fixture: RpcTrustFixture::automatic_dns(),
            probe_mode: RpcTrustFixtureMode::Pem,
            wrong_reference: false,
        }
    }
}

impl Scenario for RpcTrustNegative {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("native.trust")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(3)
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            rpc_trust_fixture: self.fixture.clone(),
            ..Default::default()
        })
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let endpoint = if self.wrong_reference {
            RpcEndpoint::from_host_port("127.0.0.1", context.handle().runtime().be[0].grpc)
                .map_err(anyhow::Error::msg)
                .context("construct intentionally wrong automatic TLS reference")?
        } else {
            context.handle().rpc_be_endpoint(0)?
        };
        let connector = context
            .handle()
            .rpc_probe_connector(endpoint, self.probe_mode)?;
        let failure = connect_probe(connector).expect_err("mismatched RPC transport must fail");
        let diagnostic = format!("{failure:#}");
        ensure!(
            !diagnostic.contains("Bearer "),
            "mismatched RPC transport error leaked an authorization value"
        );
        context.action(format!(
            "rejected RPC trust mismatch fixture={:?} probe={:?} before any authenticated RPC dispatch",
            self.fixture.mode(),
            self.probe_mode
        ));
        Ok(())
    }
}

/// Runs one real REST-vended catalog definition over every RPC transport
/// profile and requires the same outcome from each.
///
/// This used to be a gate. The plaintext variant proved that h2c refused a
/// vended definition, because the query-attempt lease carried secret material
/// across the FE/BE boundary and only TLS could protect it in flight. CAD-1
/// took the material off that boundary -- the node that consumes a credential
/// now acquires it under its own catalog identity (D1) -- so there is nothing
/// left for a transport gate to protect, and the gate was removed with it.
///
/// Parity is what replaces it: the same definition must be admitted, reach a
/// backend, and return the same rows on h2c, automatic TLS and PEM TLS alike.
/// A transport-dependent difference here would mean material had found its way
/// back onto the wire.
struct VendedCredentialTransportParity {
    name: &'static str,
    fixture: RpcTrustFixture,
    rest: Mutex<Option<VendedCredentialParityFixture>>,
    intent: SqlIntentOwner,
}

struct VendedCredentialParityFixture {
    rest: IsolatedIcebergRestFixture,
    proxy: VendedRestCatalogFixture,
}

impl VendedCredentialTransportParity {
    fn plaintext() -> Self {
        Self::new(
            "rpc-trust/vended-credential-transport-parity",
            RpcTrustFixture::plaintext_ip(),
        )
    }

    fn automatic() -> Self {
        Self::new(
            "rpc-trust/vended-credential-transport-parity-automatic",
            RpcTrustFixture::automatic_dns(),
        )
    }

    fn pem() -> Self {
        Self::new(
            "rpc-trust/vended-credential-transport-parity-pem",
            RpcTrustFixture::pem_ip(),
        )
    }

    fn new(name: &'static str, fixture: RpcTrustFixture) -> Self {
        Self {
            name,
            fixture,
            rest: Mutex::new(None),
            intent: SqlIntentOwner::default(),
        }
    }

    fn table_loads(&self) -> Result<u64> {
        let fixture = self
            .rest
            .lock()
            .map_err(|_| anyhow::anyhow!("vended transport parity fixture lock poisoned"))?;
        fixture
            .as_ref()
            .map(|fixture| fixture.proxy.audit().table_loads)
            .ok_or_else(|| anyhow::anyhow!("vended transport parity fixture is missing"))
    }
}

impl Scenario for VendedCredentialTransportParity {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "native.trust",
            secondary: &["iceberg.rest"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(3)
            .with_heavy(crate::scenarios::declarations::PROVIDER_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the vended credential read observations",
            ))
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        IsolatedIcebergRestFixture::check_private_inputs()
    }

    fn launch_config_until(
        &self,
        scenario_root: &std::path::Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start isolated REST fixture for vended transport parity")?;
        rest.provision_empty_table("vended_parity_db", "vended_parity_data")
            .context("provision isolated vended transport parity source table")?;
        let endpoints = rest.endpoints().clone();
        let identities = rest
            .provision_vended_s3_identities()
            .context("provision isolated vended transport parity S3 identities")?;
        let proxy = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: VendedS3Credential::new(
                identities.initial.access_key_id,
                SecretValue::new(identities.initial.secret_access_key),
                SecretValue::new(identities.initial.session_token),
            )
            .and_then(|credential| {
                credential.with_not_after_unix_ms(identities.initial.not_after_unix_ms)
            })
            .context("build initial vended transport parity S3 credential")?,
            rotated: VendedS3Credential::new(
                identities.rotated.access_key_id,
                SecretValue::new(identities.rotated.secret_access_key),
                SecretValue::new(identities.rotated.session_token),
            )
            .and_then(|credential| {
                credential.with_not_after_unix_ms(identities.rotated.not_after_unix_ms)
            })
            .context("build rotated vended transport parity S3 credential")?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: VendedRefreshBehavior::IssueRotatedCredential,
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })
        .context("start vended transport parity REST proxy")?;
        let mut fixture = self
            .rest
            .lock()
            .map_err(|_| anyhow::anyhow!("vended transport parity fixture lock poisoned"))?;
        ensure!(
            fixture.is_none(),
            "vended transport parity fixture was initialized more than once"
        );
        let catalog = role_local_vended_catalog(
            VENDED_PARITY_CATALOG,
            proxy.uri(),
            &endpoints,
            VENDED_PARITY_BEARER_ENV,
            None,
        )?;
        *fixture = Some(VendedCredentialParityFixture { rest, proxy });
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: self.fixture.clone(),
            ..Default::default()
        };
        configure_vended_callers(
            &mut launch,
            VENDED_PARITY_BEARER_ENV,
            "rpc-trust-vending-coordinator",
            (0..REQUIRED_BACKENDS).map(|index| format!("rpc-trust-execution-node-be-{index}")),
        );
        install_role_local_catalogs(scenario_root, &mut launch, &[catalog])?;
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        self.intent
            .freeze(
                vec![rpc_trust_controls::grpc_statement(
                    rpc_trust_controls::PARITY_SQL,
                )],
                &[],
                cluster_size,
                original_deadline,
            )
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        ensure!(
            context.handle().rpc_trust_mode() == self.fixture.mode(),
            "vended transport parity launched a different RPC transport profile"
        );
        assert_credential_domain_task_ingress(context, self.fixture.mode())?;

        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        require_preconfigured_catalog(&mut connection, VENDED_PARITY_CATALOG, context.deadline())?;

        let query = rpc_trust_controls::PARITY_SQL;
        let establish_before = (0..REQUIRED_BACKENDS)
            .map(|index| {
                context
                    .handle()
                    .be_log_count(index, task_evidence::PARTICIPATION_ESTABLISH_APPLIED)
            })
            .collect::<Result<Vec<_>>>()?;
        let selected = self.intent.take(0)?;
        let (rows, snapshot) = rpc_trust_controls::observed_query(
            context,
            &selected,
            &mut connection,
            query,
            &format!(
                "real REST-vended query over {:?} RPC transport",
                self.fixture.mode()
            ),
        )?;
        assert_query_crossed_trust_boundary(context, &snapshot, "vended transport parity query")?;
        ensure!(
            rows == vec![0],
            "vended catalog query returned unexpected rows on {:?}: {rows:?}",
            self.fixture.mode()
        );
        // The retired gate proved a negative on h2c: no BE context may exist,
        // because the statement never got past FE admission. Parity needs the
        // opposite evidence, and needs it on every profile -- a query answered
        // without reaching a backend would satisfy the row assertion above
        // while proving nothing about the transport.
        let establish_after = (0..REQUIRED_BACKENDS)
            .map(|index| {
                context
                    .handle()
                    .be_log_count(index, task_evidence::PARTICIPATION_ESTABLISH_APPLIED)
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            establish_after
                .iter()
                .zip(&establish_before)
                .any(|(after, before)| after > before),
            "vended catalog query established no BE context on {:?}: before={establish_before:?} after={establish_after:?}",
            self.fixture.mode()
        );
        context.action(format!(
            "admitted the real vended definition through FE and BE lifecycle over {:?} RPC transport",
            self.fixture.mode()
        ));
        ensure!(
            self.table_loads()? > 0,
            "vended transport parity did not observe a REST table response carrying a lease"
        );
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .rest
            .lock()
            .map_err(|_| anyhow::anyhow!("vended transport parity fixture lock poisoned"))?
            .take();
        let Some(VendedCredentialParityFixture { mut rest, proxy }) = fixture else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
            .context("shutdown isolated vended transport parity REST fixture")
    }
}

fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let count = context.handle().be_count();
    ensure!(
        count == REQUIRED_BACKENDS,
        "{} requires a real 1FE+3BE cluster, got 1FE+{count}BE",
        context.name()
    );
    context.action("verified real independent-process 1FE+3BE topology");
    Ok(())
}

fn assert_authentication_order(
    context: &mut ScenarioContext,
    endpoint: &RpcEndpoint,
    trust: &RpcTrust,
    mode: RpcTrustFixtureMode,
    representative_path: &str,
) -> Result<()> {
    let missing = raw_grpc_probe(
        context
            .handle()
            .rpc_probe_connector(endpoint.clone(), mode)?,
        UNKNOWN_RPC_PATH,
        None,
        None,
    )?;
    ensure!(
        missing.http_status == 200 && missing.grpc_status == Some(GRPC_UNAUTHENTICATED),
        "missing JWT must fail listener admission before unknown-path fallback, got {missing:?}"
    );
    let invalid = raw_grpc_probe(
        context
            .handle()
            .rpc_probe_connector(endpoint.clone(), mode)?,
        UNKNOWN_RPC_PATH,
        Some("Bearer invalid.native.token"),
        None,
    )?;
    ensure!(
        invalid.http_status == 200 && invalid.grpc_status == Some(GRPC_UNAUTHENTICATED),
        "invalid JWT must fail listener admission before unknown-path fallback, got {invalid:?}"
    );
    let authorization = authorization_header(trust)?;
    let valid_unknown = raw_grpc_probe(
        context
            .handle()
            .rpc_probe_connector(endpoint.clone(), mode)?,
        UNKNOWN_RPC_PATH,
        Some(&authorization),
        None,
    )?;
    ensure!(
        valid_unknown.http_status == 200 && valid_unknown.grpc_status == Some(GRPC_UNIMPLEMENTED),
        "valid JWT must reach the RPC unknown-path fallback, got {valid_unknown:?}"
    );
    let valid_rpc = raw_grpc_probe(
        context
            .handle()
            .rpc_probe_connector(endpoint.clone(), mode)?,
        representative_path,
        Some(&authorization),
        // An unterminated protobuf varint is invalid for either request schema.
        Some(&[0, 0, 0, 0, 1, 0xff]),
    )?;
    ensure!(
        valid_rpc.grpc_status == Some(tonic::Code::Internal as u16),
        "valid JWT must reach representative RPC protobuf decode on its exact endpoint, got {valid_rpc:?}"
    );
    Ok(())
}

/// Sends a credential-domain establish directly to one real BE listener.
///
/// This used to prove a transport gate: on h2c the request was refused because
/// it carried confidential material, and on TLS the same bytes were admitted
/// and then rejected structurally. There is no such gate any more -- material
/// never crosses this boundary, because the node that consumes it acquires it
/// under its own catalog identity (CAD-1 D1).
///
/// What is still worth proving is that the announcement is treated identically
/// on both transports and that raw ingress still refuses a malformed request.
/// The request deliberately omits its operation envelope, so every transport
/// must answer with the same structural rejection.
fn assert_credential_domain_task_ingress(
    context: &mut ScenarioContext,
    mode: RpcTrustFixtureMode,
) -> Result<()> {
    let request = proto::ApplyTaskOperationsRequest {
        response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
        operations: vec![proto::TaskOperation {
            envelope: None,
            operation: Some(proto::task_operation::Operation::UpdateParticipation(
                proto::UpdateParticipationRequest {
                    command: Some(proto::update_participation_request::Command::Establish(
                        proto::EstablishParticipationRequest {
                            identity: Some(
                                proto::establish_participation_request::Identity::Background(
                                    proto::ParticipationBackgroundIdentity {},
                                ),
                            ),
                            catalog_assignment: None,
                            initial_credential: Some(proto::ParticipationCredentialDomain {
                                credential_domain_id: 1,
                                epoch: 1,
                                descriptors: Vec::new(),
                            }),
                            ..Default::default()
                        },
                    )),
                },
            )),
        }],
    };
    let mut payload = Vec::new();
    request
        .encode(&mut payload)
        .context("encode direct credential-domain task-ingress probe")?;
    let mut frame = Vec::with_capacity(payload.len() + 5);
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);

    let endpoint = context.handle().rpc_be_endpoint(0)?;
    let connector = context.handle().rpc_probe_connector(endpoint, mode)?;
    let authorization = authorization_header(&context.handle().rpc_probe_trust()?)?;
    let response = raw_grpc_probe(
        connector,
        APPLY_TASK_OPERATIONS_PATH,
        Some(&authorization),
        Some(&frame),
    )?;
    ensure!(
        response.grpc_status == Some(tonic::Code::InvalidArgument as u16),
        "direct credential-domain task ingress returned unexpected status: {response:?}"
    );
    let diagnostic = response.grpc_message.as_deref().unwrap_or_default();
    ensure!(
        !diagnostic.contains("confidential"),
        "raw ingress still speaks of a transport gate that no longer exists: {response:?}"
    );
    ensure!(
        diagnostic.contains("envelope"),
        "raw ingress did not reach structural decode: {response:?}"
    );
    context.action(format!(
        "proved raw BE ApplyTaskOperations treats a credential announcement identically on {mode:?}, with no transport gate in front of it",
    ));
    Ok(())
}

/// Confirms execution and convergence across the trust boundary using
/// this query's exact Task evidence.
fn assert_query_crossed_trust_boundary(
    context: &mut ScenarioContext,
    snapshot: &QueryLifecycleStructuredSnapshot,
    subject: &str,
) -> Result<BTreeSet<usize>> {
    task_evidence::assert_query_completed_across_boundary(context, snapshot, subject)
}

#[derive(Debug, serde::Serialize)]
pub(super) struct GrpcProbe {
    pub(super) http_status: u16,
    pub(super) grpc_status: Option<u16>,
    pub(super) grpc_message: Option<String>,
    // Only the existing bounded mode captures data, after its original cap check.
    // None means unobserved; Some(empty) proves a physically empty response body.
    pub(super) response_body: Option<Vec<u8>>,
}

/// An authenticated plaintext/IP probe for malformed, metadata-only requests. The
/// authorization value is neither returned nor included in its observation.
pub(super) fn bounded_authenticated_probe(
    context: &mut ScenarioContext,
    path: &str,
    frame: &[u8],
) -> Result<GrpcProbe> {
    ensure!(
        frame.len() <= 4096,
        "raw RPC probe request exceeds its bound"
    );
    let endpoint = context.handle().rpc_be_endpoint(0)?;
    let mode = context.handle().rpc_trust_mode();
    ensure!(
        mode == RpcTrustFixtureMode::Plaintext
            && endpoint.host().parse::<std::net::IpAddr>().is_ok(),
        "bounded malformed-request probe requires plaintext and an IP endpoint"
    );
    let connector = context.handle().rpc_probe_connector(endpoint, mode)?;
    let authorization = authorization_header(&context.handle().rpc_probe_trust()?)?;
    let deadline = context
        .remaining("bounded authenticated RPC probe")?
        .min(Duration::from_secs(10));
    raw_grpc_probe_with_deadline(
        connector,
        path,
        Some(&authorization),
        Some(frame),
        Some(deadline),
    )
}

fn authorization_header(trust: &RpcTrust) -> Result<String> {
    let mut request = tonic::Request::new(());
    trust
        .apply_client_authorization(request.metadata_mut())
        .map_err(anyhow::Error::msg)
        .context("issue valid RPC trust test JWT")?;
    request
        .metadata()
        .get("authorization")
        .context("RPC trust interceptor did not add authorization metadata")?
        .to_str()
        .context("RPC trust authorization metadata was not ASCII")
        .map(ToOwned::to_owned)
}

fn connect_probe(connector: RpcEndpointConnector) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("create RPC trust mismatch probe runtime")?
        .block_on(async move {
            let stream = connector
                .connect()
                .await
                .map_err(anyhow::Error::msg)
                .context("connect mismatched RPC transport")?;
            let (_sender, connection) = client::handshake(stream)
                .await
                .context("perform HTTP/2 handshake over mismatched RPC transport")?;
            drop(connection);
            Ok(())
        })
}

fn raw_grpc_probe(
    connector: RpcEndpointConnector,
    path: &str,
    authorization: Option<&str>,
    body: Option<&[u8]>,
) -> Result<GrpcProbe> {
    raw_grpc_probe_with_deadline(connector, path, authorization, body, None)
}

fn raw_grpc_probe_with_deadline(
    connector: RpcEndpointConnector,
    path: &str,
    authorization: Option<&str>,
    body: Option<&[u8]>,
    deadline: Option<Duration>,
) -> Result<GrpcProbe> {
    tokio::runtime::Runtime::new()
        .context("create RPC wire probe runtime")?
        .block_on(async move {
            let mut connection_job = None;
            let probe = async {
                let stream = connector
                    .connect()
                    .await
                    .map_err(anyhow::Error::msg)
                    .context("connect RPC wire probe")?;
                let (mut sender, connection) = client::handshake(stream)
                    .await
                    .context("perform RPC wire probe HTTP/2 handshake")?;
                connection_job = Some(tokio::spawn(connection));
                let mut request = Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/grpc")
                    .header("te", "trailers");
                if let Some(authorization) = authorization {
                    request = request.header(header::AUTHORIZATION, authorization);
                }
                let request = request.body(()).context("build RPC wire probe request")?;
                let end_of_stream = body.is_none();
                let (response, mut send_stream) = sender
                    .send_request(request, end_of_stream)
                    .context("send RPC wire probe request")?;
                if let Some(body) = body {
                    send_stream
                        .send_data(Bytes::copy_from_slice(body), true)
                        .context("send RPC wire probe gRPC frame")?;
                }
                let response = response.await.context("receive RPC wire probe response")?;
                let http_status = response.status().as_u16();
                let header_status = grpc_status(response.headers());
                let header_message = grpc_message(response.headers());
                let mut body = response.into_body();
                let mut response_bytes = 0usize;
                let mut response_body = deadline.map(|_| Vec::new());
                while let Some(bytes) = body
                    .data()
                    .await
                    .transpose()
                    .context("read RPC wire probe body")?
                {
                    response_bytes = response_bytes
                        .checked_add(bytes.len())
                        .context("RPC probe response byte overflow")?;
                    ensure!(
                        deadline.is_none() || response_bytes <= 4096,
                        "malformed-request Response exceeds probe bound"
                    );
                    if let Some(captured) = response_body.as_mut() {
                        captured.extend_from_slice(&bytes);
                    }
                }
                let trailer_status = body
                    .trailers()
                    .await
                    .context("read RPC wire probe trailers")?;
                let grpc_status =
                    header_status.or_else(|| trailer_status.as_ref().and_then(grpc_status));
                let grpc_message =
                    header_message.or_else(|| trailer_status.as_ref().and_then(grpc_message));
                Ok(GrpcProbe {
                    http_status,
                    grpc_status,
                    grpc_message,
                    response_body,
                })
            };
            let result =
                match deadline {
                    Some(deadline) => match tokio::time::timeout(deadline, probe).await {
                        Ok(result) => result,
                        Err(error) => Err(anyhow::Error::from(error)
                            .context("absolute RPC probe deadline exceeded")),
                    },
                    None => probe.await,
                };
            // Response failure or timeout must also abort and actually join
            // the owned HTTP/2 connection job. Peer keep-alive is not its exit signal.
            let joined = rpc_trust_controls::join_probe_connection(connection_job).await;
            rpc_trust_controls::with_cleanup(result, joined)
        })
}

fn grpc_status(headers: &http::HeaderMap) -> Option<u16> {
    headers
        .get("grpc-status")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

fn grpc_message(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get("grpc-message")
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_the_full_rpc_trust_transport_matrix() {
        let names = scenarios()
            .into_iter()
            .map(|scenario| scenario.name())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "rpc-trust/plaintext-ip",
                "rpc-trust/automatic-dns",
                "rpc-trust/automatic-encoded-ip",
                "rpc-trust/pem-ip",
                "rpc-trust/pem-encoded-ip",
                "rpc-trust/reject-jwt-domain-mismatch",
                "rpc-trust/reject-plaintext-tls-mismatch",
                "rpc-trust/reject-automatic-pem-mismatch",
                "rpc-trust/vended-credential-transport-parity",
                "rpc-trust/vended-credential-transport-parity-automatic",
                "rpc-trust/vended-credential-transport-parity-pem",
            ]
        );
    }

    #[test]
    fn negative_transport_scenarios_have_no_test_session_authority() {
        let deadline = Instant::now() + Duration::from_secs(5);
        for scenario in [
            RpcTrustNegative::domain_mismatch(),
            RpcTrustNegative::plaintext_tls_mismatch(),
            RpcTrustNegative::automatic_pem_mismatch(),
        ] {
            assert!(
                scenario
                    .test_session_plan(
                        &ScenarioLaunchConfig::default(),
                        Path::new("/unused"),
                        REQUIRED_BACKENDS,
                        deadline,
                    )
                    .unwrap()
                    .is_none()
            );
        }
    }
}
