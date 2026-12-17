// SPDX-License-Identifier: Apache-2.0

//! Worker admission and the original response during one BE SIGTERM.

use super::{
    MembershipActor, REQUIRED_BACKENDS, RestartAfterEstablishRendezvous, membership_cleanup,
    membership_http_actor, membership_statement, query_membership, require_nodes, wait_membership,
};
use crate::actors::sql::{SqlSession, StatementFailure};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::role_startup::RoleRendezvous;
use crate::scenarios::rpc::{
    HEARTBEAT_PATH, authorization_header, only_successful_receipt, raw_acquire_admission_ticket,
    raw_apply_task_operations_until, raw_participation, raw_unary,
};
use crate::scenarios::sql_execution_controls::SqlIntentOwner;
use crate::scenarios::static_catalog_placement::StaticRestCatalogs;
use crate::scenarios::task_creation::receipt_verdict;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::RoleTarget;
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::preconfigured_catalog::PreparedRoleCatalogDirectory;
use novarocks_cluster_harness::test_sessions::{ClusterTestSessionPlan, RoleSlot};
use novarocks_execution_types::{AdmissionEpochCapability, TaskOperationId};
use novarocks_observation_markers::{
    ObservationAction, WORKER_DRAIN_ACQUIRE_REFUSED, WORKER_DRAIN_ESTABLISH_DELIVERY,
};
use novarocks_proto::novarocks as proto;
use prost::Message;
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

const BACKEND: usize = 0;
const CATALOG: &str = "worker_drain";
const SELECT: &str = "SELECT v FROM worker_drain.probe.source ORDER BY v";

#[derive(Default)]
pub(super) struct WorkerDrainShutdown {
    rest_catalogs: StaticRestCatalogs,
    join: crate::scenarios::work_termination::Gate,
    intent: SqlIntentOwner,
}

impl Scenario for WorkerDrainShutdown {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn name(&self) -> &'static str {
        "membership/worker-drain-shutdown"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        crate::scenarios::work_termination::listener_join(
            ScenarioDeclaration::member(file!())
                .with_workers(REQUIRED_BACKENDS)
                .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
                .with_environment(DOCKER_ENVIRONMENT)
                .with_heavy(PRIVATE_REST)
                .with_observation(ScenarioObservation::Prelaunch(
                    "original SQL and worker drain with the private catalog",
                )),
        )
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let source =
            self.rest_catalogs
                .catalog(root, deadline, CATALOG, "worker-drain-warehouse")?;
        let definition = std::slice::from_ref(&source);
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("catalogs-fe"), definition)?;
        let mut launch = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for index in 0..REQUIRED_BACKENDS {
            let be = PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("catalogs-be-{index}")),
                definition,
            )?;
            be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_worker_drain(
            &self.join,
            membership_statement(SELECT),
            BACKEND,
            cluster_size,
            deadline,
        )?))
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "expected 1FE+3BE"
        );
        let deadline = context.deadline();
        let initial_ids = (0..REQUIRED_BACKENDS)
            .map(|index| context.handle().worker_process_id(index))
            .collect::<Result<Vec<_>>>()?;
        let backend = initial_ids[BACKEND];
        let launches = context.handle().recheck_live_process_launch_identities()?;
        let be_launch = &launches[BACKEND + 1];
        let ready = be_launch
            .ready
            .as_ref()
            .context("BE launch lacks its original directory")?;
        let grant_process = context
            .handle()
            .authenticated_role_process(RoleSlot::Backend(BACKEND))?;
        ensure!(
            grant_process.process_id == backend.to_string(),
            "BE drain grant names another process"
        );

        let mut setup = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        setup.execute("CREATE SCHEMA worker_drain.probe")?;
        setup.execute("CREATE TABLE worker_drain.probe.source (v BIGINT)")?;
        for value in 1..=6 {
            setup.execute(format!(
                "INSERT INTO worker_drain.probe.source VALUES ({value})"
            ))?;
        }
        drop(setup);

        let management = membership_http_actor(context, "worker-drain")?;
        let fe = require_nodes(context, &management, "worker-drain-before", &initial_ids)?;
        let initial = backend_info(
            context,
            ready.http_port.context("worker HTTP is not enabled")?,
            "before",
        )?;
        ensure!(
            initial["nodeId"] == ready.installation_node_id
                && initial["environment"] == ready.environment
                && initial["starting"] == false
                && initial["state"] == "ACTIVE",
            "BE primary HTTP reported another installation or phase: {initial}"
        );

        let mode = context.handle().rpc_trust_mode();
        let endpoint = context.handle().rpc_be_endpoint(BACKEND)?;
        let connector = context.handle().rpc_probe_connector(endpoint, mode)?;
        let control_endpoint = context.handle().rpc_be_control_endpoint(BACKEND)?;
        let control_connector = context
            .handle()
            .rpc_probe_connector(control_endpoint, mode)?;
        let trust = context.handle().rpc_probe_trust()?;
        let authorization = authorization_header(&trust)?;
        let heartbeat_request = proto::HeartbeatRequest {};
        let initial_heartbeat: proto::HeartbeatResponse = raw_unary(
            control_connector,
            HEARTBEAT_PATH,
            &authorization,
            heartbeat_request,
            deadline,
        )?;
        crate::scenarios::rpc::verify_heartbeat_process(&initial_heartbeat, backend)?;
        let original = initial_heartbeat
            .descriptor
            .as_ref()
            .context("initial heartbeat omitted BE descriptor")?;
        ensure!(
            initial_heartbeat.reported_state == proto::WorkerReportedState::Running as i32,
            "expected the exact Running BE heartbeat"
        );
        let expected = context
            .handle()
            .coordinator_worker_topology()?
            .into_iter()
            .find(|row| {
                row.process_id.as_deref() == Some(backend.to_string().as_str())
                    && row.is_eligible_live()
            })
            .context("target is not eligible from its original RPC observations")?;
        let epoch = initial_heartbeat
            .admission_epoch_capability
            .clone()
            .context("initial heartbeat omitted epoch")?;
        let initial_epoch =
            AdmissionEpochCapability::try_from_bytes(epoch.value.as_slice().try_into()?)?;
        ensure!(
            original.node_version == expected.node_version,
            "target node version differs between its exact heartbeat and FE"
        );
        retain_heartbeat(context, "before", &initial_heartbeat)?;
        let probe = raw_participation(backend);
        let initial_acquire = raw_acquire_admission_ticket(probe.clone(), epoch.clone());
        let initial_receipt = only_successful_receipt(
            raw_apply_task_operations_until(
                &connector,
                &authorization,
                vec![initial_acquire.clone()],
                deadline,
            )?,
            "known-valid Acquire before SIGTERM",
        )?;
        let initial_verdict = receipt_verdict(&initial_receipt)?;
        ensure!(
            initial_receipt.operation_id
                == initial_acquire
                    .envelope
                    .as_ref()
                    .and_then(|e| e.operation_id.clone())
                && initial_verdict.outcome == proto::TaskOperationOutcome::Accepted as i32
                && matches!(&initial_verdict.ack,
                    Some(proto::task_operation_verdict::Ack::ParticipationAdmissionTicket(ack))
                    if ack.participation.as_ref() == Some(&probe) && ack.ticket_id.is_some()),
            "known-valid Acquire must return the exact original admission receipt"
        );
        let mut initial_receipt_redacted = initial_receipt.clone();
        if let Some(proto::task_operation_receipt::Result::Verdict(verdict)) =
            &mut initial_receipt_redacted.result
            && let Some(proto::task_operation_verdict::Ack::ParticipationAdmissionTicket(ticket)) =
                &mut verdict.ack
        {
            ticket.ticket_id = None;
        }
        fs::write(
            context
                .scenario_root()
                .join("worker-drain-acquire-before.redacted.pb"),
            initial_receipt_redacted.encode_to_vec(),
        )?;

        let selected = self.intent.take(0)?;
        let establish = RestartAfterEstablishRendezvous::bind(&selected.token)?;
        let drain = RoleRendezvous::bind(&selected.token)?;
        let original_sql = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = original_sql.submit(SELECT)?;
        let (pending, observation) = selected.arm_pending(context, pending, SELECT)?;
        let actor = match MembershipActor::start(original_sql, pending, deadline) {
            Ok(actor) => actor,
            Err(error) => {
                let cleanup = context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&observation, deadline);
                return membership_cleanup(Err(error), cleanup);
            }
        };

        let primary = (|| -> Result<()> {
            let pending_receipt = establish.wait_for_trigger(deadline)?;
            let selected_attempt = context
                .handle()
                .selected_execution_observation_binding(
                    BACKEND,
                    ObservationAction::TaskProtocol.as_str(),
                    &selected.token,
                    Some(1),
                )?
                .context("original selected Establish has no bound execution")?;
            selected_attempt.validate()?;
            ensure!(
                selected_attempt.worker_process_id == backend.to_string(),
                "selected Establish hit another BE"
            );
            let execution = format!(
                "{}:{}:{}",
                selected_attempt.query_id_hi,
                selected_attempt.query_id_lo,
                selected_attempt.attempt_id
            );

            context.handle().begin_be_drain(BACKEND)?;
            let worker_closed = drain.accept(deadline)?;
            let during = backend_info(
                context,
                ready.http_port.context("worker HTTP is not enabled")?,
                "worker-closed",
            )?;
            ensure!(
                during["nodeId"] == initial["nodeId"]
                    && during["nodeVersion"] == initial["nodeVersion"]
                    && during["starting"] == false
                    && during["state"] == "SHUTTING_DOWN",
                "fresh primary connection did not observe the exact BE's successful local drain: {during}"
            );

            let endpoint = context.handle().rpc_be_control_endpoint(BACKEND)?;
            let connector_control = context.handle().rpc_probe_connector(endpoint, mode)?;
            let draining: proto::HeartbeatResponse = raw_unary(
                connector_control,
                HEARTBEAT_PATH,
                &authorization,
                heartbeat_request,
                deadline,
            )?;
            retain_heartbeat(context, "after", &draining)?;
            ensure!(
                draining.descriptor == initial_heartbeat.descriptor,
                "the still-connected Control endpoint changed its exact descriptor"
            );
            ensure!(
                draining.reported_state == proto::WorkerReportedState::Draining as i32,
                "the still-connected exact Control endpoint did not attest the same Worker drain"
            );
            let draining_epoch = draining
                .admission_epoch_capability
                .context("draining heartbeat omitted epoch")?;
            let observed_epoch = AdmissionEpochCapability::try_from_bytes(
                draining_epoch.value.as_slice().try_into()?,
            )?;
            ensure!(
                observed_epoch.issuer() == initial_epoch.issuer()
                    && observed_epoch.stamp() > initial_epoch.stamp(),
                "the draining epoch did not include progress by the original Worker's admission ledger"
            );

            let mut fresh_participation = probe;
            fresh_participation
                .query_execution_id
                .as_mut()
                .and_then(|execution| execution.query_id.as_mut())
                .context("original raw probe omitted query identity")?
                .lo += 1;
            let fresh_acquire = raw_acquire_admission_ticket(fresh_participation, draining_epoch);
            let fresh_id = fresh_acquire
                .envelope
                .as_ref()
                .and_then(|e| e.operation_id.as_ref())
                .context("new Acquire omitted its operation identity")?;
            ensure!(
                initial_receipt.operation_id.as_ref() != Some(fresh_id),
                "drain witness reused an old Acquire"
            );
            let fresh_id = TaskOperationId::try_from_bytes(fresh_id.value.as_slice().try_into()?)?;
            let refused = raw_apply_task_operations_until(
                &connector,
                &authorization,
                vec![fresh_acquire.clone()],
                deadline,
            )?;
            let mut fresh_acquire_redacted = fresh_acquire;
            if let Some(proto::task_operation::Operation::AcquireParticipationAdmissionTicket(
                request,
            )) = &mut fresh_acquire_redacted.operation
            {
                request.admission_epoch_capability = None;
            }
            fs::write(
                context
                    .scenario_root()
                    .join("worker-drain-acquire-after-request.redacted.pb"),
                fresh_acquire_redacted.encode_to_vec(),
            )?;
            fs::write(
                context
                    .scenario_root()
                    .join("worker-drain-acquire-after-response.json"),
                serde_json::to_vec_pretty(&json!({
                    "process_id": backend.to_string(),
                    "operation_id": fresh_id.to_string(),
                    "grpc_status": refused.grpc_status,
                    "grpc_message": refused.grpc_message,
                    "received_protobuf": refused.message.is_some(),
                }))?,
            )?;
            ensure!(
                refused.grpc_status == tonic::Code::Internal as u16 && refused.message.is_none(),
                "a fresh authorized Acquire must reach the original Worker refusal without a new ticket"
            );
            wait_for_worker_log(
                context,
                &format!(
                    "{WORKER_DRAIN_ACQUIRE_REFUSED} process_id={backend} operation_id={fresh_id} cause=scope-closed"
                ),
                "worker-drain-acquire-refusal.log",
            )?;

            // Only the coordinator's own pull can withdraw a draining worker.
            // Keep the worker alive until that independent observation arrives.
            wait_membership(context, "worker-drain-coordinator-observed", |rows| {
                rows.iter().any(|row| {
                    row.state.split('|').any(|status| status == "Draining")
                        && row.last_heartbeat_result.as_deref() == Some("verified")
                        && !row.is_eligible_live()
                        && row.verified_process_id().ok() == Some(backend)
                })
            })?;

            drop(pending_receipt);
            context.handle().clear_query_lifecycle_faults()?;
            let delivery = wait_for_worker_log(
                context,
                &format!(
                    "{WORKER_DRAIN_ESTABLISH_DELIVERY} process_id={backend} execution_id={execution} operation_id="
                ),
                "worker-drain-original-establish-delivery.log",
            )?;
            ensure!(
                delivery.ends_with("outcome=Accepted"),
                "original Establish lost its accepted receipt: {delivery}"
            );
            drop(worker_closed);
            context.handle().wait_be_exit_until(BACKEND, deadline)?;
            context.action(format!(
                "BE pid={} process_id={backend} rejected fresh operation {fresh_id} at its closed Worker scope and joined after delivering the pre-admitted receipt",
                be_launch.pid
            ));

            query_membership(context, "with the original BE offlined", false)?;
            let live = &initial_ids[1..];
            ensure!(
                require_nodes(context, &management, "worker-drain-remaining", live)? == fe,
                "draining one BE changed FE identity"
            );
            context.handle().restart_be_until(BACKEND, deadline)?;
            let replacement = context.handle().worker_process_id(BACKEND)?;
            ensure!(
                replacement != backend,
                "replacement inherited the original process identity"
            );
            let replacement_launches = context.handle().recheck_live_process_launch_identities()?;
            let replacement_ready = replacement_launches[BACKEND + 1]
                .ready
                .as_ref()
                .context("replacement has no role directory evidence")?;
            let replacement_info = backend_info(
                context,
                replacement_ready
                    .http_port
                    .context("worker HTTP is not enabled")?,
                "replacement",
            )?;
            ensure!(
                replacement_info["nodeId"] == initial["nodeId"]
                    && replacement_info["state"] == "ACTIVE"
                    && replacement_info["starting"] == false,
                "new BE process must restart the same installation: {replacement_info}"
            );
            let replacement_ids = [vec![replacement], live.to_vec()].concat();
            ensure!(
                require_nodes(
                    context,
                    &management,
                    "worker-drain-replacement",
                    &replacement_ids
                )? == fe,
                "replacement changed FE identity or failed exact re-verification"
            );

            let terminal = actor
                .result
                .recv_timeout(context.remaining("retire original SQL used for held Establish")?)?;
            match terminal {
                // New Task creation after the original receipt is governed by
                // the closing admission boundary. Its result does not prove
                // delivery of the original Establish.
                Err(StatementFailure::Trino(error)) => context.action(format!(
                    "held statement reached a Trino terminal after releasing Establish: {error:?}"
                )),
                Err(error) => return Err(error.into()),
                Ok(result) => ensure!(
                    super::membership_bigint_rows(&result)? == vec![1, 2, 3, 4, 5, 6],
                    "held statement completed with incorrect rows",
                ),
            }
            let mut cleanup = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            cleanup.execute("DROP TABLE worker_drain.probe.source")?;
            cleanup.execute("DROP SCHEMA worker_drain.probe")?;
            Ok(())
        })();
        let cleared = context.handle().clear_query_lifecycle_faults();
        let primary = actor.finish_after(context, membership_cleanup(primary, cleared));
        let observation = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        membership_cleanup(primary, observation)?;
        context.detached_work("replacement before signal")?;
        let signal = Instant::now();
        context.handle().begin_be_drain(BACKEND)?;
        self.join.wait_for_bounded_stop(
            context,
            Some(BACKEND),
            signal,
            Duration::ZERO,
            Duration::from_secs(30),
        )
    }
}

fn retain_heartbeat(
    context: &ScenarioContext,
    phase: &str,
    response: &proto::HeartbeatResponse,
) -> Result<()> {
    let mut redacted = response.clone();
    redacted.admission_epoch_capability = None;
    fs::write(
        context
            .scenario_root()
            .join(format!("worker-drain-heartbeat-{phase}.redacted.pb")),
        redacted.encode_to_vec(),
    )?;
    Ok(())
}

fn backend_info(context: &ScenarioContext, port: u16, phase: &str) -> Result<Value> {
    let response = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(context.remaining("direct BE info observation")?)
        .build()?
        .get(format!("http://127.0.0.1:{port}/v1/info"))
        .header(reqwest::header::CONNECTION, "close")
        .send()?;
    let status = response.status().as_u16();
    let body = response.bytes()?;
    fs::write(
        context
            .scenario_root()
            .join(format!("worker-drain-{phase}-info.json")),
        &body,
    )?;
    ensure!(status == 200, "direct BE info failed with HTTP {status}");
    Ok(serde_json::from_slice(&body)?)
}

fn wait_for_worker_log(
    context: &mut ScenarioContext,
    prefix: &str,
    artifact: &str,
) -> Result<String> {
    loop {
        if let Some(line) = context
            .handle()
            .be_current_live_log_line(BACKEND, &|line| line.contains(prefix))?
        {
            let line = line.trim_end_matches(['\r', '\n']);
            fs::write(context.scenario_root().join(artifact), format!("{line}\n"))?;
            return Ok(line.to_owned());
        }
        let remaining = context.remaining("wait for exact Worker evidence")?;
        std::thread::sleep(Duration::from_millis(10).min(remaining));
    }
}
