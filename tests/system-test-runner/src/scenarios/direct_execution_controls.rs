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

//! Finite direct-RPC identities declared before any role starts.

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::test_sessions::{
    ClusterTestSessionPlan, RoleLaunchReference, RoleSlot,
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_dev_controls::{session::DomainGrant, target_binding::RoleProcessReceipt};
use novarocks_proto::{common, novarocks as proto};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Instant,
};

#[derive(Clone)]
pub(super) struct DeclaredQuery {
    pub query_id: common::UniqueId,
    pub coordinator: CoordinatorProcessId,
}
impl DeclaredQuery {
    fn fresh() -> Self {
        let coordinator = CoordinatorProcessId::try_from_uuid(uuid::Uuid::now_v7())
            .expect("fresh UUIDv7 is a valid CoordinatorProcessId");
        let bytes = coordinator.to_bytes();
        Self {
            query_id: common::UniqueId {
                hi: i64::from_be_bytes(bytes[..8].try_into().expect("identity width")),
                lo: i64::from_be_bytes(bytes[8..].try_into().expect("identity width")),
            },
            coordinator,
        }
    }
    pub fn node_execution(&self, backend: WorkerProcessId) -> proto::NodeExecutionRef {
        proto::NodeExecutionRef {
            query_execution_id: Some(proto::QueryExecutionId {
                query_id: Some(self.query_id),
                attempt_id: 1,
            }),
            coordinator_process_id: Some(proto::CoordinatorProcessId {
                value: self.coordinator.to_bytes().to_vec(),
            }),
            worker_process_id: Some(proto::WorkerProcessId {
                value: backend.to_bytes().to_vec(),
            }),
        }
    }
}
#[derive(Clone)]
pub(super) struct DirectHold {
    pub backend_index: usize,
    pub query_index: usize,
    pub task_id: Option<u32>,
    pub token: String,
    pub trigger_operation: Option<[u8; 16]>,
}
#[derive(Clone)]
pub(super) struct DirectIntent {
    pub queries: Vec<DeclaredQuery>,
    pub holds: Vec<DirectHold>,
    pub deadline: Instant,
    references: BTreeMap<usize, RoleLaunchReference>,
}
#[derive(Default)]
pub(super) struct DirectIntentOwner(Mutex<Option<DirectIntent>>);
impl DirectIntentOwner {
    pub fn freeze(
        &self,
        action: &str,
        query_count: usize,
        targets: &[(usize, usize, Option<u32>)],
        shared_backend_token: bool,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        let targets = targets
            .iter()
            .map(|&(backend, query, task)| (action, backend, query, task))
            .collect::<Vec<_>>();
        self.freeze_actions(
            query_count,
            &targets,
            shared_backend_token,
            cluster_size,
            deadline,
        )
    }
    /// One declared role session can authorize distinct existing actions for
    /// the same frozen query without inventing another query/process owner.
    pub fn freeze_actions(
        &self,
        query_count: usize,
        targets: &[(&str, usize, usize, Option<u32>)],
        shared_backend_token: bool,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        let mut owner = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Direct execution intent owner poisoned"))?;
        ensure!(owner.is_none(), "Direct execution intent already frozen");
        let mut plan = ClusterTestSessionPlan::new(deadline)?;
        let fe = plan.reserve_launch(RoleSlot::Coordinator)?;
        plan.authorize_ordinary_launch(&fe)?;
        let mut references = BTreeMap::new();
        let (queries, holds, mut grants) = direct_grants(
            &plan,
            query_count,
            targets,
            shared_backend_token,
            cluster_size,
        )?;
        for index in 0..cluster_size {
            let reference = plan.reserve_launch(RoleSlot::Backend(index))?;
            if let Some(grants) = grants.remove(&index) {
                plan.authorize_launch(
                    &reference,
                    grants,
                    vec![("novarocks-worker-server".into(), "test-controls".into())],
                )?;
                references.insert(index, reference);
            } else {
                plan.authorize_ordinary_launch(&reference)?;
            }
        }
        plan.validate_selected_intents(cluster_size)?;
        *owner = Some(DirectIntent {
            queries,
            holds,
            deadline,
            references,
        });
        Ok(plan)
    }
    pub(super) fn bind_receivers(
        &self,
        plan: &ClusterTestSessionPlan,
        reference: &RoleLaunchReference,
        count: usize,
        deadline: Instant,
    ) -> Result<Vec<DomainGrant>> {
        let mut owner = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Direct intent owner poisoned"))?;
        ensure!(owner.is_none(), "receiver grants already bound");
        let targets = (0..count)
            .map(|i| ("ingress-receive", 0, i, None))
            .collect::<Vec<_>>();
        let (queries, holds, mut grants) = direct_grants(plan, count, &targets, false, 1)?;
        *owner = Some(DirectIntent {
            queries,
            holds,
            deadline,
            references: BTreeMap::from([(0, reference.clone())]),
        });
        grants.remove(&0).context("missing receiver grants")
    }
    pub fn get(&self) -> Result<DirectIntent> {
        self.0
            .lock()
            .map_err(|_| anyhow::anyhow!("Direct execution intent owner poisoned"))?
            .clone()
            .context("Direct execution intent was not frozen before launch")
    }
}
type DirectGrants = (
    Vec<DeclaredQuery>,
    Vec<DirectHold>,
    BTreeMap<usize, Vec<DomainGrant>>,
);

fn direct_grants(
    plan: &ClusterTestSessionPlan,
    query_count: usize,
    targets: &[(&str, usize, usize, Option<u32>)],
    shared_backend_token: bool,
    cluster_size: usize,
) -> Result<DirectGrants> {
    ensure!(
        !targets.is_empty() && targets.len() <= 64,
        "Direct execution grant count outside finite bound"
    );
    ensure!(
        query_count > 0 && query_count <= 64,
        "Direct execution query count outside finite bound"
    );
    let queries = (0..query_count)
        .map(|_| DeclaredQuery::fresh())
        .collect::<Vec<_>>();
    let mut backend_tokens = BTreeMap::new();
    let mut holds = vec![];
    let mut targets_seen = BTreeSet::new();
    let mut grants: BTreeMap<usize, Vec<DomainGrant>> = BTreeMap::new();
    for (grant_index, &(action, index, query_index, task_id)) in targets.iter().enumerate() {
        ensure!(
            matches!(
                action,
                "ingress-hold"
                    | "ingress-receive"
                    | "preparation-hold"
                    | "prepared-failure-exit-hold"
                    | "unused-create-disposal-hold"
                    | "node-execution-owner-panic-on-domain-advance"
                    | "node-execution-owner-panic-on-release"
                    | "node-execution-work-failure-on-domain-advance"
            ),
            "unsupported Direct execution action"
        );
        ensure!(
            targets_seen.insert((action, index, query_index, task_id)),
            "duplicate Direct execution exact target"
        );
        ensure!(
            index < cluster_size,
            "Direct RPC target backend outside topology"
        );
        let query = queries
            .get(query_index)
            .context("Direct RPC target query outside frozen set")?;
        ensure!(
            task_id.is_some()
                == matches!(
                    action,
                    "preparation-hold"
                        | "prepared-failure-exit-hold"
                        | "unused-create-disposal-hold"
                ),
            "Direct RPC target has wrong Task specificity"
        );
        let token = if shared_backend_token {
            if let Some(token) = backend_tokens.get(&index) {
                String::clone(token)
            } else {
                let token = plan.fresh_domain_secret()?;
                backend_tokens.insert(index, token.clone());
                token
            }
        } else {
            plan.fresh_domain_secret()?
        };
        let mut parameters = json!({"action":action,"token":token,"backend_index":index,
                "query_id_hi":query.query_id.hi,"query_id_lo":query.query_id.lo,"attempt_id":1});
        if let Some(task_id) = task_id {
            parameters["stage_id"] = json!(1);
            parameters["task_id"] = json!(task_id);
        } else {
            parameters["coordinator_process_id"] = json!(query.coordinator.to_string());
        }
        let trigger_operation = (matches!(
            action,
            "node-execution-owner-panic-on-domain-advance"
                | "node-execution-owner-panic-on-release"
                | "node-execution-work-failure-on-domain-advance"
                | "unused-create-disposal-hold"
        ))
        .then(|| {
            novarocks_execution_types::TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid TaskOperationId")
                .to_bytes()
        });
        if let Some(operation) = trigger_operation {
            parameters["trigger_operation"] = json!(operation);
        }
        grants.entry(index).or_default().push(DomainGrant {
            domain: "native".into(),
            grant_id: format!("direct-{grant_index}"),
            parameters,
        });
        holds.push(DirectHold {
            backend_index: index,
            query_index,
            task_id,
            token,
            trigger_operation,
        });
    }

    Ok((queries, holds, grants))
}
impl DirectIntent {
    pub fn verify_worker(&self, index: usize, actual: WorkerProcessId) -> Result<()> {
        ensure!(Instant::now() < self.deadline, "Original deadline expired");
        let reference = self
            .references
            .get(&index)
            .context("backend has no finite RPC grant declaration")?;
        let receipt = RoleProcessReceipt::read_private(&reference.process_receipt)?;
        ensure!(
            receipt.session_id == reference.session_id,
            "Role receipt session mismatch"
        );
        ensure!(
            receipt.worker_process()? == actual,
            "Direct RPC target is not the authenticated declared process"
        );
        Ok(())
    }
    pub fn token(&self, index: usize) -> Result<&str> {
        self.holds
            .iter()
            .find(|hold| hold.backend_index == index)
            .map(|hold| hold.token.as_str())
            .context("backend has no frozen Hold")
    }
}

/// A bounded marker read shares the original absolute clock across every partial read.
pub(super) fn read_marker(
    stream: &mut std::os::unix::net::UnixStream,
    deadline: Instant,
) -> Result<String> {
    use std::io::Read;
    stream.set_nonblocking(true)?;
    let mut bytes = vec![];
    loop {
        ensure!(
            Instant::now() < deadline,
            "Observation marker original deadline expired"
        );
        let mut buffer = [0u8; 512];
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => {
                ensure!(
                    bytes.len() + count <= 4096,
                    "Observation marker exceeds bounded frame"
                );
                bytes.extend_from_slice(&buffer[..count]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::yield_now()
            }
            Err(error) => return Err(error.into()),
        }
    }
    ensure!(
        Instant::now() < deadline,
        "Observation marker original deadline expired"
    );
    stream.set_nonblocking(false)?;
    String::from_utf8(bytes).context("Observation marker is not UTF-8")
}
pub(super) fn release_hold(
    stream: &mut std::os::unix::net::UnixStream,
    deadline: Instant,
) -> Result<()> {
    use std::io::Write;
    ensure!(Instant::now() < deadline, "Hold original deadline expired");
    stream.set_nonblocking(true)?;
    loop {
        ensure!(Instant::now() < deadline, "Hold original deadline expired");
        match stream.write(b"R") {
            Ok(1) => break,
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "Hold release wrote no byte",
                )
                .into());
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::NotConnected
                ) =>
            {
                // The original peer may already have ended its hold. This
                // settles this rendezvous only, not Worker or operation exit.
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::yield_now();
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    ensure!(Instant::now() < deadline, "Hold original deadline expired");
    Ok(())
}

/// Failure cleanup releases by EOF even when the original action clock has elapsed.
pub(super) fn close_hold(stream: &mut std::os::unix::net::UnixStream) {
    use std::io::Write;
    let _ = stream.set_nonblocking(true);
    let _ = stream.write_all(b"R");
    let _ = stream.shutdown(std::net::Shutdown::Both);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn saturation_node_executions_have_distinct_complete_identities() {
        let queries = (0..8).map(|_| DeclaredQuery::fresh()).collect::<Vec<_>>();
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        for (index, query) in queries.iter().enumerate() {
            let node_execution = query.node_execution(backend);
            assert_eq!(
                node_execution
                    .query_execution_id
                    .as_ref()
                    .unwrap()
                    .attempt_id,
                1
            );
            for other in &queries[..index] {
                assert_ne!(query.query_id, other.query_id);
                assert_ne!(query.coordinator, other.coordinator);
                assert_ne!(node_execution, other.node_execution(backend));
            }
        }
    }
    #[test]
    fn expired_marker_rejects_already_buffered_data() {
        use std::io::Write;
        let (mut reader, mut writer) = std::os::unix::net::UnixStream::pair().unwrap();
        writer.write_all(b"NIH1 late\n").unwrap();
        writer.shutdown(std::net::Shutdown::Write).unwrap();
        assert!(read_marker(&mut reader, Instant::now()).is_err());
    }
    #[test]
    fn finite_intent_freezes_once_and_refuses_a_replacement_backend() {
        let owner = DirectIntentOwner::default();
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        let targets = (0..8).map(|query| (0, query, None)).collect::<Vec<_>>();
        let plan = owner
            .freeze("ingress-hold", 8, &targets, false, 3, deadline)
            .unwrap();
        let roles = plan.planned_launch_summaries();
        for role in roles.as_array().unwrap() {
            if role["role"] == "be-0" {
                assert_eq!(role["ordinary"], false);
                assert_eq!(role["grants"].as_array().unwrap().len(), 8);
            } else {
                assert_eq!(role["ordinary"], true);
                assert!(role["grants"].as_array().unwrap().is_empty());
            }
        }
        let intent = owner.get().unwrap();
        assert_eq!(intent.holds.len(), 8);
        assert_eq!(intent.deadline, plan.deadline());
        assert!(
            owner
                .freeze("ingress-hold", 8, &targets, false, 3, deadline)
                .is_err()
        );
        let reference = &intent.references[&0];
        let process = novarocks_cluster_types::testkit::worker_process_id();
        RoleProcessReceipt {
            schema_version: 1,
            session_id: reference.session_id.clone(),
            launch_id: "test-launch".into(),
            role: novarocks_dev_controls::session::SessionRole::Worker,
            process_id: process.to_string(),
        }
        .write_private(&reference.process_receipt)
        .unwrap();
        assert!(intent.verify_worker(0, process).is_ok());
        assert!(
            intent
                .verify_worker(0, novarocks_cluster_types::testkit::worker_process_id())
                .is_err()
        );
    }
    #[test]
    fn duplicate_tasks_are_refused_before_launch() {
        let owner = DirectIntentOwner::default();
        assert!(
            owner
                .freeze(
                    "preparation-hold",
                    1,
                    &[(0, 0, Some(1)), (0, 0, Some(1))],
                    true,
                    3,
                    Instant::now() + std::time::Duration::from_secs(10)
                )
                .is_err()
        );
        assert!(owner.get().is_err());
    }
    #[test]
    fn release_hold_after_peer_close_is_an_idempotent_rendezvous() {
        let (mut stream, peer) = std::os::unix::net::UnixStream::pair().unwrap();
        drop(peer);
        release_hold(
            &mut stream,
            Instant::now() + std::time::Duration::from_secs(5),
        )
        .unwrap();
    }

    #[test]
    fn expired_release_does_not_send_a_new_byte() {
        use std::io::Read;
        let (mut stream, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
        assert!(release_hold(&mut stream, Instant::now()).is_err());
        peer.set_nonblocking(true).unwrap();
        let mut byte = [0_u8; 1];
        assert_eq!(
            peer.read(&mut byte).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        drop(peer);
        assert!(release_hold(&mut stream, Instant::now()).is_err());
    }

    #[test]
    fn release_hold_delivers_the_original_byte_and_joins_the_peer() {
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let (mut stream, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
        let reader = std::thread::spawn(move || read_marker(&mut peer, deadline));
        let released = release_hold(&mut stream, deadline);
        drop(stream);
        let received = reader.join();
        released.unwrap();
        assert_eq!(received.unwrap().unwrap(), "R");
    }

    #[test]
    fn release_hold_obeys_real_queue_backpressure_and_joins() {
        use std::io::{Read, Write};
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let (mut stream, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
        stream.set_nonblocking(true).unwrap();
        let mut queued = 0;
        // Fill the actual kernel queue down to the one-byte release size.
        // No capacity number or synthetic WouldBlock result substitutes for it.
        for bytes in [&[0xa5_u8; 4096][..], &[0xa5_u8; 1][..]] {
            loop {
                assert!(
                    Instant::now() < deadline,
                    "original queue-fill deadline expired"
                );
                match stream.write(bytes) {
                    Ok(0) => panic!("original queue fill wrote no byte"),
                    Ok(count) => queued += count,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(error) => panic!("original queue fill failed: {error}"),
                }
            }
        }
        assert!(queued > 0);
        peer.set_nonblocking(true).unwrap();
        let writer = std::thread::spawn(move || release_hold(&mut stream, deadline));
        let drained = (|| -> Result<()> {
            let mut received = 0;
            let mut bytes = [0_u8; 4096];
            while received < queued + 1 {
                ensure!(
                    Instant::now() < deadline,
                    "original release drain deadline expired"
                );
                match peer.read(&mut bytes) {
                    Ok(0) => anyhow::bail!("original release peer exited before R"),
                    Ok(count) => {
                        for &byte in &bytes[..count] {
                            ensure!(received <= queued, "unexpected extra release byte");
                            ensure!(
                                byte == if received == queued { b'R' } else { 0xa5 },
                                "original queued bytes or release byte changed"
                            );
                            received += 1;
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::yield_now();
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(())
        })();
        // Even a failed drain closes only our original peer and joins its
        // writer; an assertion cannot detach a live component thread.
        drop(peer);
        let released = writer.join();
        drained.unwrap();
        released.unwrap().unwrap();
    }
}
