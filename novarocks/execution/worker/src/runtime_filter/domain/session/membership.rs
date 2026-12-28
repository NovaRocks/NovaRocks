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

//! An accepted identity is not a completed union. Only the caller returning
//! the last in-flight part may publish a restrictive domain.
use super::*;
use novarocks_execution::runtime_filter::{
    LogicalVersion, RuntimeFilterMembershipSchema,
    contribution::MembershipContributionEncodingError,
    membership::{MembershipCollector, MembershipLimits},
};
use sha2::{Digest, Sha256};
use std::hash::Hash;

// Design: ADR-0426 (docs/adr/ADR-0426-collect-join-membership-by-task.md)
#[derive(Debug)]
pub(super) struct MembershipUnion<K> {
    accepted: HashMap<K, Result<[u8; 32], RuntimeFilterProducerFailure>>,
    partial: Option<MembershipCollector>,
    merging: usize,
    pub(super) sealed: bool,
}
impl<K> Default for MembershipUnion<K> {
    fn default() -> Self {
        Self {
            accepted: HashMap::new(),
            partial: None,
            merging: 0,
            sealed: false,
        }
    }
}

type Outcome = Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation>;

fn membership_error(error: MembershipContributionEncodingError) -> RuntimeFilterContractViolation {
    let kind = match &error {
        MembershipContributionEncodingError::ContractViolation { kind, .. } => *kind,
        _ => RuntimeFilterContractViolationKind::ContractMismatch,
    };
    RuntimeFilterContractViolation::from_domain(kind, error)
}

impl<K: Eq + Hash> MembershipUnion<K> {
    pub(super) fn remember(
        &mut self,
        key: K,
        digest: Result<[u8; 32], RuntimeFilterProducerFailure>,
    ) -> Result<bool, RuntimeFilterContractViolation> {
        use std::collections::hash_map::Entry;
        match self.accepted.entry(key) {
            Entry::Occupied(known) if *known.get() == digest => Ok(false),
            Entry::Occupied(_) => Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "membership identity changed its terminal result",
            )),
            Entry::Vacant(entry) => {
                entry.insert(digest);
                Ok(true)
            }
        }
    }

    fn accept(
        state: &Mutex<Self>,
        key: K,
        digest: [u8; 32],
        mut members: MembershipCollector,
        required: usize,
        mut merge: impl FnMut(
            &mut MembershipCollector,
            MembershipCollector,
        ) -> Result<(), RuntimeFilterContractViolation>,
        finish: impl FnOnce(MembershipCollector) -> Outcome,
    ) -> Outcome {
        let mut progress = state.lock().unwrap_or_else(|e| e.into_inner());
        if !progress.remember(key, Ok(digest))? {
            return Ok(RuntimeFilterSubmitOutcome::Duplicate);
        }
        loop {
            if progress.sealed {
                return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
            }
            if members.is_all() {
                // All absorbs even an in-flight merge. Drop its previous
                // partial after releasing the lock.
                progress.sealed = true;
                let previous = progress.partial.take();
                drop(progress);
                drop(previous);
                return finish(members);
            }
            if let Some(mut current) = progress.partial.take() {
                progress.merging += 1;
                drop(progress);
                let result = merge(&mut current, members);
                progress = state.lock().unwrap_or_else(|e| e.into_inner());
                progress.merging -= 1;
                if let Err(error) = result {
                    progress.sealed = true;
                    let stale = progress.partial.take();
                    drop(progress);
                    drop(stale);
                    return Err(error);
                }
                members = current;
                continue;
            }
            if progress.accepted.len() == required && progress.merging == 0 {
                progress.sealed = true;
                drop(progress);
                return finish(members);
            }
            progress.partial = Some(members);
            return Ok(RuntimeFilterSubmitOutcome::AwaitingProducers);
        }
    }
}

impl WorkerRuntimeFilterSession {
    fn membership_schema(
        &self,
    ) -> Result<&RuntimeFilterMembershipSchema, RuntimeFilterContractViolation> {
        match self.channel.execution_contract() {
            RuntimeFilterExecutionContract::Membership(schema)
                if self.channel.membership_collection().is_some() =>
            {
                Ok(schema)
            }
            _ => Err(contract_violation(
                RuntimeFilterContractViolationKind::RoleMismatch,
                "a complete membership requires a join build channel",
            )),
        }
    }

    pub(super) fn membership_limits(&self) -> Option<MembershipLimits> {
        let policy = self.channel.membership_collection()?;
        let limits = MembershipLimits::new(
            policy.max_artifact_bytes,
            policy.max_feedback_bytes,
            if policy.remote_aggregator {
                policy.max_result_bytes
            } else {
                0
            },
            |schema, bytes, count, nulls| {
                worker_runtime_filter::materializer::membership_exact_minimum_bytes(
                    schema, bytes, count, nulls,
                )
                .ok()
            },
        )
        .with_feedback_bounds(policy.feedback_bounds);
        Some(if policy.broadcast {
            limits
        } else {
            limits.pre_partitioned()
        })
    }

    fn merge(
        &self,
        current: &mut MembershipCollector,
        next: MembershipCollector,
    ) -> Result<(), RuntimeFilterContractViolation> {
        self.prepare_delivery(|| current.union(next).map_err(membership_error))
    }

    // Failure and delivery compete at the same local Task boundary. Once
    // an absorbing All was handed off, a sibling's Drop must not send a
    // second, contradictory result for that Task.
    pub(super) fn fail_open_task(
        &self,
        binding: RuntimeFilterBindingId,
        task: UniqueId,
        reason: RuntimeFilterProducerFailure,
    ) -> Outcome {
        if self.channel.membership_collection().is_some() {
            let union = self
                .progress()
                .instances
                .get(&task)
                .expect("bound local producer")
                .members
                .clone();
            let mut state = union.lock().unwrap_or_else(|e| e.into_inner());
            if state.sealed {
                return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
            }
            state.sealed = true;
        }
        self.fail(binding, task, reason)
    }

    pub(super) fn finish_partition(
        &self,
        binding: RuntimeFilterBindingId,
        task: UniqueId,
        partition: PartitionId,
        members: MembershipCollector,
    ) -> Outcome {
        let schema = self.membership_schema()?;
        if schema.digest() != members.schema().digest() {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "completed partition does not match its installed membership",
            ));
        }
        let (union, count) = {
            let progress = self.progress();
            let instance = progress
                .instances
                .get(&task)
                .filter(|p| p.contains_partition(partition))
                .ok_or_else(|| {
                    contract_violation(
                        RuntimeFilterContractViolationKind::UnauthorizedBinding,
                        "membership partition was not opened",
                    )
                })?;
            (instance.members.clone(), instance.partition_count as usize)
        };
        self.prepare_delivery(|| {
            let members = members.into_partial_union();
            let digest = members.fingerprint();
            self.check_publication()?;
            MembershipUnion::accept(
                &union,
                partition,
                digest,
                members,
                count,
                |a, b| self.merge(a, b),
                |members| {
                    self.check_publication()?;
                    if self.progress().terminal.is_some() {
                        return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
                    }
                    let policy = self
                        .channel
                        .membership_collection()
                        .expect("join collection");
                    #[cfg(novarocks_dev_controls)]
                    let members = {
                        let sink = self
                            .filter_delivery_sink
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let mut members = members;
                        if let Some(sink) = sink {
                            match sink.before_handoff(
                                self.channel.channel_id(),
                                task,
                                &mut members,
                            )? {
                                MembershipHandoff::Deliver => {}
                                MembershipHandoff::Lose => {
                                    return Ok(
                                        RuntimeFilterSubmitOutcome::CompletedWithoutArtifact,
                                    );
                                }
                                MembershipHandoff::Fail => {
                                    return self.fail(
                                        binding,
                                        task,
                                        RuntimeFilterProducerFailure::UpstreamUnavailable,
                                    );
                                }
                            }
                        }
                        members
                    };
                    if policy.remote_aggregator {
                        let payload = self.prepare_delivery(|| {
                            let bytes = members
                                .into_domain()
                                .encode_task_result(policy.max_result_bytes)
                                .map_err(|e| {
                                    contract_violation(
                                        RuntimeFilterContractViolationKind::ContractMismatch,
                                        e.to_string(),
                                    )
                                })?;
                            Ok(Arc::<[u8]>::from(bytes))
                        })?;
                        let sink = self
                            .filter_delivery_sink
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone()
                            .ok_or_else(|| {
                                contract_violation(
                                    RuntimeFilterContractViolationKind::SessionClosed,
                                    "membership sender is closed",
                                )
                            })?;
                        sink.send_membership(
                            self.channel.channel_id(),
                            binding,
                            task,
                            schema.digest(),
                            payload,
                        )?;
                        return Ok(RuntimeFilterSubmitOutcome::Completed);
                    }
                    // With one Driver this is the very same completed set.
                    let task_digest = if count == 1 {
                        digest
                    } else {
                        members.fingerprint()
                    };
                    self.accept_membership_task(binding, task, task_digest, members)
                },
            )
        })
    }

    pub(crate) fn receive_membership(
        &self,
        binding: RuntimeFilterBindingId,
        task: UniqueId,
        schema_digest: [u8; 32],
        bytes: &[u8],
    ) -> Outcome {
        let schema = self.membership_schema()?;
        let policy = self
            .channel
            .membership_collection()
            .expect("join collection");
        if policy.remote_aggregator || policy.broadcast || schema_digest != schema.digest() {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "unexpected membership result route or contract",
            ));
        }
        self.prepare_delivery(|| {
            let domain = RuntimeFilterFeedbackDomain::decode_task_result(
                bytes,
                schema.data_type(),
                policy.max_result_bytes,
            )
            .map_err(|e| {
                contract_violation(
                    RuntimeFilterContractViolationKind::ContractMismatch,
                    e.to_string(),
                )
            })?;
            let members = MembershipCollector::from_domain(
                schema.clone(),
                self.membership_limits().expect("join collection"),
                domain,
            )
            .map_err(membership_error)?;
            self.check_publication()?;
            self.accept_membership_task(binding, task, Sha256::digest(bytes).into(), members)
        })
    }

    fn accept_membership_task(
        &self,
        binding: RuntimeFilterBindingId,
        task: UniqueId,
        digest: [u8; 32],
        members: MembershipCollector,
    ) -> Outcome {
        let expected = self.producer_install(binding)?.expected_tasks();
        if !expected.contains(&task) {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "unexpected membership task",
            ));
        }
        MembershipUnion::accept(
            &self.membership_tasks,
            task,
            digest,
            members,
            expected.len(),
            |a, b| self.merge(a, b),
            |members| {
                let completed = self.prepare_delivery(|| {
                    let can_materialize = members.can_materialize_exact();
                    let feedback_exact = members.can_publish_exact();
                    let domain = members.into_domain();
                    let policy = self
                        .channel
                        .membership_collection()
                        .expect("join collection");
                    let coordinator = if policy.max_feedback_bytes == 0 {
                        None
                    } else {
                        Some(match &domain {
                            RuntimeFilterFeedbackDomain::Exact(_) if feedback_exact => {
                                domain.clone()
                            }
                            RuntimeFilterFeedbackDomain::Exact(_) if !policy.feedback_bounds => {
                                RuntimeFilterFeedbackDomain::All
                            }
                            RuntimeFilterFeedbackDomain::Exact(values) => {
                                RuntimeFilterFeedbackDomain::project_bounds(
                                    novarocks_execution_types::feedback_domain::enclosing_bounds(
                                        values,
                                    ),
                                    values.contains_null(),
                                    policy.max_feedback_bytes,
                                )
                                .map_err(|e| {
                                    contract_violation(
                                        RuntimeFilterContractViolationKind::ContractMismatch,
                                        e.to_string(),
                                    )
                                })?
                            }
                            other => other.clone(),
                        })
                    };
                    let artifact_over_limit = !can_materialize;
                    let artifact = match domain {
                        RuntimeFilterFeedbackDomain::Exact(values) if can_materialize => {
                            Some(BackendReducedLogicalSnapshot::membership(
                                self.channel.channel_id(),
                                LogicalVersion::FIRST,
                                values,
                            ))
                        }
                        _ => None,
                    };
                    Ok(BoundedMembershipCompletion {
                        artifact,
                        artifact_over_limit,
                        coordinator,
                    })
                })?;
                {
                    let mut progress = self.progress();
                    if progress.terminal.is_some() {
                        return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
                    }
                    progress.terminal = Some(BackendProducerBindingTerminal::Closed);
                }
                self.release_partial_memberships();
                self.publish_completed_membership(completed)
            },
        )
    }
}

impl WorkerRuntimeFilterSession {
    pub(crate) fn close_memberships(&self) {
        if self.channel.membership_collection().is_some() {
            self.progress()
                .terminal
                .get_or_insert(BackendProducerBindingTerminal::Failed);
            self.release_partial_memberships();
        }
    }

    pub(super) fn release_partial_memberships(&self) {
        if self.channel.membership_collection().is_none() {
            return;
        }
        fn discard<K>(state: &Mutex<MembershipUnion<K>>) {
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            state.sealed = true;
            let partial = state.partial.take();
            drop(state);
            drop(partial);
        }
        discard(&self.membership_tasks);
        let instances = self
            .progress()
            .instances
            .values()
            .map(|p| p.members.clone())
            .collect::<Vec<_>>();
        for union in instances {
            discard(&union);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_filter::fixture::WorkerRuntimeFilterFixture;
    use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
    use std::sync::Barrier;

    fn part(key: i64) -> MembershipCollector {
        let RuntimeFilterExecutionContract::Membership(schema) =
            WorkerRuntimeFilterFixture::membership()
                .producer_contract()
                .contract()
                .clone()
        else {
            unreachable!()
        };
        MembershipCollector::from_domain(
            schema,
            MembershipLimits::new(0, 1024, 0, |_, _, _, _| None),
            RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
                MembershipValues::int64([key]),
                false,
            )),
        )
        .unwrap()
    }

    #[test]
    fn last_arrival_cannot_publish_while_another_merge_owns_unique_keys() {
        for (first, second, last) in [(1, 7, 12), (12, 7, 1)] {
            for cancel in [false, true] {
                let state = Mutex::new(MembershipUnion::default());
                let started = Barrier::new(2);
                let release = Barrier::new(2);
                let finished = Mutex::new(Vec::new());
                let submit = |key, block| {
                    let mut once = block;
                    let members = part(key);
                    MembershipUnion::accept(
                        &state,
                        key,
                        members.fingerprint(),
                        members,
                        3,
                        |current, next| {
                            if std::mem::take(&mut once) {
                                started.wait();
                                release.wait();
                            }
                            current.union(next).map_err(membership_error)
                        },
                        |members| {
                            finished.lock().unwrap().push(members.into_domain());
                            Ok(RuntimeFilterSubmitOutcome::Completed)
                        },
                    )
                    .unwrap()
                };
                assert_eq!(
                    submit(first, false),
                    RuntimeFilterSubmitOutcome::AwaitingProducers
                );
                std::thread::scope(|scope| {
                    // Delay just the first merge. If this caller returns to find
                    // another partial, it must also merge that one.
                    let delayed = scope.spawn(|| submit(second, true));
                    started.wait();
                    let duplicate = submit(second, false);
                    let accepted = submit(last, false);
                    let published = !finished.lock().unwrap().is_empty();
                    if cancel {
                        state.lock().unwrap().sealed = true;
                    }
                    release.wait();
                    assert_eq!(duplicate, RuntimeFilterSubmitOutcome::Duplicate);
                    assert_eq!(accepted, RuntimeFilterSubmitOutcome::AwaitingProducers);
                    assert!(!published);
                    delayed.join().unwrap();
                });
                let expected = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
                    MembershipValues::int64([1, 7, 12]),
                    false,
                ));
                assert_eq!(
                    finished.into_inner().unwrap(),
                    if cancel { vec![] } else { vec![expected] }
                );
            }
        }
    }
}
