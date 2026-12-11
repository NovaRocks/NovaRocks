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

//! One read-only computation for the original refresh step's older T window.

use std::{
    sync::Arc,
    task::{Context, Poll},
};

use novarocks_query::{
    api::{
        ComputationReadyToken, QueryExecutionError, ReservedExecutionIdentity,
        StatementBackendHealthFailure,
    },
    session_control::GovernedActionContext,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_result_types::DeleteVerificationCounts;
use novarocks_workload_control::WorkScope;

use crate::{
    query::statement_computation::{
        StatementComputation, StatementComputationAssembly, StatementComputationOutput,
        StatementTail,
    },
    query_execution::{
        internal_consumer::{
            decoded::{
                DecodedConsumerRuntime, DeleteVerificationComputationOutput,
                prepare_delete_verification_computation,
            },
            domain_cpu::DomainCpuCustody,
        },
        logical_execution::{
            InitialComputationCredentials, InitialComputationReservation, LogicalExecutionLauncher,
            PreparedLogicalComputation,
        },
        maintenance::io_admission::MetadataIoAdmission,
        mv_assembly::aggregate_prefix::{AggregatePrefixBasis, PreparedAggregatePrefixAssembly},
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::blocking_io::ConnectorBlockingIoSupervisor,
};

pub(crate) struct AggregatePrefixVerification {
    basis: AggregatePrefixBasis,
    counts: DeleteVerificationCounts,
}

impl AggregatePrefixVerification {
    pub(in crate::query::mv_action) fn into_counts_for(
        self,
        current: &AggregatePrefixBasis,
    ) -> Result<DeleteVerificationCounts, QueryServiceError> {
        if &self.basis != current {
            return Err(QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "Aggregate MV prefix verification belongs to a different storage snapshot or window",
            ));
        }
        Ok(self.counts)
    }
}

pub(crate) struct PrefixOutput {
    verification: DeleteVerificationComputationOutput,
    basis: AggregatePrefixBasis,
}

impl StatementComputationOutput for PrefixOutput {
    type Ready = AggregatePrefixVerification;

    fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        self.verification.cpu_custody()
    }

    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError> {
        let counts = self.verification.take_ready_for(
            token,
            &self.basis.result_storage,
            self.basis.result_snapshot,
        )?;
        Ok(AggregatePrefixVerification {
            basis: self.basis.clone(),
            counts,
        })
    }
}

impl StatementComputationAssembly for PreparedAggregatePrefixAssembly {
    type Output = PrefixOutput;

    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    > {
        let (verification, output) = prepare_delete_verification_computation(
            self.description,
            self.template,
            self.options,
            self.basis.result_storage.clone(),
            self.basis.result_snapshot,
            runtime,
        )?;
        let (verification, reserved) =
            verification
                .with_initial_reservation(initial)
                .map_err(|error| {
                    QueryExecutionError::from_execution(error.into_execution_failure_input())
                })?;
        Ok((
            verification,
            reserved,
            PrefixOutput {
                verification: output,
                basis: self.basis,
            },
        ))
    }
}

pub(in crate::query::mv_action) struct AggregatePrefixComputation {
    statement: StatementComputation<PreparedAggregatePrefixAssembly>,
    ready: Option<AggregatePrefixVerification>,
    tail: Option<StatementTail>,
    health: Option<StatementBackendHealthFailure>,
    // Retain the original credential owner and its split coverage through exit.
    credentials: Arc<InitialComputationCredentials>,
}

impl AggregatePrefixComputation {
    pub(in crate::query::mv_action) fn new(
        root: WorkScope,
        initial: InitialComputationReservation,
        launcher: Arc<dyn LogicalExecutionLauncher>,
        assembly: PreparedAggregatePrefixAssembly,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<Self, QueryServiceError> {
        let credentials = initial.credentials();
        credentials.require_split_coverage();
        let mut statement = StatementComputation::new(
            root,
            initial,
            launcher,
            #[cfg(novarocks_dev_controls)]
            observation,
        );
        statement.use_as_auxiliary();
        statement.install_assembly(assembly)?;
        Ok(Self {
            statement,
            ready: None,
            tail: None,
            health: None,
            credentials,
        })
    }

    pub(in crate::query::mv_action) fn poll_verified(
        &mut self,
        runtime: &(ConnectorBlockingIoSupervisor, CoordinatorDataRuntime),
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<AggregatePrefixVerification, QueryServiceError>> {
        if self.health.is_some() {
            return Poll::Pending;
        }
        if self.tail.is_none() {
            if self.ready.is_none() {
                match self.statement.poll_ready(runtime, io, owner, cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(result) => result?,
                }
                self.ready = self.statement.take_ready();
            }
            match self.statement.poll_ready_local_exit(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(health)) => {
                    self.health = Some(health);
                    return Poll::Pending;
                }
                Poll::Ready(Ok(())) => {}
            }
            let tail = self
                .statement
                .release_result_aliases()
                .and_then(|()| self.statement.take_tail());
            match tail {
                Ok(tail) => self.tail = Some(tail),
                Err(health) => {
                    self.health = Some(health);
                    return Poll::Pending;
                }
            }
        }
        let tail = self.tail.as_mut().expect("original verification Tail");
        if let Some(error) = tail.poll_supervision_failure(cx) {
            return Poll::Ready(Err(
                novarocks_query::session_outcome::governed_query_execution_error(error),
            ));
        }
        match tail.poll_exit(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(health)) => {
                self.health = Some(health);
                Poll::Pending
            }
            Poll::Ready(Ok(())) => {
                if !self
                    .credentials
                    .split_coverage()
                    .is_some_and(|coverage| coverage.complete())
                {
                    return Poll::Ready(Err(QueryServiceError::new(
                        QueryServiceErrorKind::Internal,
                        "Aggregate MV prefix verification has incomplete split coverage",
                    )));
                }
                Poll::Ready(self.ready.take().ok_or_else(|| {
                    QueryServiceError::new(
                        QueryServiceErrorKind::Internal,
                        "Aggregate MV prefix verification was already transferred",
                    )
                }))
            }
        }
    }

    pub(in crate::query::mv_action) fn local_health_failure(
        &self,
    ) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| {
                self.tail
                    .as_ref()
                    .and_then(StatementTail::local_health_failure)
            })
            .or_else(|| self.statement.local_health_failure())
    }

    pub(in crate::query::mv_action) fn poll_closed(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if let Some(health) = &self.health {
            return Poll::Ready(Err(health.clone()));
        }
        match self.tail.as_mut() {
            Some(tail) => tail.poll_exit(cx),
            None => self.statement.poll_refused_exit(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_mv::{
        aggregate_refresh::AggregateStateWindow, persistence::identity::DocumentRevision,
    };
    use novarocks_connector_types::ConnectorTableObjectId;
    use novarocks_connector_api::connector::DocumentIdentity;

    #[test]
    fn prefix_receipt_refuses_a_new_result_snapshot_or_state_window() {
        let basis = AggregatePrefixBasis {
            result_storage: ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"result"))
                .unwrap(),
            result_snapshot: 8,
            publication_revision: DocumentRevision::from_canonical_bytes(b"P8"),
            publication_binding: DocumentIdentity::from_bytes([8; 32]),
            state_storage: ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"state"))
                .unwrap(),
            window: AggregateStateWindow { from: 5, to: 6 },
        };
        let counts = DeleteVerificationCounts::try_new(1, 1, 0, 2).unwrap();
        let receipt = || AggregatePrefixVerification {
            basis: basis.clone(),
            counts,
        };
        assert_eq!(receipt().into_counts_for(&basis).unwrap(), counts);
        assert!(
            receipt()
                .into_counts_for(&AggregatePrefixBasis {
                    result_snapshot: 9,
                    ..basis.clone()
                })
                .is_err()
        );
        assert!(
            receipt()
                .into_counts_for(&AggregatePrefixBasis {
                    window: AggregateStateWindow { from: 5, to: 7 },
                    ..basis.clone()
                })
                .is_err()
        );
        assert!(
            receipt()
                .into_counts_for(&AggregatePrefixBasis {
                    publication_revision: DocumentRevision::from_canonical_bytes(b"P9"),
                    ..basis.clone()
                })
                .is_err()
        );
        assert!(
            receipt()
                .into_counts_for(&AggregatePrefixBasis {
                    publication_binding: DocumentIdentity::from_bytes([9; 32]),
                    ..basis.clone()
                })
                .is_err()
        );
    }
}
