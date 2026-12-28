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

//! Credential collection and terminal material for the original attempt.
use crate::preparation::contract::DistributedQueryError;
use crate::preparation::credentials::{
    AttemptCredentialLeaseCollector, AttemptTerminalCredentialResolver, QueryCredentialLeases,
};
use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorRequestScope};
use novarocks_execution_types::QueryExecutionId;
#[cfg(any(test, feature = "test-support"))]
use novarocks_execution_types::{AttemptId, QueryId};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// FE-local identity for one distributed attempt.
///
/// The QA process owner reserves the actual identity; `from_reserved` binds
/// this first-attempt credential custody to that same move-only reservation.
/// Credential collection and terminal material remain Coordinator-owned.
pub struct QueryAttemptReservation {
    credential_collector: Arc<AttemptCredentialLeaseCollector>,
    request_scope: ConnectorRequestScope,
    #[cfg(novarocks_dev_controls)]
    test_nomination:
        std::sync::OnceLock<Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>>,
}

impl QueryAttemptReservation {
    #[cfg(any(test, feature = "test-support"))]
    pub fn retry(
        query_id: QueryId,
        attempt: u32,
    ) -> Result<Self, crate::preparation::contract::DistributedQueryError> {
        Self::for_round(query_id, attempt)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn for_round(
        query_id: QueryId,
        attempt: u32,
    ) -> Result<Self, crate::preparation::contract::DistributedQueryError> {
        let execution_id = QueryExecutionId::new(
            query_id,
            AttemptId::new(u64::from(attempt)).map_err(|error| {
                crate::preparation::contract::DistributedQueryError::new(
                    crate::preparation::contract::DistributedQueryErrorKind::ContractViolation,
                    error.to_string(),
                )
            })?,
        )
        .map_err(|error| {
            crate::preparation::contract::DistributedQueryError::new(
                crate::preparation::contract::DistributedQueryErrorKind::ContractViolation,
                error.to_string(),
            )
        })?;
        Ok(Self::for_execution(execution_id))
    }

    /// Retains the exact initial identity allocated by the QA process owner.
    /// The original move-only token still has to pass QA's issuer check at start.
    pub fn from_reserved(
        reserved: &crate::api::ReservedExecutionIdentity,
    ) -> Result<Self, crate::preparation::contract::DistributedQueryError> {
        let execution_id = reserved.execution();
        if execution_id.attempt_id().get() != 1 {
            return Err(crate::preparation::contract::DistributedQueryError::new(
                crate::preparation::contract::DistributedQueryErrorKind::ContractViolation,
                "initial computation reservation must name the original first attempt",
            ));
        }
        Ok(Self::for_execution(execution_id))
    }

    fn for_execution(execution_id: QueryExecutionId) -> Self {
        Self {
            credential_collector: AttemptCredentialLeaseCollector::new(execution_id),
            request_scope: ConnectorRequestScope::new(),
            #[cfg(novarocks_dev_controls)]
            test_nomination: std::sync::OnceLock::new(),
        }
    }

    pub fn terminal_storage_resolver(&self) -> Arc<AttemptTerminalCredentialResolver> {
        self.credential_collector.terminal_storage_resolver()
    }

    pub fn seal_for_terminal(
        &self,
    ) -> Result<(), crate::preparation::contract::DistributedQueryError> {
        self.credential_collector.seal_for_terminal().map(|_| ())
    }

    pub fn credential_lease_sink(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorVendedCredentialLeaseSink> {
        self.credential_collector.sink()
    }

    pub fn credential_storage_resolver(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorStorageResolver> {
        self.credential_collector.storage_resolver()
    }

    /// Bind one application request context to this exact candidate attempt.
    /// The sidecar is local-only and fresh for every retry, while the lease
    /// collector remains the sole owner of response-local secret material.
    pub fn connector_request_context(
        &self,
        context: ConnectorRequestContext,
        #[cfg(novarocks_dev_controls)] nomination: Option<
            &Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>,
        >,
    ) -> Result<ConnectorRequestContext, String> {
        let context = context
            .with_request_scope(self.request_scope.clone())
            .with_storage_resolver(self.credential_storage_resolver())
            .with_vended_credential_lease_sink(self.credential_lease_sink());
        #[cfg(novarocks_dev_controls)]
        if let Some(nomination) = nomination {
            nomination.validate().map_err(|error| error.to_string())?;
            if let Err(candidate) = self.test_nomination.set(nomination.clone())
                && self.test_nomination.get() != Some(&candidate)
            {
                return Err("attempt reservation already names another statement".into());
            }
            let installed =
                context.request_scope_extension_or_insert_with(|| nomination.as_ref().clone());
            if installed != *nomination {
                return Err("attempt scope has a foreign statement nomination".into());
            }
        }
        Ok(context)
    }

    pub fn has_collected_credential_leases(&self) -> bool {
        self.credential_collector.has_collected_leases()
    }

    /// The initializer borrows its original reservation through the one-shot
    /// drain. The reservation continues to anchor terminal material.
    pub fn drain_credential_leases(
        &self,
    ) -> Result<QueryCredentialLeases, crate::preparation::contract::DistributedQueryError> {
        self.credential_collector.drain_credential_leases()
    }
}

impl Drop for QueryAttemptReservation {
    fn drop(&mut self) {
        // Abandonment closes collection/transfer rights. It does not
        // prove any asynchronous initializer or external operation has exited.
        // An explicit terminal owner observes validation errors before Drop.
        let _ = self.seal_for_terminal();
    }
}

/// Credential material stays under its planning collector until every split
/// source of this exact attempt is open.
pub enum RoundCredentialLeaseSource {
    Fresh {
        collector: Arc<AttemptCredentialLeaseCollector>,
        request_scope: ConnectorRequestScope,
    },
    Reservation {
        reservation: Option<QueryAttemptReservation>,
        observed_collected: Option<Arc<AtomicBool>>,
    },
}

impl RoundCredentialLeaseSource {
    /// A component fixture uses the original one-shot drain implementation.
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    pub fn test_into_credential_leases(
        self,
    ) -> Result<QueryCredentialLeases, DistributedQueryError> {
        let mut source = self;
        source.drain_credential_leases()
    }

    pub fn fresh(execution: QueryExecutionId) -> Self {
        Self::Fresh {
            collector: AttemptCredentialLeaseCollector::new(execution),
            request_scope: ConnectorRequestScope::new(),
        }
    }

    pub fn connector_request_context(
        &self,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorRequestContext, String> {
        match self {
            Self::Fresh {
                collector,
                request_scope,
            } => {
                let context = context
                    .with_request_scope(request_scope.clone())
                    .with_storage_resolver(collector.storage_resolver())
                    .with_vended_credential_lease_sink(collector.sink());
                Ok(context)
            }
            Self::Reservation { reservation, .. } => reservation
                .as_ref()
                .expect("attempt reservation exists before credential sealing")
                .connector_request_context(
                    context,
                    #[cfg(novarocks_dev_controls)]
                    None,
                ),
        }
    }

    fn publish_observed(&self) {
        if let Self::Reservation {
            observed_collected: Some(observed_collected),
            reservation: Some(reservation),
        } = self
            && reservation.has_collected_credential_leases()
        {
            observed_collected.store(true, Ordering::Release);
        }
    }

    pub fn drain_credential_leases(
        &mut self,
    ) -> Result<QueryCredentialLeases, DistributedQueryError> {
        self.publish_observed();
        match self {
            Self::Fresh { collector, .. } => collector.drain_credential_leases(),
            Self::Reservation { reservation, .. } => reservation
                .as_ref()
                .expect("original attempt reservation remains installed")
                .drain_credential_leases(),
        }
    }
}

impl Drop for RoundCredentialLeaseSource {
    fn drop(&mut self) {
        self.publish_observed();
        if let Self::Fresh { collector, .. } = self {
            // A terminal holder may keep the collector alive after this source
            // exits. Close its production rights without claiming actual exit.
            let _ = collector.seal_for_terminal();
        }
        // A still-owned Reservation seals through its own Drop; a consumed
        // Drained collector keeps the same immutable storage table.
    }
}
