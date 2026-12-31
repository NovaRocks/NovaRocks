// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Fixed Coordinator launch boundary for client and internal logical execution.
//!
//! Design: ADR-0198 (docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md).

pub(crate) use novarocks_query::logical_execution::*;
#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use {
    novarocks_connector_api::connector::ConnectorRequestContext,
    novarocks_execution_types::QueryExecutionId,
};

#[cfg(test)]
mod initial_reservation_tests {
    use super::*;

    use novarocks_execution_types::{AttemptId, QueryProcessNamespace};
    use novarocks_query::{
        api::{LogicalBackendOpenRequest, LogicalExecutionBackendPort},
        coordination::{LogicalExecutionRowsConfig, LogicalExecutionSupervisorConfig},
    };
    use novarocks_resource_api::stop::StopSource;
    use std::{
        num::NonZeroUsize,
        time::{Duration, Instant},
    };

    #[derive(Debug)]
    struct NoStart;
    impl LogicalExecutionBackendPort for NoStart {
        fn bind_in(
            &self,
            _source: &mut Option<LogicalBackendOpenRequest>,
            _target: &mut Option<novarocks_query::api::LogicalBackendSession>,
        ) -> Result<(), novarocks_query::api::LogicalBackendOpenError> {
            panic!("reserving an identity cannot bind Work")
        }
    }

    fn process() -> (
        crate::query_execution::logical_execution_test_profile::IdentityTestOwner,
        novarocks_query::api::QueryExecutionClient,
    ) {
        crate::query_execution::logical_execution_test_profile::process(
            tokio::runtime::Handle::current(),
            Arc::new(NoStart),
            QueryProcessNamespace::new(0x9b1),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            LogicalExecutionSupervisorConfig::new(
                std::time::Duration::from_secs(5),
                novarocks_execution_types::OperationWaitCaps::DEFAULT,
                std::time::Duration::from_secs(3),
                LogicalExecutionRowsConfig::new(NonZeroUsize::MIN),
            ),
        )
    }

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn original_qa_reservation_transfers_its_same_request_scope_once() {
        let (mut owner, client) = process();
        let original = client.reserve_identity().unwrap();
        let execution = original.execution();
        let initial = InitialComputationReservation::new(original).unwrap();
        let stable = initial.credentials();
        let prepared_context = initial
            .connector_request_context(
                context(),
                #[cfg(novarocks_dev_controls)]
                None,
            )
            .unwrap();
        let marker =
            prepared_context.request_scope_extension_or_insert_with(|| String::from("original"));
        let (original, transferred) = initial.into_start_parts_for_fixture();
        assert_eq!(original.execution(), execution);
        assert!(Arc::ptr_eq(&stable, &transferred));
        let foreign =
            QueryExecutionId::new(execution.query_id(), AttemptId::new(2).unwrap()).unwrap();
        assert!(stable.take_source(foreign).is_err());
        let source = stable.take_source(execution).unwrap();
        assert!(stable.take_source(execution).is_err());
        let context = source.connector_request_context(context()).unwrap();
        let observed = context.request_scope_extension_or_insert_with(|| String::from("foreign"));
        assert!(Arc::ptr_eq(&marker, &observed));
        assert!(Arc::ptr_eq(
            prepared_context.vended_credential_lease_sink().unwrap(),
            context.vended_credential_lease_sink().unwrap(),
        ));
        // Dropping the actual unstarted source closes production rights even
        // though the stable responsibility owner still retains the material.
        drop(source);
        let terminal = stable.terminal_storage_resolver();
        let original_table = terminal.seal_for_terminal().unwrap();
        assert!(Arc::ptr_eq(
            &original_table,
            &terminal.seal_for_terminal().unwrap()
        ));
        assert!(stable.verify_storage(&original_table).is_err());
        assert!(stable.take_source(execution).is_err());
        drop((original, transferred, stable, terminal, original_table));
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn abandoned_original_qa_reservation_retires_before_terminal_custody_drops() {
        let (mut owner, client) = process();
        let initial =
            InitialComputationReservation::new(client.reserve_identity().unwrap()).unwrap();
        let stable = initial.credentials();
        let execution = stable.execution();
        drop(initial);
        assert!(stable.take_source(execution).is_err());
        let terminal = stable.terminal_storage_resolver();
        let original_table = terminal.seal_for_terminal().unwrap();
        stable.seal_for_terminal().unwrap();
        assert!(Arc::ptr_eq(
            &original_table,
            &terminal.seal_for_terminal().unwrap()
        ));
        assert!(stable.verify_storage(&original_table).is_err());
        drop((stable, terminal, original_table));
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test]
    async fn reserved_statistics_start_retains_the_original_collector_through_drain() {
        use crate::query_execution::internal_consumer::test_fixture::{
            internal_statistics_description, offer_original_credentials,
        };
        let (mut owner, client) = process();
        let (description, _) = internal_statistics_description();
        assert_eq!(
            description.effect(),
            novarocks_coordination_types::ExecutionEffect::None
        );
        let initial =
            InitialComputationReservation::new(client.reserve_identity().unwrap()).unwrap();
        // The domain's stable state keeps this original Arc after the initial
        // assembly transfers its token and the seed retains only Weak.
        let stable = initial.credentials();
        let prepared = initial.connector_request_context(context(), None).unwrap();
        let marker =
            prepared.request_scope_extension_or_insert_with(|| String::from("statistics-original"));
        offer_original_credentials(prepared.vended_credential_lease_sink().unwrap().as_ref());
        let (reservation, transferred) = initial.into_start_parts_for_fixture();
        let mut original = OriginalComputationStart::default();
        original.reservation = Some(reservation);
        validate_initial_computation_start(
            &description,
            ComputationDiagnostics::None,
            Some(&transferred),
            original.reservation.as_ref(),
        )
        .unwrap();
        let factory_view = Arc::downgrade(&transferred);
        drop(transferred);
        assert!(Arc::ptr_eq(&factory_view.upgrade().unwrap(), &stable));
        let source = factory_view
            .upgrade()
            .unwrap()
            .take_source(stable.execution())
            .unwrap();
        let request_context = source.connector_request_context(context()).unwrap();
        assert!(Arc::ptr_eq(
            &marker,
            &request_context.request_scope_extension_or_insert_with(|| String::from("foreign")),
        ));
        assert!(Arc::ptr_eq(
            prepared.vended_credential_lease_sink().unwrap(),
            request_context.vended_credential_lease_sink().unwrap(),
        ));
        let leases = source.test_into_credential_leases().unwrap();
        assert!(!leases.leases().is_empty(), "the original vended table");
        let storage = leases.into_storage();
        stable.verify_storage(&storage).unwrap();
        stable.seal_for_terminal().unwrap();
        assert!(Arc::ptr_eq(
            &storage,
            &stable
                .terminal_storage_resolver()
                .seal_for_terminal()
                .unwrap()
        ));
        stable.verify_storage(&storage).unwrap();
        assert!(stable.take_source(stable.execution()).is_err());
        drop((request_context, prepared, original));
        assert!(
            factory_view.upgrade().is_some(),
            "the backend's weak view cannot retire domain custody"
        );
        drop(stable);
        assert!(factory_view.upgrade().is_none());
        drop((storage, marker, factory_view));
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test]
    async fn reserved_start_rejection_preserves_both_inputs_and_original_request_scope() {
        use crate::query_execution::internal_consumer::test_fixture::{
            internal_statistics_description, internal_write_description,
        };
        let (mut owner, client) = process();
        let (statistics, _) = internal_statistics_description();
        let (write, _) = internal_write_description();
        let initial =
            InitialComputationReservation::new(client.reserve_identity().unwrap()).unwrap();
        let prepared = initial.connector_request_context(context(), None).unwrap();
        let marker = prepared.request_scope_extension_or_insert_with(|| String::from("original"));
        let (reservation, credentials) = initial.into_start_parts_for_fixture();
        let execution = reservation.execution();
        let mut original = OriginalComputationStart::default();
        original.reservation = Some(reservation);
        let foreign = client.reserve_identity().unwrap();
        for description in [&statistics, &write] {
            assert!(
                validate_initial_computation_start(
                    description,
                    ComputationDiagnostics::None,
                    Some(&credentials),
                    None
                )
                .is_err()
            );
            assert!(
                validate_initial_computation_start(
                    description,
                    ComputationDiagnostics::None,
                    None,
                    original.reservation.as_ref()
                )
                .is_err()
            );
            assert!(
                validate_initial_computation_start(
                    description,
                    ComputationDiagnostics::None,
                    Some(&credentials),
                    Some(&foreign)
                )
                .is_err()
            );
            assert!(
                validate_initial_computation_start(
                    description,
                    ComputationDiagnostics::Profile,
                    Some(&credentials),
                    original.reservation.as_ref()
                )
                .is_err()
            );
            // The actual launch guard borrowed both original slots. No failure
            // consumed either identity or sealed/changed the collector.
            assert_eq!(
                original.reservation.as_ref().unwrap().execution(),
                execution
            );
            assert_eq!(credentials.execution(), execution);
            validate_initial_computation_start(
                description,
                ComputationDiagnostics::None,
                Some(&credentials),
                original.reservation.as_ref(),
            )
            .unwrap();
        }
        assert!(
            validate_initial_computation_start(&write, ComputationDiagnostics::None, None, None)
                .is_err()
        );
        validate_initial_computation_start(&statistics, ComputationDiagnostics::None, None, None)
            .unwrap();
        let source = credentials
            .take_source(execution)
            .expect("all rejected starts preserve the one original source");
        let request_context = source.connector_request_context(context()).unwrap();
        assert!(Arc::ptr_eq(
            &marker,
            &request_context.request_scope_extension_or_insert_with(|| String::from("foreign"))
        ));
        assert!(Arc::ptr_eq(
            prepared.vended_credential_lease_sink().unwrap(),
            request_context.vended_credential_lease_sink().unwrap()
        ));
        assert!(credentials.take_source(execution).is_err());
        drop(source);
        credentials.seal_for_terminal().unwrap();
        drop((
            request_context,
            prepared,
            original,
            foreign,
            credentials,
            marker,
        ));
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test]
    async fn original_profile_stays_unreserved_and_refuses_reserved_inputs() {
        use crate::query_execution::internal_consumer::test_fixture::internal_profile_description;
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query_admission::AdmissionConfig;
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        control.admission.open();
        let root = control.test_query();
        let (description, _) = internal_profile_description(&root.statement.clone()).await;
        validate_initial_computation_start(
            &description,
            ComputationDiagnostics::Profile,
            None,
            None,
        )
        .unwrap();
        let (mut owner, client) = process();
        let initial =
            InitialComputationReservation::new(client.reserve_identity().unwrap()).unwrap();
        let (reservation, credentials) = initial.into_start_parts_for_fixture();
        let execution = reservation.execution();
        let diagnostics = ComputationDiagnostics::Profile;
        assert!(
            validate_initial_computation_start(
                &description,
                diagnostics,
                Some(&credentials),
                Some(&reservation)
            )
            .is_err()
        );
        assert_eq!(reservation.execution(), execution);
        let source = credentials.take_source(execution).unwrap();
        drop(source);
        credentials.seal_for_terminal().unwrap();
        drop((reservation, credentials, root, control));
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}
