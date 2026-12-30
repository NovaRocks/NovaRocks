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

use super::Effects;
use crate::connector::mutation::{
    ResolvedCatalogMutation, command_error_from_connector, observed_catalog_mutation_result,
    present_drop_namespace_result, reconcile_catalog_mutation_once_async_in,
    schema_not_empty_message,
};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
    ConnectorCatalogMutationRequest, ConnectorCatalogMutationSession, ConnectorControlPlanningPin,
    ConnectorListViewsRequest, ConnectorListingPageSize, ConnectorMetadataCpuPort,
    ConnectorNamespaceRequest, ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId, ConnectorNamespaceIdentity,
};
use novarocks_connector_types::{ConnectorNamespaceOccupancy, DropPolicy};
use novarocks_failure_types::{SharedFailureCause, connector_reason::CatalogDdlFailure};
use novarocks_query::api::{CommandError, CommandErrorKind};
use std::sync::{Arc, Mutex};

pub fn original_request(
    lease: &ConnectorCatalogMutationSession,
    namespace: ConnectorNamespaceIdentity,
    if_exists: bool,
    context: ConnectorRequestContext,
) -> ConnectorCatalogMutationRequest {
    lease.operation_request(
        ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        ConnectorCatalogMutationOperation::DropNamespace {
            cascade: false,
            namespace,
            policy: if if_exists {
                DropPolicy::NoOpIfMissing
            } else {
                DropPolicy::FailIfMissing
            },
        },
        context,
    )
}

pub async fn run(
    pin: ConnectorControlPlanningPin,
    lease: ConnectorCatalogMutationSession,
    original: ConnectorCatalogMutationRequest,
    cpu: Arc<dyn ConnectorMetadataCpuPort>,
    effects: &Mutex<Effects>,
) -> Result<(), CommandError> {
    let ConnectorCatalogMutationOperation::DropNamespace {
        namespace, policy, ..
    } = &original.operation
    else {
        unreachable!("original restrictive DROP namespace request");
    };
    let binding = pin.binding();
    let context = &original.context;
    let exists = binding
        .metadata()
        .namespace_exists_async(ConnectorNamespaceRequest {
            namespace: namespace.clone(),
            context: context.clone(),
        })
        .await
        .map_err(command_error_from_connector)?;
    if !exists {
        return if *policy == DropPolicy::NoOpIfMissing {
            Ok(())
        } else {
            Err(command_error_from_connector(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                "Iceberg namespace does not exist",
            )))
        };
    }
    let metadata = binding.view_metadata().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Unsupported,
            "Catalog cannot inspect physical namespace occupancy",
        )
    })?;
    let occupancy = metadata
        .namespace_occupancy_async(
            ConnectorListViewsRequest {
                namespace: namespace.clone(),
                page_size: ConnectorListingPageSize::DEFAULT,
                context: context.clone(),
            },
            cpu,
        )
        .await
        .map_err(command_error_from_connector)?;
    if occupancy != ConnectorNamespaceOccupancy::Empty {
        return Err(not_empty(&namespace.namespace, occupancy));
    }
    context
        .check_active()
        .map_err(command_error_from_connector)?;
    let receiving = Arc::new(ConnectorCatalogMutationReceiving::new());
    effects.lock().unwrap_or_else(|p| p.into_inner()).current = Some(receiving.clone());
    let call = lease.execute_async_in(original.clone(), &receiving).await;
    let mut result = observed_catalog_mutation_result(&receiving, call);
    if matches!(result, ResolvedCatalogMutation::CommitUnknown { .. }) {
        let reconciliation = Arc::new(ConnectorCatalogMutationReceiving::new());
        effects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .reconciliation = Some(reconciliation.clone());
        result =
            reconcile_catalog_mutation_once_async_in(&lease, &original, result, &reconciliation)
                .await;
    }
    present_drop_namespace_result(&namespace.namespace, result).map(|_| ())
}

fn not_empty(namespace: &str, occupancy: ConnectorNamespaceOccupancy) -> CommandError {
    let mut message = schema_not_empty_message(namespace);
    if occupancy == ConnectorNamespaceOccupancy::PrivateMvStorage {
        message.push_str(". This schema contains hidden materialized view storage. Check system.metadata.materialized_views for result storage references and system.runtime.materialized_view_storage_orphans for orphan candidates.");
    }
    CommandError::from_failure_cause(SharedFailureCause::new(CatalogDdlFailure::SchemaNotEmpty(
        message,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_not_empty_names_diagnostic_tables_only_for_private_storage() {
        for (occupancy, expected) in [
            (
                ConnectorNamespaceOccupancy::PublicRelation,
                "Cannot drop non-empty schema 'sales'",
            ),
            (
                ConnectorNamespaceOccupancy::PrivateMvStorage,
                "Cannot drop non-empty schema 'sales'. This schema contains hidden materialized view storage. Check system.metadata.materialized_views for result storage references and system.runtime.materialized_view_storage_orphans for orphan candidates.",
            ),
        ] {
            let error = not_empty("sales", occupancy);
            let cause = error.failure_cause().unwrap();
            let Some(CatalogDdlFailure::SchemaNotEmpty(message)) =
                cause.downcast_ref::<CatalogDdlFailure>()
            else {
                panic!("expected original schema occupancy failure: {cause:?}");
            };
            assert_eq!(message, expected);
        }
    }
}
