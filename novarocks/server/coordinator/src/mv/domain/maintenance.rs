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

//! Ownership for an already authorized materialized-view procedure.
//! No source queries, definition expansion, or publication history are needed.

use super::iceberg_guard::inventory::{
    StorageRole, qualified_private_role, qualified_result_binding,
};
use crate::catalog_application::query_catalog::relation::{
    NamedViewStorage, observe_public_view, observe_storage_ownership,
};
use crate::connector::{
    context_for_planning_pin_typed, schema_creation::load_coordinator_table_async,
};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMvMaintenanceTarget, ConnectorMvPeer,
    ConnectorMvStorageRole, ConnectorMvStorageScope, ConnectorOperationControl,
    ConnectorRequestContext, ConnectorTableRequest, ConnectorTableResolution, KeyedDocumentView,
};
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorError, ConnectorErrorKind, ConnectorObjectKind,
    ConnectorStorageLocation, ConnectorTableIdentity, ConnectorTableObjectBindingFailure,
    ConnectorTableObjectId, ConnectorViewIdentity,
};
use novarocks_mv::{
    activity::{MvActivityPermit, MvActivityRegistration},
    persistence::{aggregate_state::AggregateStateBinding, documents::MvDocumentError},
};
use novarocks_query::sql::table_procedure::TableProcedureKind;

type Result<T> = std::result::Result<T, MvDocumentError>;

/// Only the ownership resolver can construct a private maintenance target.
#[derive(Clone, Debug)]
pub(crate) struct OwnedTarget {
    table: ConnectorTableIdentity,
    constraint: ConnectorMvMaintenanceTarget,
    observed_snapshot: Option<i64>,
}

impl OwnedTarget {
    fn observed(documents: &KeyedDocumentView, role: ConnectorMvStorageRole) -> Self {
        Self {
            table: documents.table.clone(),
            observed_snapshot: documents.current_snapshot,
            constraint: ConnectorMvMaintenanceTarget {
                role,
                object: documents.object_id.clone(),
            },
        }
    }

    pub(crate) fn observed_snapshot(&self) -> Option<i64> {
        self.observed_snapshot
    }

    fn same_object(&self, other: &Self) -> bool {
        self.table == other.table && self.constraint == other.constraint
    }

    pub(crate) fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }

    pub(crate) fn object(&self) -> &ConnectorTableObjectId {
        &self.constraint.object
    }

    pub(crate) fn role(&self) -> ConnectorMvStorageRole {
        self.constraint.role
    }

    pub(crate) fn constraint(&self) -> ConnectorMvMaintenanceTarget {
        self.constraint.clone()
    }

    fn peer(&self) -> ConnectorMvPeer {
        ConnectorMvPeer {
            table: self.table.clone(),
            object: self.object().clone(),
        }
    }
}

/// The original statement keeps both the catalog generation and the activity
/// permit through the final child exit, including cleanup after a partial result.
#[derive(Clone)]
pub(crate) struct OwnedStorage {
    planning: ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    activity: MvActivityPermit,
    public: ConnectorViewIdentity,
    procedure: TableProcedureKind,
    original: Ownership,
}

impl OwnedStorage {
    pub(crate) async fn resolve(
        planning: ConnectorControlPlanningPin,
        public: ConnectorCurrentView,
        context: ConnectorRequestContext,
        procedure: TableProcedureKind,
        activity: MvActivityPermit,
    ) -> Result<Self> {
        let (original, _) = observe(
            &planning,
            &public,
            context.clone(),
            procedure,
            &activity.registration(),
        )
        .await?;
        Ok(Self {
            planning,
            context,
            activity,
            public: public.identity,
            procedure,
            original,
        })
    }

    pub(crate) fn public_name(&self) -> &ConnectorViewIdentity {
        &self.public
    }

    pub(crate) fn targets(&self) -> &[OwnedTarget] {
        &self.original.targets
    }

    /// Reuse the original pin on every retry. The latest paths must be used
    /// for cleanup, even after a same-UUID change to the view's metadata.
    pub(crate) async fn recheck(
        &self,
        target: &OwnedTarget,
    ) -> Result<(Option<ConnectorMvStorageScope>, Option<i64>)> {
        let public = maintenance_view(&self.planning, &self.public, self.context.clone()).await?;
        let (current, location) = observe(
            &self.planning,
            &public,
            self.context.clone(),
            self.procedure,
            &self.activity.registration(),
        )
        .await?;
        self.original.verify(&current, target)?;
        let snapshot = current
            .targets
            .iter()
            .find(|t| t.same_object(target))
            .expect("verified MV target")
            .observed_snapshot();
        Ok((
            location.map(|view_metadata| ConnectorMvStorageScope {
                view_metadata,
                peer: current
                    .targets
                    .iter()
                    .find(|other| !other.same_object(target))
                    .map(OwnedTarget::peer),
            }),
            snapshot,
        ))
    }
}

/// Equality deliberately excludes version IDs, snapshots, and document
/// revisions. A refresh of the same set of objects does not replace them.
#[derive(Clone, Debug)]
struct Ownership {
    public_uuid: [u8; 16],
    targets: Vec<OwnedTarget>,
}

impl Ownership {
    fn select(
        public_uuid: [u8; 16],
        result: OwnedTarget,
        state: Option<OwnedTarget>,
        state_active: bool,
        procedure: TableProcedureKind,
    ) -> Result<Self> {
        let include_state = match procedure {
            TableProcedureKind::Optimize | TableProcedureKind::OptimizeManifests => state_active,
            TableProcedureKind::ExpireSnapshots | TableProcedureKind::RemoveOrphanFiles => true,
            _ => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Table procedure cannot maintain materialized view storage",
                )
                .into());
            }
        };
        let mut targets = vec![result];
        if include_state {
            targets.extend(state);
        }
        Ok(Self {
            public_uuid,
            targets,
        })
    }

    fn verify(&self, current: &Self, target: &OwnedTarget) -> Result<()> {
        if self.public_uuid != current.public_uuid
            || self.targets.len() != current.targets.len()
            || !self
                .targets
                .iter()
                .zip(&current.targets)
                .all(|(original, observed)| original.same_object(observed))
            || !self
                .targets
                .iter()
                .any(|original| original.same_object(target))
        {
            return Err(replaced(
                "Materialized view storage ownership changed during maintenance",
            ));
        }
        Ok(())
    }
}

pub(crate) async fn maintenance_view(
    planning: &ConnectorControlPlanningPin,
    public: &ConnectorViewIdentity,
    context: ConnectorRequestContext,
) -> Result<ConnectorCurrentView> {
    let public = observe_public_view(planning, public.clone(), context, None)
        .await?
        .filter(|view| matches!(view.kind, ConnectorObjectKind::MaterializedView { .. }))
        .ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::NotFound,
                format!(
                    "Materialized view '{}.{}.{}' does not exist",
                    public.catalog_name.as_str(),
                    public.namespace,
                    public.view
                ),
            )
        })?;
    Ok(public)
}

async fn observe(
    planning: &ConnectorControlPlanningPin,
    public: &ConnectorCurrentView,
    context: ConnectorRequestContext,
    procedure: TableProcedureKind,
    activity: &MvActivityRegistration,
) -> Result<(Ownership, Option<ConnectorStorageLocation>)> {
    let location = (procedure == TableProcedureKind::RemoveOrphanFiles)
        .then(|| view_location(public))
        .transpose()?;
    let NamedViewStorage::Managed { documents, .. } =
        observe_storage_ownership(planning, public, context.clone()).await?
    else {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Materialized view maintenance requires managed NovaRocks storage",
        )
        .into());
    };
    let (result, state) = owned_tables(planning, public, &documents, context, activity).await?;
    // The current binding format only represents active state. A suspended
    // state remains owned and participates in both cleanup procedures.
    let state_active = state.is_some();
    let ownership = Ownership::select(public.version.uuid, result, state, state_active, procedure)?;
    Ok((ownership, location))
}

/// ALTER already holds the original S observation. Use that observation for
/// both the direct mutation precondition and the other objects' identities.
pub(crate) async fn storage_scope(
    planning: &ConnectorControlPlanningPin,
    public: &ConnectorCurrentView,
    result: &KeyedDocumentView,
    context: ConnectorRequestContext,
    activity: &MvActivityRegistration,
) -> Result<ConnectorMvStorageScope> {
    let view_metadata = view_location(public)?;
    let (_, state) = owned_tables(planning, public, result, context, activity).await?;
    Ok(ConnectorMvStorageScope {
        view_metadata,
        peer: state.as_ref().map(OwnedTarget::peer),
    })
}

fn view_location(public: &ConnectorCurrentView) -> Result<ConnectorStorageLocation> {
    public
        .metadata_location
        .clone()
        .ok_or_else(|| match &public.metadata {
            Err(error) => error.clone().into(),
            Ok(_) => {
                MvDocumentError::Contract("Materialized view metadata location is missing".into())
            }
        })
}

async fn owned_tables(
    planning: &ConnectorControlPlanningPin,
    public: &ConnectorCurrentView,
    result: &KeyedDocumentView,
    context: ConnectorRequestContext,
    activity: &MvActivityRegistration,
) -> Result<(OwnedTarget, Option<OwnedTarget>)> {
    let context = context_for_planning_pin_typed(planning, context)?;
    context.original_operation_control().check_active()?;
    activity.protect(&result.table, &result.object_id);
    let binding = result_binding(public, result)?;
    let result = OwnedTarget::observed(result, ConnectorMvStorageRole::Result);
    let Some(binding) = binding else {
        return Ok((result, None));
    };
    let metadata = load_coordinator_table_async(
        planning.binding().metadata().as_ref(),
        ConnectorTableRequest {
            table: binding.state_table(result.table()),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        },
    )
    .await?;
    context.original_operation_control().check_active()?;
    let state = planning
        .derive_document_storage_lease()?
        .project_keyed_documents_from_observed(&metadata, context)?;
    activity.protect(&state.table, &state.object_id);
    let state = verify_state(&result, &binding, &state)?;
    Ok((result, Some(state)))
}

fn result_binding(
    public: &ConnectorCurrentView,
    result: &KeyedDocumentView,
) -> Result<Option<AggregateStateBinding>> {
    let binding = qualified_result_binding(result)?;
    if binding.view.and_then(|view| view.view_uuid) != Some(public.version.uuid) {
        return Err(replaced(
            "MV storage binding does not identify this public view UUID",
        ));
    }
    Ok(binding.aggregate_state)
}

fn verify_state(
    result: &OwnedTarget,
    binding: &AggregateStateBinding,
    state: &KeyedDocumentView,
) -> Result<OwnedTarget> {
    if let Some(StorageRole::State { owner }) = qualified_private_role(state)?
        && &owner == result.object()
        && binding.matches_state_table(result.table(), &state.table, &state.object_id, &owner)
    {
        return Ok(OwnedTarget::observed(
            state,
            ConnectorMvStorageRole::AggregateState,
        ));
    }
    Err(replaced(
        "MV aggregate state no longer matches its bound table and result owner",
    ))
}

fn replaced(message: &'static str) -> MvDocumentError {
    ConnectorError::table_object_binding(ConnectorTableObjectBindingFailure::Replaced, message)
        .into()
}

#[cfg(test)]
mod tests;
