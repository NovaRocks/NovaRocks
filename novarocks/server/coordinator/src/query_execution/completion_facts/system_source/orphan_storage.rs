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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::{MvStorageOrphanFacts, observe_public_view, work_error};
use crate::mv::domain::iceberg_guard::inventory::{
    PublicMvViewCursor, RawMvTableCursor, StorageRole, current_binding_references_state,
    qualified_private_role,
};
use crate::system_tables::{ListingAccess, PinnedCatalogListing};
use novarocks_catalog_types::naming::normalize_identifier;
use novarocks_query::system_tables::SystemTableError;
use novarocks_workload_control::{ResultPayloadBytes, ResultWindowAlias};

use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext, KeyedDocumentReadError,
    is_aggregate_state_table_name, is_mv_storage_table_name,
};
use novarocks_connector_types::ConnectorObjectKind;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorTableIdentity, ConnectorTableObjectId,
};

struct Obs {
    identity: ConnectorTableIdentity,
    object: ConnectorTableObjectId,
    role: StorageRole,
}

fn display_candidate_rows(
    local_view_targets: &HashSet<Arc<str>>,
    observations: &[Obs],
    observed_all_private: bool,
    context: &ConnectorRequestContext,
) -> Result<Vec<MvStorageOrphanFacts>, ConnectorError> {
    let mut owners = HashMap::new();
    for (item, storage) in observations.iter().enumerate() {
        context.check_active()?;
        if matches!(storage.role, StorageRole::Result { .. })
            && owners.insert(&storage.object, item).is_some()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "A private MV storage UUID is registered twice in the namespace",
            ));
        }
    }
    let object_uuid = |object: &ConnectorTableObjectId| -> Result<String, ConnectorError> {
        let value = std::str::from_utf8(object.as_bytes()).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Invalid private Iceberg MV storage UUID",
            )
        })?;
        Ok(value.to_owned())
    };
    let could_be_referenced = |name: &str| {
        local_view_targets.contains(name)
            || normalize_identifier(name)
                .is_ok_and(|name| local_view_targets.contains(name.as_str()))
    };
    let mut candidates = Vec::new();
    for observed in observations {
        context.check_active()?;
        if could_be_referenced(&observed.identity.table) {
            continue;
        }
        let (kind, reason, owner_uuid, owner_table) = match &observed.role {
            StorageRole::Result { .. } => ("RESULT", "NO_LOCAL_VIEW_REFERENCE", None, None),
            StorageRole::State { owner } => {
                let storage = owners.get(owner).map(|&item| &observations[item]);
                let reason = match storage {
                    None if observed_all_private => "OWNER_STORAGE_NOT_OBSERVED",
                    None => continue,
                    Some(storage) if !could_be_referenced(&storage.identity.table) => {
                        "OWNER_STORAGE_HAS_NO_LOCAL_VIEW_REFERENCE"
                    }
                    Some(storage) => {
                        let StorageRole::Result { bound_state } = &storage.role else {
                            unreachable!()
                        };
                        if bound_state.as_ref().is_some_and(|bound| {
                            current_binding_references_state(bound, &observed.object)
                        }) {
                            continue;
                        }
                        "OWNER_CURRENT_ROOT_REFERENCES_DIFFERENT_STATE"
                    }
                };
                (
                    "AGGREGATE_STATE",
                    reason,
                    Some(object_uuid(owner)?),
                    storage.map(|storage| storage.identity.table.clone()),
                )
            }
        };
        candidates.push(MvStorageOrphanFacts {
            catalog: observed.identity.catalog_name.as_str().into(),
            schema: observed.identity.namespace.clone(),
            table: observed.identity.table.clone(),
            storage_kind: kind,
            object_uuid: object_uuid(&observed.object)?,
            owner_storage_uuid: owner_uuid,
            owner_storage_table: owner_table,
            reason,
        });
    }
    Ok(candidates)
}

pub(super) struct NamespaceCandidates {
    rows: std::vec::IntoIter<MvStorageOrphanFacts>,
    _retained: Vec<ResultPayloadBytes>,
}

impl NamespaceCandidates {
    pub(super) fn next(&mut self) -> Option<MvStorageOrphanFacts> {
        self.rows.next()
    }
}

fn is_unobservable(kind: ConnectorErrorKind) -> bool {
    matches!(
        kind,
        ConnectorErrorKind::PermissionDenied
            | ConnectorErrorKind::NotFound
            | ConnectorErrorKind::Unsupported
            | ConnectorErrorKind::CorruptData
    )
}

async fn visible_candidates(
    policy: &ListingAccess<'_>,
    mut rows: Vec<MvStorageOrphanFacts>,
) -> Result<Vec<MvStorageOrphanFacts>, SystemTableError> {
    if let Some(first) = rows.first() {
        let names = rows.iter().map(|row| row.table.to_string()).collect();
        let visible = policy.tables(&first.catalog, &first.schema, names).await?;
        rows.retain(|row| visible.contains(row.table.as_ref()));
    }
    Ok(rows)
}

pub(super) async fn namespace_candidates(
    policy: &ListingAccess<'_>,
    listing: &PinnedCatalogListing,
    namespace: &str,
    context: &ConnectorRequestContext,
    window: &ResultWindowAlias,
) -> Result<NamespaceCandidates, SystemTableError> {
    let empty = || NamespaceCandidates {
        rows: Vec::new().into_iter(),
        _retained: Vec::new(),
    };
    let pin = listing.pin();
    let mut public = PublicMvViewCursor::new(
        namespace,
        novarocks_connector_api::connector::ConnectorListingMode::Page(None),
    );
    let mut targets = HashSet::new();
    let mut target_charges = Vec::new();
    loop {
        let name = match public.next(pin, context).await {
            Ok(Some(name)) => name,
            Ok(None) => break,
            Err(error) if is_unobservable(error.kind()) => {
                return Ok(empty());
            }
            Err(error) => return Err(error.into()),
        };
        let view = match observe_public_view(pin, name, context.clone(), None).await {
            Ok(Some(view)) if view.version_timestamp_ms.is_some() => view,
            Ok(_) => return Ok(empty()),
            Err(error) if is_unobservable(error.kind()) => return Ok(empty()),
            Err(error) => return Err(error.into()),
        };
        if let ConnectorObjectKind::MaterializedView { storage_table } = view.kind
            && let [schema] = storage_table.namespace.as_ref()
            && (schema.as_ref() == namespace
                || normalize_identifier(schema).is_ok_and(|name| name == namespace))
        {
            // An unresolved explicit storage catalog is also sufficient to
            // suppress a local candidate for the same possible target.
            let bytes = storage_table.name.len() + std::mem::size_of::<Arc<str>>();
            target_charges.push(
                window
                    .track_payload_bytes(bytes as u64)
                    .map_err(work_error)?,
            );
            let name = normalize_identifier(&storage_table.name)
                .map(Arc::from)
                .unwrap_or(storage_table.name);
            targets.insert(name);
        }
    }

    let lease = pin.derive_document_storage_lease()?;
    let mut tables = RawMvTableCursor::new(
        pin,
        namespace,
        novarocks_connector_api::connector::ConnectorListingMode::Page(None),
    );
    let mut observations = Vec::new();
    let mut retained = Vec::new();
    let mut observed_all_private = true;
    loop {
        context.check_active()?;
        let table = match tables.next(pin, context).await {
            Ok(Some(table)) => table,
            Ok(None) => break,
            Err(error) if is_unobservable(error.kind()) => return Ok(empty()),
            Err(error) => return Err(error.into()),
        };
        if !is_mv_storage_table_name(&table.table) && !is_aggregate_state_table_name(&table.table) {
            continue;
        }
        let current = match lease
            .observe_keyed_document_definition(table.clone(), context.clone())
            .await
        {
            Ok(current) => current.view,
            Err(KeyedDocumentReadError::LegacyFormat { .. }) => {
                observed_all_private = false;
                continue;
            }
            Err(KeyedDocumentReadError::Invalid(error)) if is_unobservable(error.kind()) => {
                observed_all_private = false;
                continue;
            }
            Err(KeyedDocumentReadError::Invalid(error)) => return Err(error.into()),
        };
        let role = match qualified_private_role(&current) {
            Ok(Some(role)) => role,
            Ok(None) => continue,
            Err(error) if is_unobservable(error.kind()) => {
                observed_all_private = false;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        // The compact observation and its eventual SQL row coexist only for
        // this namespace under the statement's original result capacity.
        let bytes = (std::mem::size_of::<Obs>() + std::mem::size_of::<MvStorageOrphanFacts>())
            .saturating_add(table.table.len())
            .saturating_add(table.namespace.len())
            .saturating_add(current.object_id.as_bytes().len().saturating_mul(3));
        retained.push(
            window
                .track_payload_bytes(bytes as u64)
                .map_err(work_error)?,
        );
        observations.push(Obs {
            identity: table,
            object: current.object_id,
            role,
        });
    }
    let rows = display_candidate_rows(&targets, &observations, observed_all_private, context)?;
    Ok(NamespaceCandidates {
        rows: visible_candidates(policy, rows).await?.into_iter(),
        _retained: retained,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_api::connector::DocumentIdentity;
    use novarocks_connector_types::CatalogName;
    use novarocks_mv::persistence::{
        aggregate_state::{AggregateStateBinding, AggregateStateLayoutReference},
        identity::DocumentRevision,
    };
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};
    use uuid::Uuid;

    fn observed(name: &str, uuid: Uuid, role: StorageRole) -> Obs {
        Obs {
            identity: ConnectorTableIdentity {
                catalog_name: CatalogName::try_from_canonical("ice").unwrap(),
                namespace: "db".into(),
                table: name.into(),
            },
            object: object_id(uuid),
            role,
        }
    }

    fn object_id(uuid: Uuid) -> ConnectorTableObjectId {
        ConnectorTableObjectId::try_new(uuid.to_string().into_bytes().into()).unwrap()
    }

    #[tokio::test]
    async fn orphan_candidates_distinguish_local_view_absence_and_a_moved_current_root() {
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(10),
            StopSource::new().view(),
            65536,
            262144,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let active_owner = Uuid::from_u128(1);
        let local_orphan_owner = Uuid::from_u128(2);
        let active_state = Uuid::from_u128(3);
        let roles = [
            observed(
                "storage_active",
                active_owner,
                StorageRole::Result {
                    bound_state: Some(AggregateStateBinding {
                        table_name: "state_active".into(),
                        table_uuid: active_state,
                        storage_uuid: active_owner,
                        layout: AggregateStateLayoutReference {
                            revision: DocumentIdentity::from_bytes([7; 32]),
                            digest: DocumentRevision::try_from_bytes(&[8; 32]).unwrap(),
                        },
                    }),
                },
            ),
            observed(
                "storage_local_orphan",
                local_orphan_owner,
                StorageRole::Result { bound_state: None },
            ),
            observed(
                "state_active",
                active_state,
                StorageRole::State {
                    owner: object_id(active_owner),
                },
            ),
            observed(
                "state_retired",
                Uuid::from_u128(4),
                StorageRole::State {
                    owner: object_id(active_owner),
                },
            ),
            observed(
                "state_orphan_owner",
                Uuid::from_u128(5),
                StorageRole::State {
                    owner: object_id(local_orphan_owner),
                },
            ),
            observed(
                "state_missing_owner",
                Uuid::from_u128(6),
                StorageRole::State {
                    owner: object_id(Uuid::from_u128(7)),
                },
            ),
        ];
        let referenced = HashSet::from([Arc::from("storage_active")]);
        let rows = display_candidate_rows(&referenced, &roles, true, &context).unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (row.table.as_ref(), row.reason))
                .collect::<Vec<_>>(),
            [
                ("storage_local_orphan", "NO_LOCAL_VIEW_REFERENCE"),
                (
                    "state_retired",
                    "OWNER_CURRENT_ROOT_REFERENCES_DIFFERENT_STATE"
                ),
                (
                    "state_orphan_owner",
                    "OWNER_STORAGE_HAS_NO_LOCAL_VIEW_REFERENCE"
                ),
                ("state_missing_owner", "OWNER_STORAGE_NOT_OBSERVED"),
            ]
        );
        assert_eq!(
            rows[1].owner_storage_table.as_deref(),
            Some("storage_active")
        );
        let policy = Arc::new(novarocks_access_control_testkit::TestPolicy::default());
        let access = novarocks_access_control::StatementAccess {
            subject: novarocks_access_control::AccessSubject::new("reader", vec![]).unwrap(),
            policy: policy.clone(),
        };
        let table = |name| novarocks_access_control::TableName::new("db", name);
        for hidden in [
            "storage_active",
            "storage_local_orphan",
            "state_missing_owner",
        ] {
            policy.hide_table("ice", table(hidden));
        }
        let visible = visible_candidates(&ListingAccess::new(&access, &context), rows)
            .await
            .unwrap();
        assert_eq!(visible.len(), 2);
        assert_eq!(visible[0].table.as_ref(), "state_retired");
        assert_eq!(
            visible[0].owner_storage_table.as_deref(),
            Some("storage_active")
        );
        assert_eq!(
            visible[1].owner_storage_table.as_deref(),
            Some("storage_local_orphan")
        );
        assert_eq!(
            visible[1].owner_storage_uuid,
            Some(local_orphan_owner.to_string())
        );
        // Neither the active result nor its current state ever entered the candidate set.
        assert_eq!(
            policy.calls(),
            [(
                access.subject,
                novarocks_access_control_testkit::Call::Tables(
                    "ice".into(),
                    [
                        "storage_local_orphan",
                        "state_retired",
                        "state_orphan_owner",
                        "state_missing_owner"
                    ]
                    .map(table)
                    .into()
                )
            )]
        );
        let partial = display_candidate_rows(&referenced, &roles, false, &context).unwrap();
        assert!(
            partial
                .iter()
                .all(|row| row.table.as_ref() != "state_missing_owner")
        );
    }
}
