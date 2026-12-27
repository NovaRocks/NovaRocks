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

use super::*;
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorObservedSlot, MV_RESULT_DOCUMENT_OWNER, aggregate_state_create_documents,
    aggregate_state_table_name, mv_storage_table_name,
};
use novarocks_connector_types::ConnectorMutationOperationId;
use novarocks_mv::persistence::{
    aggregate_state::{
        AggregateStateHash, AggregateStateLayout, AggregateStateLayoutReference,
        AggregateStateRelation, build_aggregate_state_layout_version,
    },
    identity::ObjectIdentity,
    keyed_documents::{build_view_keyed_versions, decode_view_keyed_versions, keyed_view_fixture},
};
use uuid::Uuid;

fn object(uuid: Uuid) -> ConnectorTableObjectId {
    ConnectorTableObjectId::try_new(Bytes::from(uuid.to_string())).unwrap()
}

fn state_owner(state: &mut KeyedDocumentView, owner: &ConnectorTableObjectId) {
    state.slots = aggregate_state_create_documents(owner)
        .unwrap()
        .slots
        .into_iter()
        .map(|(name, value)| {
            (
                name,
                ConnectorObservedSlot {
                    writer: None,
                    value,
                },
            )
        })
        .collect();
}

// S has no publication and T already has a snapshot. Neither the public
// definition nor a source catalog is required to follow the binding.
fn first_refresh() -> (ConnectorCurrentView, KeyedDocumentView, KeyedDocumentView) {
    let (_, mut result, mut public) = keyed_view_fixture(None, false);
    let operation = ConnectorMutationOperationId::from_bytes([5; 16]);
    result.table.table = mv_storage_table_name(operation).into();
    let ConnectorObjectKind::MaterializedView { storage_table } = &mut public.kind else {
        unreachable!()
    };
    storage_table.name = result.table.table.clone();
    public.metadata = Err(ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "definition unavailable",
    ));
    let root = result.roots.get(MV_RESULT_DOCUMENT_OWNER).unwrap().identity;
    let (mut interpretation, versions) = decode_view_keyed_versions(&result, root).unwrap();
    let layout = build_aggregate_state_layout_version(&AggregateStateLayout {
        hash: AggregateStateHash::ExchangeV1,
        relation_id_field: 1,
        group_hash_field: 2,
        relations: vec![AggregateStateRelation {
            relation_id: 1,
            group_keys: vec![],
            calls: vec![],
            row_count_field: 3,
        }],
    })
    .unwrap();
    let binding = AggregateStateBinding {
        table_name: aggregate_state_table_name(operation),
        table_uuid: Uuid::from_bytes([4; 16]),
        storage_uuid: Uuid::from_bytes([3; 16]),
        layout: Some(AggregateStateLayoutReference::from_version(&layout).unwrap()),
    };
    result.object_id = object(binding.storage_uuid);
    interpretation.target.object_id =
        ObjectIdentity::try_new(result.object_id.as_bytes().to_vec()).unwrap();
    let (_, mut state, _) = keyed_view_fixture(Some(20), false);
    state.table = binding.state_table(&result.table);
    state.object_id = object(binding.table_uuid);
    state.roots.clear();
    state.versions.clear();
    state_owner(&mut state, &result.object_id);

    let mut document = versions.binding_document;
    document.aggregate_state = Some(binding);
    document.view.as_mut().unwrap().view_uuid = Some(public.version.uuid);
    let bound = build_view_keyed_versions(
        &interpretation,
        document,
        versions.mapping_document,
        Some(layout),
    )
    .unwrap();
    result
        .roots
        .get_mut(MV_RESULT_DOCUMENT_OWNER)
        .unwrap()
        .identity = bound.binding.identity();
    result.versions = bound
        .versions()
        .into_iter()
        .map(|v| (v.identity(), v))
        .collect();
    (public, result, state)
}

#[test]
fn result_root_must_bind_both_the_public_uuid_and_the_actual_result() {
    let (_, mut unbound, public) = keyed_view_fixture(None, false);
    unbound.table.table =
        mv_storage_table_name(ConnectorMutationOperationId::from_bytes([1; 16])).into();
    assert!(result_binding(&public, &unbound).is_err());

    let (mut public, mut result, _) = first_refresh();
    assert!(result_binding(&public, &result).unwrap().is_some());
    public.version.version_id += 1;
    assert!(result_binding(&public, &result).unwrap().is_some());
    public.version.uuid[0] ^= 1;
    assert!(result_binding(&public, &result).is_err());
    public.version.uuid[0] ^= 1;
    result.object_id = object(Uuid::from_bytes([7; 16]));
    assert!(result_binding(&public, &result).is_err());

    let (public, mut result, _) = first_refresh();
    result
        .roots
        .get_mut(MV_RESULT_DOCUMENT_OWNER)
        .unwrap()
        .dangling = true;
    assert!(result_binding(&public, &result).is_err());
    result
        .roots
        .get_mut(MV_RESULT_DOCUMENT_OWNER)
        .unwrap()
        .dangling = false;
    result.versions.clear();
    assert!(result_binding(&public, &result).is_err());
}

#[test]
fn state_requires_both_its_bound_identity_and_reverse_owner() {
    let (public, result, mut state) = first_refresh();
    let binding = result_binding(&public, &result).unwrap().unwrap();
    let target = OwnedTarget::observed(&result, ConnectorMvStorageRole::Result);
    let original = verify_state(&target, &binding, &state).unwrap();
    assert_eq!(original.constraint().object, state.object_id);
    state.current_snapshot = Some(21);
    let observed = verify_state(&target, &binding, &state).unwrap();
    assert!(original.same_object(&observed));
    assert_eq!(observed.observed_snapshot(), Some(21));
    state.object_id = object(Uuid::from_bytes([7; 16]));
    assert!(verify_state(&target, &binding, &state).is_err());
    state.object_id = object(binding.table_uuid);
    state_owner(&mut state, &object(Uuid::from_bytes([8; 16])));
    assert!(verify_state(&target, &binding, &state).is_err());
    state_owner(&mut state, target.object());
    state.table.table =
        aggregate_state_table_name(ConnectorMutationOperationId::from_bytes([9; 16])).into();
    assert!(verify_state(&target, &binding, &state).is_err());
    state.slots.clear();
    assert!(verify_state(&target, &binding, &state).is_err());
}

#[test]
fn procedure_selects_result_first_and_keeps_inactive_state_only_for_cleanup() {
    use TableProcedureKind::*;
    let (public, result, state) = first_refresh();
    let binding = result_binding(&public, &result).unwrap().unwrap();
    let result = OwnedTarget::observed(&result, ConnectorMvStorageRole::Result);
    let state = verify_state(&result, &binding, &state).unwrap();
    for (procedure, cleanup) in [
        (Optimize, false),
        (OptimizeManifests, false),
        (ExpireSnapshots, true),
        (RemoveOrphanFiles, true),
    ] {
        for (peer, active) in [
            (None, false),
            (Some(state.clone()), true),
            (Some(state.clone()), false),
        ] {
            let expected = if peer.is_some() && (active || cleanup) {
                vec![
                    ConnectorMvStorageRole::Result,
                    ConnectorMvStorageRole::AggregateState,
                ]
            } else {
                vec![ConnectorMvStorageRole::Result]
            };
            let selected =
                Ownership::select(public.version.uuid, result.clone(), peer, active, procedure)
                    .unwrap();
            assert_eq!(
                selected
                    .targets
                    .iter()
                    .map(OwnedTarget::role)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
    let original = Ownership::select(
        public.version.uuid,
        result.clone(),
        Some(state.clone()),
        true,
        Optimize,
    )
    .unwrap();
    original.verify(&original, &state).unwrap();
    let mut advanced = original.clone();
    advanced.targets[0].observed_snapshot = Some(41);
    advanced.targets[1].observed_snapshot = Some(115);
    original.verify(&advanced, &state).unwrap();
    let mut replaced = original.clone();
    replaced.public_uuid[0] ^= 1;
    assert!(original.verify(&replaced, &state).is_err());
    for i in 0..2 {
        let mut replaced = original.clone();
        replaced.targets[i].constraint.object = object(Uuid::from_bytes([8; 16]));
        assert!(original.verify(&replaced, &state).is_err());
    }
    let suspended = Ownership::select(
        public.version.uuid,
        result,
        Some(state.clone()),
        false,
        Optimize,
    )
    .unwrap();
    assert!(original.verify(&suspended, &state).is_err());
}
