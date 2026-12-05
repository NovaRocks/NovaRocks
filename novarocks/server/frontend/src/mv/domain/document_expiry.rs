// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Finite test-only expiry of inline MV documents and their old snapshots.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use novarocks_mv::management::{
    EffectDisposition, EffectIdentity, EffectResponsibility, EffectScope, ManagementRequest,
    ManagementTimestamp,
};
use novarocks_mv::persistence::keyed_documents::resolve_current_view_documents_with_history;
use novarocks_mv::readiness::MvCurrentProjectionRequest;
use novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult;
use novarocks_query::sql::PreparedMaintenanceCall;
use novarocks_spi::connector::{
    ConnectorCatalogMutationOperation, ConnectorControlResolver,
    ConnectorDocumentManagementAdmissionRequest, ConnectorDocumentManagementOperation,
    ConnectorInstanceId, ConnectorMutationOperationId, ConnectorRequestContext,
    ConnectorViewIdentity, ExternalMutationFinalization, KeyedDocumentObservationRequest,
    KeyedExpiry, KeyedMutation, KeyedMutationIntent, KeyedSnapshotObservation,
};
use novarocks_sql_parser::ast::LiteralKind;
use uuid::Uuid;

use super::iceberg_refresh::IcebergMvCorePorts;
use super::lake_rebuild::current_from_storage_documents;
use super::staged_create::install_configured_current_projection;
use crate::catalog_application::query_catalog::relation::{
    NamedViewStorage, observe_public_view, observe_public_view_storage,
};
use crate::connector::mutation::{MutationDispatchState, ResolvedCatalogMutation};

pub(crate) const PROCEDURE: &str = "novarocks_mv_document_expiry";
const MAX_ARGUMENT_BYTES: usize = 4096;

#[derive(Debug, PartialEq, Eq)]
struct ExpiryCall {
    catalog: String,
    namespace: String,
    mv: String,
    keep_last: usize,
    token: String,
}

fn decode_call(call: &PreparedMaintenanceCall) -> Result<Option<ExpiryCall>, String> {
    if !call
        .procedure
        .parts
        .last()
        .is_some_and(|part| part.value.eq_ignore_ascii_case(PROCEDURE))
    {
        return Ok(None);
    }
    let [catalog, system, _] = call.procedure.parts.as_slice() else {
        return Err(format!("{PROCEDURE} requires catalog.system.{PROCEDURE}"));
    };
    if catalog.value.is_empty() || !system.value.eq_ignore_ascii_case("system") {
        return Err(format!("{PROCEDURE} requires catalog.system.{PROCEDURE}"));
    }
    if call.argument_mode != novarocks_sql::semantic::command::ProcedureArgumentModeSql::Named
        || call.arguments.len() != 3
    {
        return Err(format!(
            "{PROCEDURE} requires exactly table, keep_last and token named arguments"
        ));
    }
    let mut arguments = BTreeMap::new();
    for argument in &call.arguments {
        let name = argument
            .name
            .as_ref()
            .ok_or("MV document expiry arguments must be named")?
            .value
            .to_ascii_lowercase();
        if !matches!(name.as_str(), "table" | "keep_last" | "token")
            || arguments.insert(name, &argument.value).is_some()
        {
            return Err("MV document expiry has an unknown or duplicate argument".into());
        }
    }
    let text = |name: &str| -> Result<&str, String> {
        let Some(literal) = arguments.get(name).and_then(|value| value.literal()) else {
            return Err(format!(
                "MV document expiry {name} must be a string literal"
            ));
        };
        let LiteralKind::String(value) = &literal.kind else {
            return Err(format!(
                "MV document expiry {name} must be a string literal"
            ));
        };
        if value.is_empty() || value.len() > MAX_ARGUMENT_BYTES || value.contains(['\n', '\r']) {
            return Err(format!(
                "MV document expiry {name} is empty, oversized or contains a line break"
            ));
        }
        Ok(value)
    };
    let table = text("table")?;
    let parts: Vec<_> = table.split('.').collect();
    let [namespace, mv] = parts.as_slice() else {
        return Err("MV document expiry table must be exactly namespace.mv".into());
    };
    if namespace.is_empty() || mv.is_empty() || namespace.trim() != *namespace || mv.trim() != *mv {
        return Err("MV document expiry table must be exactly namespace.mv".into());
    }
    let Some(literal) = arguments.get("keep_last").and_then(|value| value.literal()) else {
        return Err("MV document expiry keep_last must be a positive integer literal".into());
    };
    let LiteralKind::Long {
        spelling: number,
        parsed_value,
        ..
    } = &literal.kind
    else {
        return Err("MV document expiry keep_last must be a positive integer literal".into());
    };
    let keep_last = usize::try_from(*parsed_value)
        .ok()
        .filter(|value| *value > 0)
        .filter(|_| number.bytes().all(|b| b.is_ascii_digit()))
        .ok_or("MV document expiry keep_last must be a positive integer literal")?;
    Ok(Some(ExpiryCall {
        catalog: catalog.value.clone(),
        namespace: (*namespace).into(),
        mv: (*mv).into(),
        keep_last,
        token: text("token")?.into(),
    }))
}

/// Preserve every named ref head, the newest N snapshots on main's parent
/// chain, and any older carrier still needed to prove main's publication.
fn plan_remove_snapshots(
    by_id: &BTreeMap<i64, &KeyedSnapshotObservation>,
    refs: &BTreeMap<String, i64>,
    current: Option<i64>,
    keep_last: usize,
    publication_path: &[i64],
) -> Result<BTreeSet<i64>, String> {
    if keep_last == 0 {
        return Err("MV document expiry keep_last must be positive".into());
    }
    if refs.get("main").is_some_and(|main| Some(*main) != current) {
        return Err("MV document expiry main ref disagrees with Current".into());
    }
    let mut retain = BTreeSet::new();
    for head in refs.values() {
        if !by_id.contains_key(head) {
            return Err("MV document expiry ref head is absent from the full observation".into());
        }
        retain.insert(*head);
    }
    retain.extend(publication_path.iter().copied());
    let mut next = current;
    let mut visited = BTreeSet::new();
    for _ in 0..keep_last {
        let Some(id) = next else { break };
        let Some(snapshot) = by_id.get(&id) else {
            break;
        };
        if !visited.insert(id) {
            return Err("MV document expiry main parent chain contains a cycle".into());
        }
        retain.insert(id);
        next = snapshot.parent;
    }
    Ok(by_id
        .keys()
        .filter(|id| !retain.contains(id))
        .copied()
        .collect())
}

fn snapshots_by_id(
    snapshots: &[KeyedSnapshotObservation],
) -> Result<BTreeMap<i64, &KeyedSnapshotObservation>, String> {
    let by_id = snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id, snapshot))
        .collect::<BTreeMap<_, _>>();
    if by_id.len() != snapshots.len() {
        return Err("MV document expiry full observation has duplicate snapshot IDs".into());
    }
    Ok(by_id)
}

pub(crate) fn try_execute_document_expiry(
    ports: &IcebergMvCorePorts,
    call: &PreparedMaintenanceCall,
    context: &ConnectorRequestContext,
) -> Result<Option<StatementResult>, String> {
    let Some(call) = decode_call(call)? else {
        return Ok(None);
    };
    // Claim authorization before any provider work. Reconstructing this owner
    // or changing keep_last cannot renew a consumed target/token selection.
    let mut claim = ports
        .readiness()
        .test_controls()
        .ok_or("MV document expiry requires an active finite test grant")?
        .claim_document_expiry(&call.catalog, &call.namespace, &call.mv, &call.token)?;
    let instance = ConnectorInstanceId::parse(&call.catalog).map_err(|e| e.to_string())?;
    let public_identity = ConnectorViewIdentity {
        instance_id: instance.clone(),
        namespace: Arc::from(call.namespace.as_str()),
        view: Arc::from(call.mv.as_str()),
    };
    let control = ConnectorControlResolver::acquire_current(ports.connector_control(), &instance)
        .map_err(|e| format!("acquire MV document expiry catalog: {e}"))?;
    let catalog = control
        .binding()
        .catalog_handle()
        .map_err(|e| format!("bind MV document expiry catalog: {e}"))?
        .clone();
    let readiness = ports.readiness();
    let observe_view = |context| {
        readiness
            .block_on_test_observation(observe_public_view(
                &control,
                public_identity.clone(),
                context,
                None,
            ))
            .map_err(|error| format!("observe public MV for document expiry: {error}"))?
            .ok_or_else(|| "MV document expiry public view does not exist".to_owned())
    };
    let public = observe_view(context.clone())?;
    let NamedViewStorage::Managed {
        original: initial_metadata,
        documents: initial_documents,
    } = readiness
        .block_on_test_observation(observe_public_view_storage(
            &control,
            &public,
            context.clone(),
            None,
        ))
        .map_err(|error| format!("observe MV storage for document expiry: {error}"))?
    else {
        return Err("MV document expiry requires a managed public View and storage table".into());
    };
    let initial = current_from_storage_documents(
        &control,
        &initial_metadata,
        *initial_documents,
        &public,
        context.clone(),
    )
    .map_err(|error| format!("decode original MV document expiry Current: {error}"))?;
    let table = initial.view.table.clone();
    let storage_target = novarocks_mv::product::MvTarget::from_parts(
        Some(table.instance_id.as_str()),
        &table.namespace,
        &table.table,
    );
    let object_id = initial.view.object_id.clone();
    let documents = control
        .derive_document_storage_lease()
        .map_err(|e| e.to_string())?;
    let entrance = ports.management_entrance()?.as_ref();
    entrance.bind_named_current(&initial, control.control_runtime_id());
    let dependencies = initial.management_dependencies(control.control_runtime_id());
    let mut management = entrance
        .acquire(
            ManagementRequest::try_new(
                catalog.clone(),
                table.clone(),
                Some(object_id.clone()),
                ConnectorDocumentManagementOperation::SingleTargetUpdate,
                Some(dependencies.clone()),
                EffectScope::CATALOG_COMMIT,
            )
            .map_err(|e| format!("build MV document expiry admission: {e:?}"))?,
            || context.is_cancelled() || std::time::Instant::now() >= context.deadline(),
        )
        .map_err(|e| format!("acquire MV document expiry admission: {e:?}"))?;
    // FIFO admission can outlive another local writer. Use the same public
    // version and the fresh full storage observation as the frozen expiry base.
    let admitted_context = context.clone().after_external_effect();
    if observe_view(admitted_context.clone())? != public {
        return Err("MV document expiry public view changed during admission".into());
    }
    let full = readiness
        .block_on_test_observation(documents.observe_full_keyed_documents_async(
            KeyedDocumentObservationRequest {
                owner: documents.owner().clone(),
                catalog_handle: catalog.clone(),
                target: table.clone(),
                object_id: object_id.clone(),
                context: admitted_context.clone(),
            },
        ))
        .map_err(|e| format!("load full MV document expiry observation: {e}"))?;
    let snapshots = snapshots_by_id(&full.snapshots)?;
    let observed = resolve_current_view_documents_with_history(
        full.current.clone(),
        catalog.clone(),
        &public,
        |snapshot| Ok(snapshots.get(&snapshot).copied().cloned()),
    )
    .map_err(|e| format!("decode MV document expiry Current: {e}"))?;
    if observed.management_target != initial.management_target
        || observed.management_dependencies(control.control_runtime_id()) != dependencies
    {
        return Err("MV document expiry target or dependencies changed during admission".into());
    }
    let remove_snapshots = plan_remove_snapshots(
        &snapshots,
        &full.refs,
        full.current.current_snapshot,
        call.keep_last,
        &observed.publication_snapshot_path,
    )?;
    let operation_uuid = Uuid::now_v7();
    let operation_id = ConnectorMutationOperationId::from_bytes(*operation_uuid.as_bytes());
    let admission = documents
        .admit_management(
            ConnectorDocumentManagementAdmissionRequest::try_new(
                documents.owner().clone(),
                catalog.clone(),
                operation_id,
                table,
                Some(object_id),
                ConnectorDocumentManagementOperation::SingleTargetUpdate,
                admitted_context.clone(),
            )
            .map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?;
    let intent = KeyedMutationIntent {
        admission,
        expected_metadata: full.current.metadata_version.clone(),
        expected_snapshot: full.current.current_snapshot,
        mutation: KeyedMutation::Expiry(KeyedExpiry {
            observation: full.token,
            remove_snapshots,
        }),
    };
    intent
        .validate_for(documents.owner(), operation_id)
        .map_err(|e| e.to_string())?;
    let mutation = control.derive_mutation_lease().map_err(|e| e.to_string())?;
    // The optional external intervention occurs after planning and before
    // mark_dispatched. The exact immutable full observation remains attached.
    claim.after_planning(&admitted_context)?;
    if observe_view(admitted_context.clone())? != public {
        return Err("MV document expiry public view changed after planning".into());
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch")?;
    let timestamp = u64::try_from(now.as_millis())
        .map(ManagementTimestamp::from_unix_millis)
        .map_err(|_| "system clock exceeds u64 milliseconds")?;
    management
        .mark_dispatched(EffectResponsibility::new(
            EffectIdentity::from_bytes(operation_id.to_bytes()),
            observed.management_target,
            entrance.incarnation().clone(),
            EffectScope::CATALOG_COMMIT,
            timestamp,
        ))
        .map_err(|e| format!("mark MV document expiry dispatched: {e:?}"))?;
    let resolved = crate::connector::mutation::dispatch_catalog_mutation_once_with_lease(
        &mutation,
        operation_id,
        ConnectorCatalogMutationOperation::KeyedDocuments { intent },
        admitted_context.clone(),
    );
    management
        .record_terminal(disposition(&resolved))
        .map_err(|e| format!("record MV document expiry terminal: {e:?}"))?;
    match resolved {
        ResolvedCatalogMutation::KnownCommitted(completed) => {
            let request = MvCurrentProjectionRequest::try_new(
                catalog,
                storage_target,
                context.clone().after_external_effect(),
            )
            .map_err(|error| format!("prepare the configured MV Current observation: {error}"))?;
            install_configured_current_projection(
                entrance,
                readiness.as_ref(),
                ports.connector_control(),
                request,
                &public,
                operation_uuid,
            )?;
            if let ExternalMutationFinalization::Failed(error) = completed.finalization {
                return Err(format!(
                    "MV document expiry committed but finalization failed: {error}"
                ));
            }
            Ok(Some(StatementResult::Ok))
        }
        ResolvedCatalogMutation::KnownUncommitted { failure, cleanup } => Err(format!(
            "MV document expiry did not commit: {}",
            crate::connector::mutation::known_uncommitted_message(failure, &cleanup)
        )),
        ResolvedCatalogMutation::CommitUnknown { failure, .. } => Err(format!(
            "MV document expiry outcome is unknown; management remains unsettled: {failure}"
        )),
        ResolvedCatalogMutation::ContractFailure { error, .. } => {
            Err(format!("MV document expiry contract failure: {error}"))
        }
    }
}

fn disposition(resolved: &ResolvedCatalogMutation) -> EffectDisposition {
    match resolved {
        ResolvedCatalogMutation::KnownCommitted(_) => EffectDisposition::KnownCommitted,
        ResolvedCatalogMutation::KnownUncommitted { .. }
        | ResolvedCatalogMutation::ContractFailure {
            dispatch: MutationDispatchState::ConfirmedNotDispatched,
            ..
        } => EffectDisposition::KnownUncommitted,
        ResolvedCatalogMutation::CommitUnknown { .. }
        | ResolvedCatalogMutation::ContractFailure {
            dispatch: MutationDispatchState::PossiblyDispatched,
            ..
        } => EffectDisposition::CommitUnknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan_remove_snapshots(
        snapshots: &[KeyedSnapshotObservation],
        refs: &BTreeMap<String, i64>,
        current: Option<i64>,
        keep_last: usize,
    ) -> Result<BTreeSet<i64>, String> {
        super::plan_remove_snapshots(&snapshots_by_id(snapshots)?, refs, current, keep_last, &[])
    }

    fn call(sql: &str) -> PreparedMaintenanceCall {
        use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

        let TrinoStatement::Call(call) = parse_statement(sql).unwrap() else {
            panic!("CALL");
        };
        PreparedMaintenanceCall::from_trino(&call).unwrap()
    }
    #[test]
    fn document_expiry_call_is_strict_and_other_procedures_miss() {
        let valid = call(
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 2, token => 'once')",
        );
        assert_eq!(
            decode_call(&valid).unwrap(),
            Some(ExpiryCall {
                catalog: "ice".into(),
                namespace: "sales".into(),
                mv: "mv".into(),
                keep_last: 2,
                token: "once".into()
            })
        );
        assert!(
            decode_call(&call("CALL ice.system.other(\"table\" => 'sales.mv')"))
                .unwrap()
                .is_none()
        );
        for sql in [
            "CALL novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 2, token => 'once')",
            "CALL ice.other.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 2, token => 'once')",
            "CALL ice.system.novarocks_mv_document_expiry('sales.mv', 2, 'once')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'mv', keep_last => 2, token => 'once')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'ice.sales.mv', keep_last => 2, token => 'once')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 0, token => 'once')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 1.5, token => 'once')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => '2', token => 'once')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 2, token => '')",
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 2, directory => '/tmp')",
        ] {
            assert!(decode_call(&call(sql)).is_err(), "{sql}");
        }
        let mut duplicate = valid;
        duplicate.arguments[2].name = duplicate.arguments[0].name.clone();
        assert!(decode_call(&duplicate).is_err());
    }
    #[test]
    fn trino_document_expiry_keeps_the_authored_integer_spelling() {
        use novarocks_sql_parser::{ast::TrinoStatement, parser};

        let legacy = call(
            "CALL ice.system.novarocks_mv_document_expiry(\"table\" => 'sales.mv', keep_last => 2, token => 'once')",
        );
        for (spelling, admitted) in [("2", true), ("0b10", false)] {
            let sql = format!(
                r#"CALL ice.system.novarocks_mv_document_expiry("table" => 'sales.mv', keep_last => {spelling}, token => 'once')"#
            );
            let TrinoStatement::Call(parsed) = parser::parse_statement(&sql).unwrap() else {
                panic!("expected CALL");
            };
            let call = PreparedMaintenanceCall::from_trino(&parsed).unwrap();
            let literal = call.arguments[1].value.literal().unwrap();
            let LiteralKind::Long {
                spelling: authored,
                parsed_value,
            } = &literal.kind
            else {
                panic!("expected Long literal");
            };
            assert_eq!(authored, spelling);
            assert_eq!(*parsed_value, 2);
            assert_eq!(&sql[literal.span.start()..literal.span.end()], spelling);
            let decoded = decode_call(&call);
            if admitted {
                assert_eq!(decoded.unwrap(), decode_call(&legacy).unwrap());
            } else {
                assert_eq!(
                    decoded.unwrap_err(),
                    "MV document expiry keep_last must be a positive integer literal"
                );
            }
        }
    }

    fn snapshot(id: i64, parent: Option<i64>) -> KeyedSnapshotObservation {
        KeyedSnapshotObservation {
            snapshot_id: id,
            parent,
            operation: novarocks_spi::connector::ConnectorSnapshotOperation::Append,
            refresh_state: Ok(None),
            refresh_state_digest: None,
            slot_storage_effect_digest: None,
            full_refresh_stage_witness: None,
            managed_repartition_effect: None,
            records: Vec::new(),
        }
    }
    #[test]
    fn document_expiry_preserves_all_ref_heads_and_main_latest_n() {
        let snapshots = vec![
            snapshot(1, None),
            snapshot(2, Some(1)),
            snapshot(3, Some(2)),
            snapshot(4, Some(3)),
            snapshot(5, Some(2)),
            snapshot(6, Some(5)),
        ];
        let refs = BTreeMap::from([("main".into(), 4), ("tag".into(), 1), ("branch".into(), 6)]);
        assert_eq!(
            plan_remove_snapshots(&snapshots, &refs, Some(4), 2).unwrap(),
            BTreeSet::from([2, 5])
        );
        assert_eq!(
            plan_remove_snapshots(&snapshots, &refs, Some(4), 1).unwrap(),
            BTreeSet::from([2, 3, 5])
        );
        assert_eq!(
            plan_remove_snapshots(&snapshots, &refs, Some(4), 20).unwrap(),
            BTreeSet::from([5])
        );
        // A removed ancestor is a normal finite-history boundary.
        assert!(
            plan_remove_snapshots(
                &[snapshot(4, Some(3))],
                &BTreeMap::from([("main".into(), 4)]),
                Some(4),
                2
            )
            .unwrap()
            .is_empty()
        );
        // Current is the main-chain head even if the provider's metadata has
        // no explicit main entry in its optional refs map.
        assert_eq!(
            plan_remove_snapshots(&snapshots, &BTreeMap::new(), Some(4), 2).unwrap(),
            BTreeSet::from([1, 2, 5, 6])
        );
        assert!(
            plan_remove_snapshots(&[], &BTreeMap::new(), None, 2)
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn document_expiry_refuses_ambiguous_full_history() {
        let refs = BTreeMap::from([("main".into(), 2)]);
        assert!(
            plan_remove_snapshots(&[snapshot(2, None), snapshot(2, None)], &refs, Some(2), 1)
                .is_err()
        );
        assert!(plan_remove_snapshots(&[], &refs, Some(2), 1).is_err());
        assert!(plan_remove_snapshots(&[snapshot(2, None)], &refs, Some(3), 1).is_err());
        assert!(
            plan_remove_snapshots(
                &[snapshot(2, Some(1)), snapshot(1, Some(2))],
                &refs,
                Some(2),
                3
            )
            .is_err()
        );
        assert!(plan_remove_snapshots(&[], &BTreeMap::new(), None, 0).is_err());
    }

    #[test]
    fn document_expiry_preserves_the_current_publication_prefix() {
        let snapshots = [
            snapshot(1, None),
            snapshot(2, Some(1)),
            snapshot(3, Some(2)),
            snapshot(4, Some(3)),
        ];
        assert_eq!(
            super::plan_remove_snapshots(
                &snapshots_by_id(&snapshots).unwrap(),
                &BTreeMap::from([("main".into(), 4)]),
                Some(4),
                1,
                &[4, 3, 2],
            )
            .unwrap(),
            BTreeSet::from([1]),
        );
    }
}
