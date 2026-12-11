// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Finite test-only expiry of inline MV documents and their old snapshots.

use novarocks_query::sql::PreparedMaintenanceCall;
use novarocks_connector_api::connector::KeyedSnapshotObservation;
use novarocks_sql_parser::ast::{LiteralKind, ObjectName};
use std::collections::{BTreeMap, BTreeSet};

const PROCEDURE: &str = "novarocks_mv_document_expiry";
const MAX_ARGUMENT_BYTES: usize = 4096;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ExpiryCall {
    pub(crate) catalog: String,
    pub(crate) namespace: String,
    pub(crate) mv: String,
    pub(crate) keep_last: usize,
    pub(crate) token: String,
}

pub(crate) fn is_document_expiry(name: &ObjectName) -> bool {
    name.parts
        .last()
        .is_some_and(|part| part.value.eq_ignore_ascii_case(PROCEDURE))
}

pub(crate) fn decode_call(call: &PreparedMaintenanceCall) -> Result<Option<ExpiryCall>, String> {
    if !is_document_expiry(&call.procedure) {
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
pub(crate) fn plan_remove_snapshots(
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

pub(crate) fn snapshots_by_id(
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
            operation: novarocks_connector_api::connector::ConnectorSnapshotOperation::Append,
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
