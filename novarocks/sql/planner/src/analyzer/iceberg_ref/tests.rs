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

//! Resolve SQL references against private snapshot and time travel metadata.

use super::*;
use novarocks_sql_parser::{Span, ast::Literal};

fn metadata_with_two_snapshots() -> SqlIcebergRefMetadata {
    SqlIcebergRefMetadata::new(
        [1, 2],
        vec![
            SqlIcebergSnapshotLog {
                snapshot_id: 1,
                timestamp_ms: 1_700_000_000_000,
            },
            SqlIcebergSnapshotLog {
                snapshot_id: 2,
                timestamp_ms: 1_700_000_001_000,
            },
        ],
        BTreeMap::new(),
        Some(2),
    )
}

fn metadata_with_ref(name: &str, kind: IcebergRefKind) -> SqlIcebergRefMetadata {
    SqlIcebergRefMetadata::new(
        [1],
        vec![SqlIcebergSnapshotLog {
            snapshot_id: 1,
            timestamp_ms: 1_700_000_000_000,
        }],
        BTreeMap::from([(
            name.to_string(),
            SqlIcebergNamedRef {
                snapshot_id: 1,
                kind,
            },
        )]),
        Some(1),
    )
}

fn span() -> Span {
    Span::new(0, 0)
}

fn val_num(n: &str) -> Expr {
    Expr::Literal(Literal {
        kind: LiteralKind::Long {
            spelling: n.to_string(),
            parsed_value: n.parse().expect("snapshot fixture is a signed integer"),
        },
        span: span(),
    })
}

fn val_str(s: &str) -> Expr {
    Expr::Literal(Literal {
        kind: LiteralKind::String(s.to_string()),
        span: span(),
    })
}

fn version(kind: QueryPeriodRangeType, value: Expr) -> QueryPeriod {
    QueryPeriod {
        range_type: kind,
        start: None,
        end: Some(novarocks_sql_parser::ast::AstBox::new(value)),
        span: span(),
    }
}

#[test]
fn ref_repr_branch() {
    let b = IcebergRefBinding {
        snapshot_id: 7,
        ref_name: Some("dev".into()),
        ref_kind: Some(IcebergRefKind::Branch),
    };
    assert_eq!(b.ref_repr(), "branch 'dev'");
}

#[test]
fn ref_repr_tag() {
    let b = IcebergRefBinding {
        snapshot_id: 7,
        ref_name: Some("v1".into()),
        ref_kind: Some(IcebergRefKind::Tag),
    };
    assert_eq!(b.ref_repr(), "tag 'v1'");
}

#[test]
fn ref_repr_snapshot_only() {
    let b = IcebergRefBinding {
        snapshot_id: 42,
        ref_name: None,
        ref_kind: None,
    };
    assert_eq!(b.ref_repr(), "snapshot 42");
}

#[test]
fn display_matches_ref_repr() {
    let b = IcebergRefBinding {
        snapshot_id: 7,
        ref_name: Some("dev".into()),
        ref_kind: Some(IcebergRefKind::Branch),
    };
    assert_eq!(format!("{b}"), b.ref_repr());
}

// ---------------------------------------------------------------------------
// resolve_read_binding tests
// ---------------------------------------------------------------------------

#[test]
fn version_as_of_int_resolves_snapshot() {
    let metadata = metadata_with_two_snapshots();
    let version = version(QueryPeriodRangeType::Version, val_num("2"));
    let binding = resolve_read_binding(
        &version_selection(&version).unwrap(),
        &metadata,
        "cat.ns.t",
        version.span,
    )
    .unwrap();
    assert_eq!(binding.snapshot_id, 2);
    assert!(binding.ref_name.is_none());
    assert!(binding.ref_kind.is_none());
}

#[test]
fn sqlx2_resolution_iceberg_ref_input_is_connector_neutral() {
    let metadata = metadata_with_ref("dev", IcebergRefKind::Branch);
    let version = version(QueryPeriodRangeType::Version, val_str("dev"));
    let binding = resolve_read_binding(
        &version_selection(&version).unwrap(),
        &metadata,
        "cat.ns.t",
        version.span,
    )
    .expect("resolve frozen SQL ref facts");
    assert_eq!(binding.snapshot_id, 1);
    assert_eq!(binding.ref_kind, Some(IcebergRefKind::Branch));
}

#[test]
fn version_as_of_string_resolves_branch() {
    let metadata = metadata_with_ref("dev", IcebergRefKind::Branch);
    let version = version(QueryPeriodRangeType::Version, val_str("dev"));
    let binding = resolve_read_binding(
        &version_selection(&version).unwrap(),
        &metadata,
        "cat.ns.t",
        version.span,
    )
    .unwrap();
    assert_eq!(binding.snapshot_id, 1);
    assert_eq!(binding.ref_name.as_deref(), Some("dev"));
    assert_eq!(binding.ref_kind, Some(IcebergRefKind::Branch));
}

#[test]
fn version_as_of_string_resolves_tag() {
    let metadata = metadata_with_ref("v1.0", IcebergRefKind::Tag);
    let version = version(QueryPeriodRangeType::Version, val_str("v1.0"));
    let binding = resolve_read_binding(
        &version_selection(&version).unwrap(),
        &metadata,
        "cat.ns.t",
        version.span,
    )
    .unwrap();
    assert_eq!(binding.snapshot_id, 1);
    assert_eq!(binding.ref_name.as_deref(), Some("v1.0"));
    assert_eq!(binding.ref_kind, Some(IcebergRefKind::Tag));
}

#[test]
fn unknown_ref_errors() {
    let metadata = metadata_with_ref("dev", IcebergRefKind::Branch);
    let version = version(QueryPeriodRangeType::Version, val_str("nope"));
    let err = resolve_read_binding(
        &version_selection(&version).unwrap(),
        &metadata,
        "cat.ns.t",
        version.span,
    )
    .unwrap_err();
    assert!(
        err.message().contains("ref 'nope' not found"),
        "unexpected error: {err}"
    );
}

#[test]
fn version_as_of_unknown_snapshot_id_errors() {
    let metadata = metadata_with_two_snapshots();
    let version = version(QueryPeriodRangeType::Version, val_num("99999"));
    let err = resolve_read_binding(
        &version_selection(&version).unwrap(),
        &metadata,
        "cat.ns.t",
        version.span,
    )
    .unwrap_err();
    assert!(
        err.message().contains("snapshot 99999 not found"),
        "unexpected error: {err}"
    );
}

#[test]
fn log_order_determines_ties_and_rollbacks() {
    let mut metadata = metadata_with_two_snapshots();
    metadata.history = [(2000, 2), (2000, 1), (1999, 1), (2001, 1), (2002, 2)]
        .into_iter()
        .map(|(timestamp_ms, snapshot_id)| SqlIcebergSnapshotLog {
            snapshot_id,
            timestamp_ms,
        })
        .collect();
    for (ms, expected) in [(1999, 1), (2000, 2), (2001, 1), (2002, 2)] {
        assert_eq!(
            find_snapshot_at_or_before(&metadata, ms, "ice.db.t", span())
                .unwrap()
                .snapshot_id,
            expected
        );
    }
    assert!(find_snapshot_at_or_before(&metadata, 1998, "ice.db.t", span()).is_err());
}
