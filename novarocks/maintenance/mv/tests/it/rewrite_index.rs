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

//! Deterministic statement interleavings exercise the process-local index.
//! No catalog, storage or background execution is involved in these contracts.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::{
    CatalogName, ConnectorControlRuntimeId as Runtime, ConnectorTableObjectId,
    ConnectorViewIdentity,
};
use novarocks_mv::persistence::codec::{
    BindingDocument, BindingOccurrence, ReadSelection, SourceBindingFacts, keyed::DataVersionFormat,
};
use novarocks_mv::persistence::identity::ObjectIdentity;
use novarocks_mv::rewrite_index::{Candidate, RewriteIndex, SourceRef};

const R1: Runtime = Runtime::from_bytes([1; 16]);
const R2: Runtime = Runtime::from_bytes([2; 16]);
const UUID: [u8; 16] = [13; 16];

fn view(catalog: &str, name: &str) -> ConnectorViewIdentity {
    ConnectorViewIdentity {
        catalog_name: CatalogName::parse(catalog).unwrap(),
        namespace: "public".into(),
        view: name.into(),
    }
}

fn base(name: &str) -> TableIdentity {
    TableIdentity::new("raw", "sales", name)
}

fn candidate(name: &ConnectorViewIdentity, table: &str) -> Candidate {
    Candidate {
        public_name: name.clone(),
        view_uuid: UUID,
        storage_object_id: ConnectorTableObjectId::try_new(Bytes::from_static(b"storage")).unwrap(),
        sources: vec![SourceRef {
            occurrence_id: 1,
            table: base(table),
            object_id: ObjectIdentity::try_new(table.as_bytes().to_vec()).unwrap(),
        }],
    }
}

fn matches(index: &RewriteIndex, table: &str) -> Vec<Arc<Candidate>> {
    index
        .snapshot_hits(&HashSet::from([base(table)]))
        .into_iter()
        .map(|hit| hit.candidate)
        .collect()
}

fn put(index: &RewriteIndex, entry: Candidate) {
    index.write(Some(R1), R1, entry).unwrap();
}

#[test]
fn confirmed_uuid_and_repeated_sources_survive_the_first_binding() {
    let occurrence = |occurrence_id| BindingOccurrence {
        occurrence_id,
        view_path: Vec::new(),
        catalog_at_binding: "raw".into(),
        namespace_at_binding: "sales".into(),
        source_namespace: vec!["sales".into()],
        relation_at_binding: "orders".into(),
        qualifier_at_binding: format!("o{occurrence_id}"),
        object_id: ObjectIdentity::try_new(b"orders".to_vec()).unwrap(),
        selection: ReadSelection::Current,
        data_version: DataVersionFormat {
            connector: "iceberg".into(),
            name: "snapshot".into(),
            version: 1,
            max_value_bytes: 8,
        },
        facts: SourceBindingFacts {
            occurrence: Bytes::new(),
            object: Bytes::new(),
            field_paths: Bytes::new(),
            field_types: Bytes::new(),
            read_declarations: Bytes::new(),
        },
        paths: Vec::new(),
        complete_name_mapping: None,
        endpoint_visibility: None,
    };
    let binding = BindingDocument {
        occurrences: vec![occurrence(1), occurrence(4)],
        outputs: Vec::new(),
        dependencies: Vec::new(),
        aggregate_state: None,
        view: Some(novarocks_mv::persistence::codec::ViewBindingFacts {
            unknown_sources: Vec::new(),
            policy_applied: false,
            view_uuid: None,
            reset_operation_id: None,
            uses: Vec::new(),
            source_nodes: Vec::new(),
        }),
    };
    let index = RewriteIndex::default();
    let name = view("mart", "x");
    let mut expected = candidate(&name, "orders");
    expected.sources.push(SourceRef {
        occurrence_id: 4,
        ..expected.sources[0].clone()
    });
    put(
        &index,
        Candidate::from_binding(&name, UUID, &expected.storage_object_id, &binding),
    );
    assert_eq!(matches(&index, "orders"), [Arc::new(expected)]);
    index.clear_if_view(Some(R1), R1, &name, UUID).unwrap();
    assert!(matches(&index, "orders").is_empty());
}

#[test]
fn public_names_are_globally_ordered_and_catalog_aliases_have_distinct_identities() {
    let index = RewriteIndex::default();
    let mut first = view("mart", "z");
    first.namespace = "a".into();
    let second = view("mart", "x");
    let third = view("mart", "y");
    let last = view("reporting", "x");
    for name in [&last, &second, &third, &first] {
        put(&index, candidate(name, "orders"));
    }
    let hits = matches(&index, "orders");
    assert_eq!(
        hits.iter().map(|c| &c.public_name).collect::<Vec<_>>(),
        [&first, &second, &third, &last]
    );
    assert_eq!(hits[1].identity(), hits[2].identity());
    assert_ne!(hits[1].identity(), hits[3].identity());
    assert_eq!(hits[3].identity().view_uuid, UUID);
}

#[test]
fn all_sources_must_match_structured_names_or_their_resolved_physical_aliases() {
    let index = RewriteIndex::default();
    let name = view("mart", "x");
    let mut entry = candidate(&name, "orders");
    let physical = TableIdentity::new("raw", "sales", "prior.refunds");
    entry.sources.push(SourceRef {
        occurrence_id: 2,
        table: physical.clone(),
        object_id: ObjectIdentity::try_new(vec![9]).unwrap(),
    });
    put(&index, entry);
    let mut requested = HashSet::from([
        base("orders"),
        TableIdentity::new("raw", "sales.prior", "refunds"),
    ]);
    assert!(index.snapshot_hits(&requested).is_empty());
    requested.insert(physical);
    assert_eq!(index.snapshot_hits(&requested).len(), 1);
    assert!(
        index
            .snapshot_hits(&HashSet::from([
                TableIdentity::new("alias", "sales", "orders"),
                base("prior.refunds")
            ]))
            .is_empty()
    );
}

#[test]
fn replacing_the_same_identity_moves_all_edges_in_write_order() {
    let index = RewriteIndex::default();
    let x = view("mart", "x");
    let y = view("mart", "y");
    put(&index, candidate(&y, "orders"));
    put(&index, candidate(&x, "refunds"));
    let earlier = matches(&index, "refunds").pop().unwrap();
    put(&index, candidate(&x, "orders"));
    assert!(matches(&index, "refunds").is_empty());
    let hits = matches(&index, "orders");
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].public_name, x);
    assert_eq!(hits[0].identity(), earlier.identity());
    put(&index, candidate(&x, "refunds"));
    assert_eq!(matches(&index, "orders")[0].public_name, y);
    assert_eq!(matches(&index, "refunds"), [earlier]);
}

#[test]
fn deleting_an_absent_name_still_invalidates_every_earlier_installer() {
    let index = RewriteIndex::default();
    let name = view("mart", "x");
    let first = index.begin_install();
    let second = index.begin_install();
    index.clear_if_view(Some(R1), R1, &name, UUID).unwrap();
    let later = index.begin_install();
    drop(first);
    assert!(second.changed_since(&name));
    assert!(!later.changed_since(&name));
    assert!(!second.install_if_unchanged(Some(R1), R1, candidate(&name, "orders")));
    drop(second);
    assert!(later.install_if_unchanged(Some(R1), R1, candidate(&name, "refunds")));
    assert!(later.changed_since(&name));
    assert_eq!(matches(&index, "refunds").len(), 1);
}

#[test]
fn conditional_install_observes_both_creation_from_empty_and_subsequent_deletion() {
    let index = RewriteIndex::default();
    let name = view("mart", "x");
    let first = index.begin_install();
    put(&index, candidate(&name, "orders"));
    let second = index.begin_install();
    assert!(!first.install_if_unchanged(Some(R1), R1, candidate(&name, "refunds")));
    index.clear_if_view(Some(R1), R1, &name, UUID).unwrap();
    drop(first);
    assert!(second.changed_since(&name));
    assert!(!second.install_if_unchanged(Some(R1), R1, candidate(&name, "orders")));
    assert!(matches(&index, "orders").is_empty());
}

#[test]
fn only_the_exact_snapshot_entry_can_be_removed_and_removal_fences_installers() {
    let index = RewriteIndex::default();
    let x = view("mart", "x");
    put(&index, candidate(&x, "orders"));
    let original = matches(&index, "orders").pop().unwrap();
    put(&index, candidate(&x, "orders"));
    let replacement = matches(&index, "orders").pop().unwrap();
    assert_eq!(original, replacement);
    assert!(!Arc::ptr_eq(&original, &replacement));
    let ticket = index.begin_install();
    assert!(!index.remove_if_same(Some(R1), &original));
    assert!(!index.remove_if_same(Some(R2), &replacement));
    assert!(!ticket.changed_since(&x));
    assert!(index.remove_if_same(Some(R1), &replacement));
    assert!(ticket.changed_since(&x));
    assert!(!ticket.install_if_unchanged(Some(R1), R1, candidate(&x, "orders")));
    assert!(matches(&index, "orders").is_empty());
}

#[test]
fn clearing_an_old_uuid_preserves_the_new_object_but_fences_pending_installs() {
    let index = RewriteIndex::default();
    let x = view("mart", "x");
    let mut replacement = candidate(&x, "refunds");
    replacement.view_uuid[15] += 1;
    put(&index, replacement.clone());
    let ticket = index.begin_install();
    index.clear_if_view(Some(R1), R1, &x, UUID).unwrap();
    assert!(ticket.changed_since(&x));
    assert_eq!(matches(&index, "refunds"), [Arc::new(replacement)]);
}

#[test]
fn rename_invalidates_both_names_and_installs_only_the_reread_sources() {
    let x = view("mart", "x");
    let y = view("mart", "y");
    for hot in [true, false] {
        let index = RewriteIndex::default();
        if hot {
            put(&index, candidate(&x, "orders"));
        }
        let before = index.begin_install();
        let ticket = index.begin_rename(Some(R1), R1, &x, UUID, &y).unwrap();
        assert!(before.changed_since(&x));
        assert!(before.changed_since(&y));
        assert!(!ticket.changed_since(&y));
        assert!(matches(&index, "orders").is_empty());
        assert!(matches(&index, "refunds").is_empty());
        assert!(ticket.install_if_unchanged(Some(R1), R1, candidate(&y, "refunds")));
        assert_eq!(matches(&index, "refunds")[0].public_name, y);
    }
}

#[test]
fn rename_does_not_overwrite_a_write_during_reread_or_move_an_old_entry_on_failure() {
    let x = view("mart", "x");
    let y = view("mart", "y");
    let index = RewriteIndex::default();
    put(&index, candidate(&x, "orders"));
    drop(index.begin_rename(Some(R1), R1, &x, UUID, &y).unwrap());
    assert!(matches(&index, "orders").is_empty());
    let ticket = index.begin_rename(Some(R1), R1, &x, UUID, &y).unwrap();
    put(&index, candidate(&y, "refunds"));
    assert!(!ticket.install_if_unchanged(Some(R1), R1, candidate(&y, "orders")));
    assert_eq!(matches(&index, "refunds")[0].public_name, y);
    assert!(matches(&index, "orders").is_empty());
}

#[test]
fn replacement_before_rename_survives_until_a_successful_reread() {
    let x = view("mart", "x");
    let y = view("mart", "y");
    let index = RewriteIndex::default();
    let mut other = candidate(&x, "new_orders");
    other.view_uuid = [22; 16];
    put(&index, other.clone());
    put(&index, candidate(&y, "refunds"));
    let ticket = index.begin_rename(Some(R1), R1, &x, UUID, &y).unwrap();
    assert_eq!(matches(&index, "new_orders"), [Arc::new(other)]);
    assert_eq!(matches(&index, "refunds")[0].public_name, y);
    assert!(ticket.install_if_unchanged(Some(R1), R1, candidate(&y, "orders")));
    assert!(matches(&index, "refunds").is_empty());
    assert_eq!(matches(&index, "orders")[0].public_name, y);
}

#[test]
fn retired_runtime_cannot_mutate_or_make_its_partition_visible() {
    let index = RewriteIndex::default();
    let x = view("mart", "x");
    let y = view("mart", "y");
    let other = view("reporting", "x");
    put(&index, candidate(&x, "orders"));
    put(&index, candidate(&other, "orders"));
    let hits = index.snapshot_hits(&HashSet::from([base("orders")]));
    assert!(!hits[0].is_visible(None));
    assert!(!hits[0].is_visible(Some(R2)));
    assert!(hits[1].is_visible(Some(R1)));
    let ticket = index.begin_install();
    assert!(index.write(None, R1, candidate(&y, "orders")).is_none());
    assert!(index.clear_if_view(Some(R2), R1, &x, UUID).is_none());
    assert!(index.begin_rename(Some(R2), R1, &x, UUID, &y).is_none());
    assert!(!ticket.install_if_unchanged(Some(R2), R1, candidate(&y, "orders")));
    assert!(!ticket.changed_since(&x));
    assert!(!ticket.changed_since(&y));
    index.write(Some(R2), R2, candidate(&y, "refunds")).unwrap();
    assert!(index.write(Some(R2), R1, candidate(&x, "orders")).is_none());
    assert_eq!(matches(&index, "orders"), [hits[1].candidate.clone()]);
    let current = index.snapshot_hits(&HashSet::from([base("refunds")]));
    assert_eq!(current[0].candidate.public_name, y);
    assert!(current[0].is_visible(Some(R2)));
    assert_eq!(hits[0].candidate.public_name, x);
}

use novarocks_mv::rewrite_index::{CatalogStatus, Coverage, RewriteRound};

fn prepare(round: &mut RewriteRound, runtime: Runtime, candidates: Vec<Candidate>) {
    round
        .prepare(
            CatalogName::parse("mart").unwrap(),
            runtime,
            Coverage {
                candidates,
                ..Default::default()
            },
        )
        .unwrap();
}

fn publish(round: RewriteRound, runtime: Runtime) {
    let catalog = CatalogName::parse("mart").unwrap();
    assert!(
        round
            .publish(&[(catalog.clone(), CatalogStatus::Admitted(runtime))].into())
            .changes[&catalog]
            .adopted
    );
}

#[test]
fn full_namespace_and_view_failures_keep_only_their_original_entries() {
    let index = RewriteIndex::default();
    let [a, b, c, d] = ["a", "b", "c", "d"].map(|v| {
        let mut id = view("mart", v);
        id.namespace = if v == "c" { "finance" } else { "sales" }.into();
        id
    });
    for id in [&a, &b, &c] {
        put(&index, candidate(id, "old"));
    }
    let old = matches(&index, "old");
    let witness = index.begin_install();
    let mut round = index.begin_round();
    round
        .prepare(
            a.catalog_name.clone(),
            R1,
            Coverage {
                candidates: vec![candidate(&d, "new")],
                failed_namespaces: ["finance".into()].into(),
                failed_views: [b.clone()].into(),
            },
        )
        .unwrap();
    publish(round, R1);
    let kept = matches(&index, "old");
    assert_eq!(kept.len(), 2);
    assert!(Arc::ptr_eq(&kept[0], &old[0]) && Arc::ptr_eq(&kept[1], &old[2]));
    assert_eq!(matches(&index, "new")[0].public_name, d);
    assert!(witness.changed_since(&a) && witness.changed_since(&d));
    assert!(!witness.changed_since(&b) && !witness.changed_since(&c));
    assert_eq!(index.partition_counts(), [(a.catalog_name, R1, 3)]);
    assert!(index.remove_if_same(Some(R1), &old[2]));
    let mut empty = index.begin_round();
    prepare(&mut empty, R1, vec![]);
    publish(empty, R1);
    assert!(matches(&index, "old").is_empty() && matches(&index, "new").is_empty());
}

#[test]
fn query_removal_and_recreation_win_over_success_and_failure() {
    let x = view("mart", "x");
    for scan in [None, Some(UUID), Some([2; 16])] {
        for rebuild in [false, true] {
            let index = RewriteIndex::default();
            put(&index, candidate(&x, "initial"));
            let stale = &matches(&index, "initial")[0];
            let mut round = index.begin_round();
            let mut coverage = Coverage::default();
            if let Some(view_uuid) = scan {
                coverage.candidates.push(Candidate {
                    view_uuid,
                    ..candidate(&x, "scan")
                });
            } else {
                coverage.failed_views.insert(x.clone());
            }
            round.prepare(x.catalog_name.clone(), R1, coverage).unwrap();
            assert!(index.remove_if_same(Some(R1), stale));
            if rebuild {
                put(&index, candidate(&x, "rebuilt"));
            }
            publish(round, R1);
            assert_eq!(matches(&index, "rebuilt").len(), usize::from(rebuild));
            assert!(matches(&index, "initial").is_empty() && matches(&index, "scan").is_empty());
            let entry = Candidate {
                view_uuid: [2; 16],
                ..candidate(&x, "scan")
            };
            for _ in 0..2 {
                let previous = matches(&index, "scan");
                let mut stable = index.begin_round();
                prepare(&mut stable, R1, vec![entry.clone()]);
                publish(stable, R1);
                assert_eq!(*matches(&index, "scan")[0], entry);
                for old in previous {
                    assert!(!index.remove_if_same(Some(R1), &old));
                }
            }
        }
    }
}

#[test]
fn confirmed_drop_and_rename_invalidate_even_vacant_names_during_a_round() {
    let x = view("mart", "x");
    let y = view("mart", "y");
    for cold in [true, false] {
        let index = RewriteIndex::default();
        if !cold {
            put(&index, candidate(&x, "old"));
        }
        let mut round = index.begin_round();
        prepare(&mut round, R1, vec![candidate(&x, "scan")]);
        index.clear_if_view(Some(R1), R1, &x, UUID).unwrap();
        publish(round, R1);
        assert!(matches(&index, "scan").is_empty() && matches(&index, "old").is_empty());
        let mut second = index.begin_round();
        prepare(&mut second, R1, vec![candidate(&x, "scan")]);
        publish(second, R1);
        index.clear_if_view(Some(R1), R1, &x, [9; 16]).unwrap();
        let mut third = index.begin_round();
        prepare(
            &mut third,
            R1,
            vec![Candidate {
                view_uuid: [3; 16],
                ..candidate(&x, "stale")
            }],
        );
        assert!(index.remove_if_same(Some(R1), &matches(&index, "scan")[0]));
        let rename = index.begin_rename(Some(R1), R1, &x, UUID, &y).unwrap();
        if cold {
            put(&index, candidate(&y, "replacement"));
        }
        assert_eq!(
            rename.install_if_unchanged(Some(R1), R1, candidate(&y, "rename")),
            !cold
        );
        publish(third, R1);
        assert!(matches(&index, "stale").is_empty());
        assert_eq!(
            matches(&index, if cold { "replacement" } else { "rename" })[0].public_name,
            y
        );
    }
}

#[test]
fn replacement_during_publication_never_inherits_an_older_scan_or_retirement() {
    use CatalogStatus::*;
    let x = view("mart", "x");
    let y = view("mart", "y");
    let z = view("healthy", "z");
    for cold in [true, false] {
        for status in [Deleted, Admitted(R1), Unavailable] {
            let index = RewriteIndex::default();
            if !cold {
                put(&index, candidate(&x, "old"));
            }
            let mut round = index.begin_round();
            if status != Deleted {
                prepare(&mut round, R1, vec![candidate(&x, "stale")]);
            }
            round
                .prepare(
                    z.catalog_name.clone(),
                    R1,
                    Coverage {
                        candidates: vec![candidate(&z, "healthy")],
                        ..Default::default()
                    },
                )
                .unwrap();
            let checks = [
                (x.catalog_name.clone(), status),
                (z.catalog_name.clone(), Admitted(R1)),
            ]
            .into();
            index.write(Some(R2), R2, candidate(&y, "new")).unwrap();
            let receipt = round.publish(&checks);
            assert_eq!(
                receipt.changes[&x.catalog_name].discarded,
                status != Deleted
            );
            assert!(!receipt.changes[&x.catalog_name].retired);
            assert_eq!(matches(&index, "new")[0].public_name, y);
            assert!(
                index
                    .partition_counts()
                    .contains(&(x.catalog_name.clone(), R2, 1))
            );
            assert!(matches(&index, "stale").is_empty() && matches(&index, "old").is_empty());
            assert_eq!(matches(&index, "healthy")[0].public_name, z);
        }
    }
    let index = RewriteIndex::default();
    let mut first = index.begin_round();
    prepare(&mut first, R1, vec![candidate(&x, "scan")]);
    put(&index, candidate(&y, "local"));
    publish(first, R1);
    assert_eq!(
        matches(&index, "scan").len() + matches(&index, "local").len(),
        2
    );
    for status in [Unavailable, Deleted, Admitted(R2)] {
        put(&index, candidate(&x, "old"));
        let held = &matches(&index, "old")[0];
        let witness = index.begin_install();
        let mut round = index.begin_round();
        prepare(&mut round, R2, vec![candidate(&x, "new")]);
        let change = round
            .publish(&[(x.catalog_name.clone(), status)].into())
            .changes[&x.catalog_name];
        assert!(change.discarded);
        assert_eq!(change.retired, status != Unavailable);
        assert_eq!(witness.changed_since(&x), change.retired);
        assert_eq!(matches(&index, "old").is_empty(), change.retired);
        assert!(matches(&index, "new").is_empty());
        assert_eq!(held.public_name, x);
    }
}
