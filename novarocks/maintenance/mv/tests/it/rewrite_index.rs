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
    ConnectorControlRuntimeId as Runtime, ConnectorInstanceId, ConnectorTableObjectId,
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
        instance_id: ConnectorInstanceId::parse(catalog).unwrap(),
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
        catalog_at_binding: "raw".into(),
        namespace_at_binding: "sales".into(),
        relation_at_binding: "orders".into(),
        qualifier_at_binding: format!("o{occurrence_id}"),
        object_id: ObjectIdentity::try_new(b"orders".to_vec()).unwrap(),
        selection: ReadSelection::Current,
        data_version: DataVersionFormat {
            provider: "iceberg".into(),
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
