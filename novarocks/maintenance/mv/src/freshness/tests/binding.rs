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

#[test]
fn hidden_mappings_are_compared_by_occurrence_without_changing_the_new_document() {
    let mut one = occurrence(1);
    one.paths.clear();
    one.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
    let mut two = one.clone();
    two.occurrence_id = 2;
    let mut doc = BindingDocument {
        occurrences: vec![one, two],
        outputs: vec![],
        dependencies: vec![],
        aggregate_state: None,
        view: None,
    };
    let published = doc.clone();
    let old = MvSourceMappings::from_binding(&published);
    doc.occurrences[1].complete_name_mapping = Some(bytes::Bytes::from_static(b"[]"));
    let current = MvSourceMappings::from_binding(&doc);
    assert_eq!(
        old.difference(published.digests(), &current, doc.digests()),
        Some(MvIneligibleReason::BindingChanged)
    );
    assert_ne!(current, old);
    for entries in [
        vec![(1, None)],
        vec![(1, None), (1, None)],
        vec![(2, None), (1, None)],
    ] {
        assert_eq!(
            old.difference(
                published.digests(),
                &MvSourceMappings::Observed(entries),
                doc.digests()
            ),
            Some(MvIneligibleReason::BindingChanged)
        );
    }
    assert_eq!(
        old.difference(published.digests(), &old, doc.digests()),
        None
    );
    assert!(doc.occurrences[1].complete_name_mapping.is_some());
}

#[test]
fn ineligible_sources_never_receive_grace_after_analysis() {
    let policy = MvRefreshPolicy {
        grace: Some(Duration::from_secs(60)),
        when_stale: MvWhenStale::Fail,
    };
    for reason in [
        MvIneligibleReason::BindingChanged,
        MvIneligibleReason::HistoryBroken,
        MvIneligibleReason::DefinitionRejected,
        MvIneligibleReason::Unpublished,
        MvIneligibleReason::OutputChanged,
    ] {
        let freshness = MvReadFreshness::Ineligible(reason);
        assert_eq!(
            route_named_read(freshness, policy, Duration::ZERO),
            MvNamedRead::Fail
        );
        assert!(!rewrite_eligible(freshness, policy, Duration::ZERO));
    }
}

#[test]
fn read_binding_preserves_ordered_uses_branch_paths_and_the_output_contract() {
    use crate::persistence::codec::{
        BoundFieldUse, BoundQueryPathStep::*, BoundSourceTreeNode::*, BoundUseLocation,
        ViewBindingFacts,
    };
    use crate::persistence::test_support::MvDocumentFixture;

    let mut original = MvDocumentFixture::branch_layout().binding;
    for source in &mut original.occurrences {
        source.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
    }
    let source = &original.occurrences[0];
    let leaf = |path: usize| Field {
        occurrence_id: source.occurrence_id,
        field_id_path: vec![source.paths[path].nodes[0].field_id.clone()],
    };
    original.view = Some(ViewBindingFacts {
        unknown_sources: Vec::new(),
        policy_applied: false,
        view_uuid: Some([1; 16]),
        reset_operation_id: None,
        uses: vec![BoundFieldUse {
            query_path: vec![UnionLeft],
            location: BoundUseLocation::Filter,
            source_node: 2,
        }],
        source_nodes: vec![leaf(0), leaf(1), Arguments(vec![0, 1])],
    });
    assert!(mv_read_binding_matches(&original, &original));
    for change in [
        |b: &mut BindingDocument| b.view.as_mut().unwrap().uses[0].query_path[0] = UnionRight,
        |b: &mut BindingDocument| b.view.as_mut().unwrap().source_nodes[2] = Arguments(vec![1, 0]),
        |b: &mut BindingDocument| {
            let id = b.occurrences[0].paths[1].nodes[0].field_id.clone();
            let Field { field_id_path, .. } = &mut b.view.as_mut().unwrap().source_nodes[0] else {
                unreachable!()
            };
            field_id_path.push(id);
        },
        |b: &mut BindingDocument| b.occurrences[1].occurrence_id = b.occurrences[0].occurrence_id,
        |b: &mut BindingDocument| {
            b.occurrences.pop();
        },
        |b: &mut BindingDocument| b.occurrences.swap(0, 1),
        |b: &mut BindingDocument| {
            b.occurrences[0].paths[0].read_declaration = Some(bytes::Bytes::from_static(b"changed"))
        },
    ] {
        let mut current = original.clone();
        change(&mut current);
        assert_eq!(
            mv_declaration_difference(&original, &current),
            Some(MvIneligibleReason::BindingChanged)
        );
    }
    let mut current = original.clone();
    current.outputs[0].name.push('_');
    assert_eq!(
        mv_declaration_difference(&original, &current),
        Some(MvIneligibleReason::OutputChanged)
    );
}
