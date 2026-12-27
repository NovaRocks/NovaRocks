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

use super::super::*;

#[test]
fn mv_rewrite_annotation_uses_exact_publication_identity() {
    let publication = crate::compiler::SqlMvRewriteSelectionFacts::try_new(
        [7; 16],
        [9; 32],
        vec!["ice.db.orders".to_string()],
    )
    .unwrap();
    let selection = crate::planner::payload::MvRewriteSelection::selected(
        "display_name_is_not_identity".to_string(),
        [7; 16],
        [9; 32],
        publication.definition_revision(),
        publication.interpretation_revision(),
        std::sync::Arc::from(publication.publication_provenance()),
        Vec::new(),
        publication.publication_inputs().to_vec(),
        publication.publication_target().clone(),
    );

    let annotation = mv_rewrite_provenance_annotation(&selection).unwrap();
    assert!(annotation.starts_with(concat!(
        "v2;publication_id=07070707070707070707070707070707;",
        "definition_fingerprint=",
        "0909090909090909090909090909090909090909090909090909090909090909;",
        "publication_state_digest="
    )));
    let state_digest = annotation
        .strip_prefix(concat!(
            "v2;publication_id=07070707070707070707070707070707;",
            "definition_fingerprint=",
            "0909090909090909090909090909090909090909090909090909090909090909;",
            "publication_state_digest="
        ))
        .unwrap();
    assert_eq!(state_digest.len(), 64);
    assert!(state_digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert!(!annotation.contains("display_name_is_not_identity"));

    let other_publication = crate::compiler::SqlMvRewriteSelectionFacts::try_new(
        [7; 16],
        [9; 32],
        vec!["ice.db.other_orders".to_string()],
    )
    .unwrap();
    let other_selection = crate::planner::payload::MvRewriteSelection::selected(
        "display_name_is_not_identity".to_string(),
        [7; 16],
        [9; 32],
        other_publication.definition_revision(),
        other_publication.interpretation_revision(),
        std::sync::Arc::from(other_publication.publication_provenance()),
        Vec::new(),
        other_publication.publication_inputs().to_vec(),
        other_publication.publication_target().clone(),
    );
    assert_ne!(
        annotation,
        mv_rewrite_provenance_annotation(&other_selection).unwrap()
    );
}

#[test]
fn mv_rewrite_provenance_binds_document_revisions_occurrence_ids_and_order() {
    let publication = crate::compiler::SqlMvRewriteSelectionFacts::try_new(
        [7; 16],
        [9; 32],
        vec!["ice.db.orders".to_string()],
    )
    .unwrap();
    let input = |id| {
        crate::compiler::SqlMvRewritePublicationInput::try_new(
            crate::compiler::SqlMvRelationOccurrenceId::new(id),
            publication.publication_inputs()[0].relation().clone(),
        )
        .unwrap()
    };
    let digest = |definition, interpretation, inputs| {
        let selection = crate::planner::payload::MvRewriteSelection::selected(
            "display".to_string(),
            [7; 16],
            [9; 32],
            definition,
            interpretation,
            std::sync::Arc::from(publication.publication_provenance()),
            Vec::new(),
            inputs,
            publication.publication_target().clone(),
        );
        mv_rewrite_publication_state_digest(&selection).unwrap()
    };
    let expected = digest([11; 32], [12; 32], vec![input(7), input(42)]);
    assert_ne!(
        expected,
        digest([13; 32], [12; 32], vec![input(7), input(42)])
    );
    assert_ne!(
        expected,
        digest([11; 32], [13; 32], vec![input(7), input(42)])
    );
    assert_ne!(
        expected,
        digest([11; 32], [12; 32], vec![input(42), input(7)])
    );
    assert_ne!(
        expected,
        digest([11; 32], [12; 32], vec![input(0), input(1)])
    );
}

#[test]
fn mv_rewrite_annotation_rejects_unverified_name_only_marker() {
    let selection =
        crate::planner::payload::MvRewriteSelection::unverified("name_only".to_string());

    assert!(matches!(
        mv_rewrite_provenance_annotation(&selection),
        Err(ContractLoweringError::MissingPlannerFact {
            node: "Scan",
            fact: "MV rewrite publication identity",
        })
    ));
}
