// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};

use super::{PersistenceCodecError, binding_model::*, enum_value, proto, required};
use crate::persistence::identity::FieldIdentity;

pub(super) fn encode_view(value: &ViewBindingFacts) -> proto::ViewBindingFacts {
    proto::ViewBindingFacts {
        unknown_sources: value
            .unknown_sources
            .iter()
            .map(|source| proto::UnknownSource {
                occurrence_id: Some(source.occurrence_id),
                kind: Some(match source.kind {
                    UnknownSourceKind::CrossCatalog => 1,
                    UnknownSourceKind::IcebergMetadata => 2,
                    UnknownSourceKind::System => 3,
                    UnknownSourceKind::TableChanges => 4,
                    UnknownSourceKind::Unversioned => 5,
                }),
            })
            .collect(),
        policy_applied: Some(value.policy_applied),
        view_uuid: value.view_uuid.map(|uuid| uuid.to_vec()),
        reset_operation_id: value.reset_operation_id.map(|operation| operation.to_vec()),
        uses: value.uses.iter().map(encode_use).collect(),
        source_nodes: value.source_nodes.iter().map(encode_node).collect(),
    }
}

pub(super) fn decode_view(
    value: proto::ViewBindingFacts,
) -> Result<ViewBindingFacts, PersistenceCodecError> {
    Ok(ViewBindingFacts {
        unknown_sources: value
            .unknown_sources
            .into_iter()
            .map(|source| {
                Ok(UnknownSource {
                    occurrence_id: required(
                        source.occurrence_id,
                        "binding.view.unknown_source.occurrence_id",
                    )?,
                    kind: enum_value(source.kind, "binding.view.unknown_source.kind", |kind| {
                        match kind {
                            1 => Some(UnknownSourceKind::CrossCatalog),
                            2 => Some(UnknownSourceKind::IcebergMetadata),
                            3 => Some(UnknownSourceKind::System),
                            4 => Some(UnknownSourceKind::TableChanges),
                            5 => Some(UnknownSourceKind::Unversioned),
                            _ => None,
                        }
                    })?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        policy_applied: required(value.policy_applied, "binding.view.policy_applied")?,
        view_uuid: value.view_uuid.map(fixed_bytes).transpose()?,
        reset_operation_id: value.reset_operation_id.map(fixed_bytes).transpose()?,
        uses: value
            .uses
            .into_iter()
            .map(decode_use)
            .collect::<Result<_, _>>()?,
        source_nodes: value
            .source_nodes
            .into_iter()
            .map(decode_node)
            .collect::<Result<_, _>>()?,
    })
}

fn encode_use(value: &BoundFieldUse) -> proto::FieldUse {
    use BoundUseLocation as Location;

    let (location, ordinal, secondary_ordinal) = match value.location {
        Location::Output(index) => (1, Some(index), None),
        Location::Filter => (2, None, None),
        Location::GroupKey(index) => (3, Some(index), None),
        Location::Having => (4, None, None),
        Location::OrderBy(index) => (5, Some(index), None),
        Location::JoinCondition => (6, None, None),
        Location::ScalarProbe(index) => (7, Some(index), None),
        Location::RelationMarkProjection(index, projection) => (8, Some(index), Some(projection)),
        Location::RelationMarkPredicate(index) => (9, Some(index), None),
        Location::PredicateProbe(index) => (10, Some(index), None),
        Location::UnnestArgument(index) => (11, Some(index), None),
        Location::ValuesItem(index) => (12, Some(index), None),
    };
    proto::FieldUse {
        query_path: value.query_path.iter().copied().map(encode_step).collect(),
        location: Some(location),
        ordinal,
        secondary_ordinal,
        source_node: Some(value.source_node),
    }
}

fn decode_use(value: proto::FieldUse) -> Result<BoundFieldUse, PersistenceCodecError> {
    use BoundUseLocation as Location;

    let location = enum_value(value.location, "binding.view.use.location", |kind| {
        Some(match (kind, value.ordinal, value.secondary_ordinal) {
            (1, Some(index), None) => Location::Output(index),
            (2, None, None) => Location::Filter,
            (3, Some(index), None) => Location::GroupKey(index),
            (4, None, None) => Location::Having,
            (5, Some(index), None) => Location::OrderBy(index),
            (6, None, None) => Location::JoinCondition,
            (7, Some(index), None) => Location::ScalarProbe(index),
            (8, Some(index), Some(projection)) => {
                Location::RelationMarkProjection(index, projection)
            }
            (9, Some(index), None) => Location::RelationMarkPredicate(index),
            (10, Some(index), None) => Location::PredicateProbe(index),
            (11, Some(index), None) => Location::UnnestArgument(index),
            (12, Some(index), None) => Location::ValuesItem(index),
            _ => return None,
        })
    })?;
    Ok(BoundFieldUse {
        query_path: value
            .query_path
            .into_iter()
            .map(decode_step)
            .collect::<Result<_, _>>()?,
        location,
        source_node: required(value.source_node, "binding.view.use.source_node")?,
    })
}

fn encode_step(step: BoundQueryPathStep) -> proto::QueryPathStep {
    use BoundQueryPathStep as Step;

    let (kind, ordinal) = match step {
        Step::UnionLeft => (1, None),
        Step::UnionRight => (2, None),
        Step::From => (3, None),
        Step::JoinLeft => (4, None),
        Step::JoinRight => (5, None),
        Step::ScalarSubquery(index) => (6, Some(index)),
        Step::PredicateSubquery(index) => (7, Some(index)),
        Step::Cte(index) => (8, Some(index)),
    };
    proto::QueryPathStep {
        kind: Some(kind),
        ordinal,
    }
}

fn decode_step(value: proto::QueryPathStep) -> Result<BoundQueryPathStep, PersistenceCodecError> {
    use BoundQueryPathStep as Step;

    enum_value(value.kind, "binding.view.use.query_path.kind", |kind| {
        Some(match (kind, value.ordinal) {
            (1, None) => Step::UnionLeft,
            (2, None) => Step::UnionRight,
            (3, None) => Step::From,
            (4, None) => Step::JoinLeft,
            (5, None) => Step::JoinRight,
            (6, Some(index)) => Step::ScalarSubquery(index),
            (7, Some(index)) => Step::PredicateSubquery(index),
            (8, Some(index)) => Step::Cte(index),
            _ => return None,
        })
    })
}

fn encode_node(node: &BoundSourceTreeNode) -> proto::SourceTreeNode {
    use proto::source_tree_node::Source;

    let source = match node {
        BoundSourceTreeNode::Empty => Source::Empty(true),
        BoundSourceTreeNode::Field {
            occurrence_id,
            field_id_path,
        } => Source::Field(proto::SourcePathReference {
            occurrence_id: Some(*occurrence_id),
            field_id_path: field_id_path
                .iter()
                .map(|field| field.as_bytes().to_vec())
                .collect(),
        }),
        BoundSourceTreeNode::Arguments(children) => Source::Arguments(proto::SourceArguments {
            node: children.clone(),
        }),
        BoundSourceTreeNode::UnionAll([left, right]) => Source::UnionAll(proto::SourceUnionAll {
            left: Some(*left),
            right: Some(*right),
        }),
    };
    proto::SourceTreeNode {
        source: Some(source),
    }
}

fn decode_node(node: proto::SourceTreeNode) -> Result<BoundSourceTreeNode, PersistenceCodecError> {
    use proto::source_tree_node::Source;

    Ok(match required(node.source, "binding.view.source_node")? {
        Source::Empty(true) => BoundSourceTreeNode::Empty,
        Source::Empty(false) => return Err(malformed("an empty source node must be present")),
        Source::Field(field) => BoundSourceTreeNode::Field {
            occurrence_id: required(
                field.occurrence_id,
                "binding.view.source_node.occurrence_id",
            )?,
            field_id_path: field
                .field_id_path
                .into_iter()
                .map(FieldIdentity::try_new)
                .collect::<Result<_, _>>()?,
        },
        Source::Arguments(arguments) => BoundSourceTreeNode::Arguments(arguments.node),
        Source::UnionAll(union) => BoundSourceTreeNode::UnionAll([
            required(union.left, "binding.view.source_node.left")?,
            required(union.right, "binding.view.source_node.right")?,
        ]),
    })
}

pub(super) fn encode_visibility(
    value: SourceEndpointVisibility,
) -> proto::SourceEndpointVisibility {
    match value {
        SourceEndpointVisibility::Unproven => proto::SourceEndpointVisibility {
            unproven_at_publication_endpoint: Some(true),
        },
    }
}

pub(super) fn decode_visibility(
    value: proto::SourceEndpointVisibility,
) -> Result<SourceEndpointVisibility, PersistenceCodecError> {
    if value.unproven_at_publication_endpoint != Some(true) {
        return Err(malformed(
            "binding must declare unproven endpoint visibility",
        ));
    }
    Ok(SourceEndpointVisibility::Unproven)
}

pub(super) fn validate_view(
    value: &BindingDocument,
    view: &ViewBindingFacts,
) -> Result<(), PersistenceCodecError> {
    let occurrences = value
        .occurrences
        .iter()
        .map(|occurrence| (occurrence.occurrence_id, occurrence))
        .collect::<BTreeMap<_, _>>();
    if !view
        .unknown_sources
        .windows(2)
        .all(|pair| pair[0].occurrence_id < pair[1].occurrence_id)
        || view.unknown_sources.iter().any(|source| {
            source.kind != UnknownSourceKind::CrossCatalog
                && occurrences.contains_key(&source.occurrence_id)
        })
    {
        return Err(malformed("invalid binding unknown source positions"));
    }
    if !view.uses.windows(2).all(|pair| {
        (&pair[0].query_path, pair[0].location) < (&pair[1].query_path, pair[1].location)
    }) {
        return Err(malformed(
            "binding must have distinct, ordered field use addresses",
        ));
    }
    let mut nodes = BTreeSet::new();
    for (index, node) in view.source_nodes.iter().enumerate() {
        if !nodes.insert(node) || children(node).iter().any(|child| *child as usize >= index) {
            return Err(malformed(
                "binding source node is duplicated or references a later node",
            ));
        }
        match node {
            BoundSourceTreeNode::Field {
                occurrence_id,
                field_id_path,
            } => {
                let occurrence = occurrences.get(occurrence_id).ok_or_else(|| {
                    malformed("binding source leaf references an unknown occurrence")
                })?;
                if occurrence
                    .paths
                    .binary_search_by(|path| {
                        path.nodes
                            .iter()
                            .map(|node| &node.field_id)
                            .cmp(field_id_path.iter())
                    })
                    .is_err()
                {
                    return Err(malformed("binding source leaf has no declared field path"));
                }
            }
            BoundSourceTreeNode::Arguments(arguments) if arguments.is_empty() => {
                return Err(malformed(
                    "binding argument source has no original positions",
                ));
            }
            _ => {}
        }
    }
    validate_source_order(view)?;
    Ok(())
}

fn validate_source_order(view: &ViewBindingFacts) -> Result<(), PersistenceCodecError> {
    let mut next = 0;
    let mut pending = Vec::new();
    for use_ in &view.uses {
        pending.push((use_.source_node, false));
        while let Some((index, children_visited)) = pending.pop() {
            let index = index as usize;
            if index < next {
                continue;
            }
            let node = view
                .source_nodes
                .get(index)
                .ok_or_else(|| malformed("binding field use references a missing source node"))?;
            if children_visited {
                if index != next {
                    return Err(malformed(
                        "binding source nodes are not in canonical encounter order",
                    ));
                }
                next += 1;
            } else {
                pending.push((index as u32, true));
                pending.extend(children(node).iter().rev().map(|child| (*child, false)));
            }
        }
    }
    if next != view.source_nodes.len() {
        return Err(malformed("binding contains source nodes with no field use"));
    }
    Ok(())
}

fn children(node: &BoundSourceTreeNode) -> &[u32] {
    match node {
        BoundSourceTreeNode::Empty | BoundSourceTreeNode::Field { .. } => &[],
        BoundSourceTreeNode::Arguments(children) => children,
        BoundSourceTreeNode::UnionAll(children) => children,
    }
}

pub(super) fn fixed_bytes<const N: usize>(
    value: Vec<u8>,
) -> Result<[u8; N], PersistenceCodecError> {
    value
        .try_into()
        .map_err(|_| malformed("binding has an incorrectly sized identity"))
}

fn malformed(message: &str) -> PersistenceCodecError {
    PersistenceCodecError::MalformedWire(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::{
        codec::keyed::{VIEW_BINDING_FORMAT_VERSION, decode_binding, encode_binding},
        test_support::MvDocumentFixture,
    };
    use bytes::Bytes;

    fn view_binding() -> BindingDocument {
        let mut binding = MvDocumentFixture::branch_layout().binding;
        binding.occurrences[1] = crate::persistence::test_support::relation(8, 13, "o2");
        for occurrence in &mut binding.occurrences {
            occurrence.complete_name_mapping = Some(Bytes::from_static(b"full provider mapping"));
            occurrence.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
            for path in &mut occurrence.paths {
                path.read_declaration = Some(Bytes::from_static(b"provider path declaration"));
            }
        }
        let leaf = |index: usize| {
            let occurrence = &binding.occurrences[index];
            BoundSourceTreeNode::Field {
                occurrence_id: occurrence.occurrence_id,
                field_id_path: occurrence.paths[0]
                    .nodes
                    .iter()
                    .map(|node| node.field_id.clone())
                    .collect(),
            }
        };
        binding.view = Some(ViewBindingFacts {
            unknown_sources: Vec::new(),
            policy_applied: false,
            view_uuid: Some([9; 16]),
            reset_operation_id: Some([11; 16]),
            uses: vec![
                BoundFieldUse {
                    query_path: vec![],
                    location: BoundUseLocation::Output(0),
                    source_node: 2,
                },
                BoundFieldUse {
                    query_path: vec![],
                    location: BoundUseLocation::Filter,
                    source_node: 3,
                },
            ],
            source_nodes: vec![
                leaf(0),
                leaf(1),
                BoundSourceTreeNode::Arguments(vec![0, 1, 0]),
                BoundSourceTreeNode::UnionAll([0, 1]),
            ],
        });
        binding
    }

    #[test]
    fn view_binding_preserves_ordered_repeated_sources_and_separate_endpoint_facts() {
        let binding = view_binding();
        assert_eq!(binding.format_version(), VIEW_BINDING_FORMAT_VERSION);
        let encoded = encode_binding(&binding).unwrap();
        assert_eq!(decode_binding(encoded.as_bytes()).unwrap(), binding);
        let mut changed_mapping = binding.clone();
        changed_mapping.occurrences[0].complete_name_mapping =
            Some(Bytes::from_static(b"modified full provider mapping"));
        assert_eq!(
            changed_mapping.digests().resolution,
            binding.digests().resolution
        );
        assert_ne!(
            encode_binding(&changed_mapping).unwrap().revision(),
            encoded.revision()
        );
        assert_eq!(encoded.as_bytes().len(), 1357);
        assert_eq!(
            hex::encode(encoded.as_bytes()),
            include_str!("../../../../../../tests/sql/runner/library/src/mv_rest_document_graph/binding-v8-source-tree.hex")
                .lines()
                .collect::<String>()
        );
    }

    #[test]
    fn mark_use_locations_require_refresh_when_sources_move() {
        use crate::freshness::mv_read_binding_matches;
        use crate::persistence::rebuild_classification::{
            CurrentBinding, RebuildEvidence, ReplacementEvidence, classify_current_binding,
        };
        let mut published = view_binding();
        published.view.as_mut().unwrap().uses.push(BoundFieldUse {
            query_path: vec![],
            location: BoundUseLocation::RelationMarkProjection(0, 1),
            source_node: 2,
        });
        let encoded = encode_binding(&published).unwrap();
        let decoded = decode_binding(encoded.as_bytes()).unwrap();
        assert_eq!(decoded, published);
        assert!(mv_read_binding_matches(&published, &decoded));
        let mut current = decoded;
        current.view.as_mut().unwrap().uses[2].location = BoundUseLocation::ScalarProbe(0);
        let current = decode_binding(encode_binding(&current).unwrap().as_bytes()).unwrap();
        assert!(!mv_read_binding_matches(&published, &current));
        let old = RebuildEvidence {
            binding: published.digests(),
            source_mappings: crate::freshness::MvSourceMappings::from_binding(&published),
            interpretation: encoded.revision(),
            mapping: encoded.revision(),
        };
        let new = RebuildEvidence {
            binding: current.digests(),
            ..old.clone()
        };
        assert_eq!(
            classify_current_binding::<String>(old, Ok(ReplacementEvidence::Complete(new))),
            Ok(CurrentBinding::FullRefresh)
        );
    }

    #[test]
    fn view_binding_rejects_duplicate_uses_and_unobserved_leaves() {
        let binding = view_binding();
        let mut duplicate = binding.clone();
        let view = duplicate.view.as_mut().unwrap();
        view.uses.insert(1, view.uses[0].clone());
        assert!(encode_binding(&duplicate).is_err());

        let mut missing = binding.clone();
        let view = missing.view.as_mut().unwrap();
        let BoundSourceTreeNode::Field { field_id_path, .. } = &mut view.source_nodes[0] else {
            panic!("expected first source leaf");
        };
        field_id_path.clear();
        assert!(encode_binding(&missing).is_err());

        let mut unbound = binding;
        unbound.occurrences[0].paths[0].read_declaration = None;
        assert!(encode_binding(&unbound).is_err());
    }
}
