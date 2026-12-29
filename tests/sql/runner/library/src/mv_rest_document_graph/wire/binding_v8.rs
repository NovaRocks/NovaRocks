// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Structural B8 reads used by the independent lake graph oracle.

use super::{Cursor, Field, Occurrence, proto, required};
use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug)]
pub(in crate::mv_rest_document_graph) struct ViewBinding<'a> {
    pub policy_applied: bool,
    pub unknown_sources: Vec<(u32, u32)>,
    pub view_uuid: Option<[u8; 16]>,
    pub reset_operation_id: Option<[u8; 16]>,
    pub uses: Vec<FieldUse>,
    pub source_nodes: Vec<SourceNode<'a>>,
}

#[derive(Debug)]
pub(in crate::mv_rest_document_graph) struct FieldUse {
    pub query_path: Vec<(u32, Option<u32>)>,
    pub location: (u32, Option<u32>, Option<u32>),
    pub source_node: u32,
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::mv_rest_document_graph) enum SourceNode<'a> {
    Empty,
    Field {
        occurrence: u32,
        path: Vec<&'a [u8]>,
    },
    Arguments(Vec<u32>),
    UnionAll([u32; 2]),
}

impl SourceNode<'_> {
    fn children(&self) -> &[u32] {
        match self {
            Self::Empty | Self::Field { .. } => &[],
            Self::Arguments(children) => children,
            Self::UnionAll(children) => children,
        }
    }
}

#[derive(Debug)]
pub(super) struct ReadPath<'a> {
    pub fields: Vec<&'a [u8]>,
    pub declaration: &'a [u8],
}

#[derive(Debug)]
pub(in crate::mv_rest_document_graph) struct UnprovenAtPublicationEndpoint;

pub(super) fn view_binding<'a>(
    data: &'a [u8],
    occurrences: &[Occurrence<'a>],
    resolution: Resolution,
    expected_digest: &[u8],
) -> Result<ViewBinding<'a>> {
    let fields = proto(
        data,
        &[(2, 2), (3, 2), (4, 2), (5, 2), (6, 0), (7, 2)],
        &[4, 5, 7],
    )?;
    let policy_applied = match uint(&fields, 6)? {
        0 => false,
        1 => true,
        _ => bail!("invalid B8 policy marker"),
    };
    let uses = fields
        .iter()
        .filter(|(tag, _)| *tag == 4)
        .map(|(_, field)| field_use(field.bytes()?))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        uses.windows(2).all(|pair| {
            (&pair[0].query_path, pair[0].location) < (&pair[1].query_path, pair[1].location)
        }),
        "B8 use addresses are duplicated or out of order"
    );
    let source_nodes = fields
        .iter()
        .filter(|(tag, _)| *tag == 5)
        .map(|(_, field)| source_node(field.bytes()?))
        .collect::<Result<Vec<_>>>()?;
    check_sources(&source_nodes, &uses, occurrences)?;
    let mut unknown_sources = Vec::new();
    for (_, source) in fields.iter().filter(|(tag, _)| *tag == 7) {
        let source = proto(source.bytes()?, &[(1, 0), (2, 0)], &[])?;
        let id = uint(&source, 1)?;
        let kind = uint(&source, 2)?;
        ensure!(
            (1..=5).contains(&kind)
                && (kind == 1 || occurrences.iter().all(|known| known.id != id))
                && unknown_sources
                    .last()
                    .is_none_or(|&(previous, _)| previous < id),
            "invalid B8 unknown source"
        );
        unknown_sources.push((id, kind));
    }
    // The digest includes fields 4, 5 and 7, excluding publication
    // provenance and public identity even when there are no field uses.
    let mut cursor = Cursor::new(data);
    let mut source_wire = Vec::new();
    while cursor.position < data.len() {
        let start = cursor.position;
        let tag = cursor.varint()? >> 3;
        let value = cursor.varint()?;
        if tag != 6 {
            cursor.take(usize::try_from(value)?)?;
        }
        if matches!(tag, 4 | 5 | 7) {
            source_wire.extend_from_slice(&data[start..cursor.position]);
        }
    }
    ensure!(
        resolution.digest(&source_wire).as_slice() == expected_digest,
        "B8 resolution digest differs from its typed sources"
    );
    Ok(ViewBinding {
        unknown_sources,
        policy_applied,
        view_uuid: optional_bytes(&fields, 2)?
            .map(TryInto::try_into)
            .transpose()?,
        reset_operation_id: optional_bytes(&fields, 3)?
            .map(TryInto::try_into)
            .transpose()?,
        uses,
        source_nodes,
    })
}

fn optional_uint(fields: &[(u32, Field<'_>)], tag: u32) -> Result<Option<u32>> {
    fields
        .iter()
        .find(|(number, _)| *number == tag)
        .map(|(_, field)| Ok(u32::try_from(field.int()?)?))
        .transpose()
}

fn uint(fields: &[(u32, Field<'_>)], tag: u32) -> Result<u32> {
    optional_uint(fields, tag)?.with_context(|| format!("missing B8 protobuf integer {tag}"))
}

pub(super) fn optional_bytes<'a>(
    fields: &[(u32, Field<'a>)],
    tag: u32,
) -> Result<Option<&'a [u8]>> {
    fields
        .iter()
        .find(|(number, _)| *number == tag)
        .map(|(_, field)| field.bytes())
        .transpose()
}

fn field_use(raw: &[u8]) -> Result<FieldUse> {
    let fields = proto(raw, &[(1, 2), (2, 0), (3, 0), (4, 0), (5, 0)], &[1])?;
    let query_path = fields
        .iter()
        .filter(|(tag, _)| *tag == 1)
        .map(|(_, step)| {
            let step = proto(step.bytes()?, &[(1, 0), (2, 0)], &[])?;
            let kind = uint(&step, 1)?;
            let ordinal = optional_uint(&step, 2)?;
            ensure!(
                matches!((kind, ordinal), (1..=5, None) | (6..=8, Some(_))),
                "B8 query path is not a known addressed step"
            );
            Ok((kind, ordinal))
        })
        .collect::<Result<Vec<_>>>()?;
    let location = (
        uint(&fields, 2)?,
        optional_uint(&fields, 3)?,
        optional_uint(&fields, 4)?,
    );
    ensure!(
        matches!(
            location,
            (1 | 3 | 5 | 7 | 9..=12, Some(_), None)
                | (2 | 4 | 6, None, None)
                | (8, Some(_), Some(_))
        ),
        "B8 use location has an invalid ordinal shape"
    );
    Ok(FieldUse {
        query_path,
        location,
        source_node: uint(&fields, 5)?,
    })
}

fn source_node(raw: &[u8]) -> Result<SourceNode<'_>> {
    let fields = proto(raw, &[(1, 0), (2, 2), (3, 2), (4, 2)], &[])?;
    Ok(match fields.as_slice() {
        [(1, Field::Int(1))] => SourceNode::Empty,
        [(2, Field::Bytes(raw))] => {
            let field = proto(raw, &[(1, 0), (2, 2)], &[2])?;
            let path = field
                .iter()
                .filter(|(tag, _)| *tag == 2)
                .map(|(_, id)| id.bytes())
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                !path.is_empty() && path.iter().all(|id| !id.is_empty()),
                "B8 source field has an empty path or component"
            );
            SourceNode::Field {
                occurrence: uint(&field, 1)?,
                path,
            }
        }
        [(3, Field::Bytes(raw))] => {
            let arguments = proto(raw, &[(1, 2)], &[])?;
            let mut packed = Cursor::new(required(&arguments, 1)?);
            let mut nodes = Vec::new();
            while packed.position < packed.raw.len() {
                nodes.push(u32::try_from(packed.varint()?)?);
            }
            ensure!(!nodes.is_empty(), "B8 arguments have no positions");
            SourceNode::Arguments(nodes)
        }
        [(4, Field::Bytes(raw))] => {
            let union = proto(raw, &[(1, 0), (2, 0)], &[])?;
            SourceNode::UnionAll([uint(&union, 1)?, uint(&union, 2)?])
        }
        _ => bail!("B8 source node must have one known content shape"),
    })
}

fn check_sources(
    nodes: &[SourceNode<'_>],
    uses: &[FieldUse],
    occurrences: &[Occurrence<'_>],
) -> Result<()> {
    let occurrences = occurrences
        .iter()
        .map(|value| (value.id, &value.read_paths))
        .collect::<BTreeMap<_, _>>();
    let mut interned = BTreeSet::new();
    for (ordinal, node) in nodes.iter().enumerate() {
        ensure!(
            interned.insert(node),
            "B8 contains a duplicate interned source node"
        );
        ensure!(
            node.children()
                .iter()
                .all(|child| (*child as usize) < ordinal),
            "B8 source node has a later or recursive edge"
        );
        if let SourceNode::Field { occurrence, path } = node {
            let candidates = occurrences
                .get(occurrence)
                .context("B8 leaves name another occurrence")?;
            ensure!(
                candidates
                    .iter()
                    .filter(|declared| declared.fields == *path)
                    .count()
                    == 1,
                "B8 leaf does not resolve to one exact Connector field path"
            );
        }
    }
    let mut next = 0usize;
    let mut stack = Vec::new();
    for use_ in uses {
        stack.push((use_.source_node as usize, false));
        while let Some((index, completed)) = stack.pop() {
            if index < next {
                continue;
            }
            let node = nodes.get(index).context("B8 use has no source node")?;
            if completed {
                ensure!(
                    index == next,
                    "B8 source nodes violate ordered first postorder"
                );
                next += 1;
            } else {
                stack.push((index, true));
                stack.extend(
                    node.children()
                        .iter()
                        .rev()
                        .map(|child| (*child as usize, false)),
                );
            }
        }
    }
    ensure!(next == nodes.len(), "B8 has unreachable source nodes");
    Ok(())
}

pub(super) fn read_path(raw: &[u8]) -> Result<ReadPath<'_>> {
    let fields = proto(raw, &[(1, 2), (2, 2), (3, 0), (4, 2)], &[1])?;
    let names = fields
        .iter()
        .filter(|(tag, _)| *tag == 1)
        .map(|(_, node)| {
            let node = proto(node.bytes()?, &[(1, 2), (2, 0), (3, 0), (4, 2)], &[])?;
            let id = required(&node, 1)?;
            let name = std::str::from_utf8(required(&node, 4)?)?;
            ensure!(
                !id.is_empty()
                    && !name.is_empty()
                    && uint(&node, 2)? <= 1
                    && (1..=4).contains(&uint(&node, 3)?),
                "B8 path contains invalid structural field facts"
            );
            Ok(id)
        })
        .collect::<Result<Vec<_>>>()?;
    let whole_subtree = uint(&fields, 3)?;
    let declaration = required(&fields, 4)?;
    ensure!(
        !names.is_empty()
            && !required(&fields, 2)?.is_empty()
            && !declaration.is_empty()
            && whole_subtree <= 1,
        "invalid B8 path or Connector read declaration"
    );
    Ok(ReadPath {
        fields: names,
        declaration,
    })
}

pub(super) fn visibility(raw: &[u8]) -> Result<UnprovenAtPublicationEndpoint> {
    let fields = proto(raw, &[(3, 0)], &[])?;
    ensure!(
        matches!(fields.as_slice(), [(3, Field::Int(1))]),
        "B8 visibility is missing its static publication-endpoint marker"
    );
    Ok(UnprovenAtPublicationEndpoint)
}

/// Independent ordered resolution digest, computed from observed source facts.
pub(super) struct Resolution(Sha256);

impl Resolution {
    pub(super) fn new(occurrences: usize) -> Self {
        let mut value = Self(Sha256::new());
        value.bytes(b"novarocks.mv.binding-resolution");
        value.0.update(3u32.to_be_bytes());
        value.count(occurrences);
        value
    }

    pub(super) fn occurrence(
        &mut self,
        selection: &[u8],
        path: &[u32],
        facts: [&[u8]; 4],
        paths: &[ReadPath<'_>],
    ) {
        self.bytes(selection);
        self.count(path.len());
        for index in path {
            self.0.update(index.to_be_bytes());
        }
        for fact in facts {
            self.bytes(fact);
        }
        self.count(paths.len());
        for path in paths {
            // V4 requires this Connector read declaration to be present.
            self.0.update([1]);
            self.bytes(path.declaration);
        }
    }

    fn digest(mut self, source_wire: &[u8]) -> [u8; 32] {
        self.bytes(source_wire);
        self.0.finalize().into()
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.count(bytes.len());
        self.0.update(bytes);
    }

    fn count(&mut self, len: usize) {
        self.0.update((len as u64).to_be_bytes());
    }
}
