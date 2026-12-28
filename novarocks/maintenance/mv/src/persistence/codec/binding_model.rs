// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use bytes::Bytes;
use novarocks_connector_types::ConnectorSourceType;
use novarocks_scalar_types::CanonicalFactWriter;
use prost::Message;

use super::keyed::DataVersionFormat;
use super::{QueryDialect, SourceFieldReference};
use crate::persistence::aggregate_state::{AggregateStateBinding, AggregateStateLayoutReference};
use crate::persistence::identity::{
    DocumentRevision, FieldIdentity, ObjectIdentity, OutputIdentity,
};

/// Durable binding facts. Compact publications use this document's occurrence
/// order and data-version formats, including for historical reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindingDocument {
    pub occurrences: Vec<BindingOccurrence>,
    pub outputs: Vec<BoundOutput>,
    pub dependencies: Vec<BindingDependency>,
    pub aggregate_state: Option<AggregateStateBinding>,
    pub view: Option<ViewBindingFacts>,
}

impl BindingDocument {
    pub fn active_state_layout(&self) -> Option<AggregateStateLayoutReference> {
        self.aggregate_state.as_ref().and_then(|state| state.layout)
    }
}

/// A definition input whose freshness is unknown. Cross-catalog inputs can
/// also have a real binding and watermark at this occurrence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownSource {
    pub occurrence_id: u32,
    pub kind: UnknownSourceKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnknownSourceKind {
    CrossCatalog,
    IcebergMetadata,
    System,
    TableChanges,
    Unversioned,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewBindingFacts {
    pub unknown_sources: Vec<UnknownSource>,
    /// Provenance of the bound content, independent of definition identity.
    pub policy_applied: bool,
    pub view_uuid: Option<[u8; 16]>,
    pub reset_operation_id: Option<[u8; 16]>,
    pub uses: Vec<BoundFieldUse>,
    pub source_nodes: Vec<BoundSourceTreeNode>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundFieldUse {
    pub query_path: Vec<BoundQueryPathStep>,
    pub location: BoundUseLocation,
    pub source_node: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum BoundQueryPathStep {
    UnionLeft,
    UnionRight,
    From,
    JoinLeft,
    JoinRight,
    ScalarSubquery(u32),
    PredicateSubquery(u32),
    Cte(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum BoundUseLocation {
    Output(u32),
    Filter,
    GroupKey(u32),
    Having,
    OrderBy(u32),
    JoinCondition,
    ScalarProbe(u32),
    RelationMarkProjection(u32, u32),
    RelationMarkPredicate(u32),
    PredicateProbe(u32),
    UnnestArgument(u32),
    ValuesItem(u32),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum BoundSourceTreeNode {
    Empty,
    Field {
        occurrence_id: u32,
        field_id_path: Vec<FieldIdentity>,
    },
    Arguments(Vec<u32>),
    UnionAll([u32; 2]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceEndpointVisibility {
    /// The binding makes no positive claim about deletes at the exact endpoint in P.
    Unproven,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindingOccurrence {
    pub occurrence_id: u32,
    pub catalog_at_binding: String,
    pub namespace_at_binding: String,
    pub relation_at_binding: String,
    pub qualifier_at_binding: String,
    pub object_id: ObjectIdentity,
    pub selection: ReadSelection,
    pub data_version: DataVersionFormat,
    pub facts: SourceBindingFacts,
    pub paths: Vec<BoundSourcePath>,
    pub complete_name_mapping: Option<Bytes>,
    pub endpoint_visibility: Option<SourceEndpointVisibility>,
}

/// Exact bytes from SQL (B1) and the connector (A1 through A4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceBindingFacts {
    pub occurrence: Bytes,
    pub object: Bytes,
    pub field_paths: Bytes,
    pub field_types: Bytes,
    pub read_declarations: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadSelection {
    Current,
    Snapshot,
    Branch,
    Tag,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundSourcePath {
    pub nodes: Vec<BoundSourceNode>,
    pub leaf_type: ConnectorSourceType,
    pub whole_subtree: bool,
    pub read_declaration: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundSourceNode {
    pub field_id: FieldIdentity,
    /// Diagnostic name from the same resolved path. It does not enter A2 or A3.
    pub name_at_binding: String,
    pub required: bool,
    pub kind: SourceNodeKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceNodeKind {
    Scalar,
    Struct,
    List,
    Map,
}

impl BindingOccurrence {
    pub fn contains_field(&self, id: &FieldIdentity) -> bool {
        self.paths
            .iter()
            .any(|path| path.nodes.iter().any(|node| &node.field_id == id))
    }
}

/// The binding's original SQL value identity with the statement's output placement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundOutput {
    pub ordinal: u32,
    pub name: String,
    pub logical_type_identity: Bytes,
    pub source_fields: Vec<SourceFieldReference>,
}

impl BoundOutput {
    pub fn identity(&self) -> OutputIdentity {
        output_identity(self.ordinal, &self.logical_type_identity)
    }
}

pub(crate) fn output_identity(ordinal: u32, logical_type_identity: &[u8]) -> OutputIdentity {
    let mut fact = CanonicalFactWriter::new("novarocks.mv.output-identity", 1);
    fact.u32(ordinal);
    fact.bytes(logical_type_identity);
    OutputIdentity::try_new(
        DocumentRevision::from_canonical_bytes(&fact.finish())
            .as_bytes()
            .to_vec(),
    )
    .expect("a fixed-size output digest is a valid opaque identity")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindingDependency {
    View {
        identity: Bytes,
        depth: u32,
        exact_declaration: Bytes,
        iceberg_version: Option<([u8; 16], i32)>,
        dialect: QueryDialect,
        canonical: Bytes,
    },
    NestedMv {
        object_id: ObjectIdentity,
        definition_revision: DocumentRevision,
        dialect: QueryDialect,
        canonical: Bytes,
    },
    NestedMvView {
        object_id: ObjectIdentity,
        view_uuid: [u8; 16],
        version_id: i32,
        dialect: QueryDialect,
        canonical: Bytes,
    },
}

impl BindingDependency {
    pub fn canonical_bytes(&self) -> &[u8] {
        match self {
            Self::View { canonical, .. }
            | Self::NestedMv { canonical, .. }
            | Self::NestedMvView { canonical, .. } => canonical,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BindingDigests {
    pub resolution: DocumentRevision,
    pub dependencies: DocumentRevision,
    pub outputs: DocumentRevision,
}

impl BindingDocument {
    /// The private definition revision binds B's interpretation across the
    /// first publication's assignment of the public view UUID.
    pub fn view_definition_revision(&self) -> Option<DocumentRevision> {
        let view = self.view.as_ref()?;
        let digests = self.digests();
        let mut fact = CanonicalFactWriter::new("novarocks.mv.view-definition-revision", 1);
        for digest in [digests.resolution, digests.dependencies, digests.outputs] {
            fact.bytes(digest.as_bytes());
        }
        fact.boolean(view.reset_operation_id.is_some());
        if let Some(operation) = view.reset_operation_id {
            fact.bytes(&operation);
        }
        Some(DocumentRevision::from_canonical_bytes(&fact.finish()))
    }

    pub fn digests(&self) -> BindingDigests {
        let mut resolution = CanonicalFactWriter::new(
            "novarocks.mv.binding-resolution",
            if self.view.is_some() { 2 } else { 1 },
        );
        resolution.sequence(self.occurrences.len());
        for item in &self.occurrences {
            for fact in [
                &item.facts.occurrence,
                &item.facts.object,
                &item.facts.field_paths,
                &item.facts.field_types,
            ] {
                resolution.bytes(fact);
            }
            if self.view.is_some() {
                resolution.sequence(item.paths.len());
                for path in &item.paths {
                    resolution.boolean(path.read_declaration.is_some());
                    if let Some(declaration) = &path.read_declaration {
                        resolution.bytes(declaration);
                    }
                }
            } else {
                resolution.bytes(&item.facts.read_declarations);
            }
        }
        if let Some(view) = &self.view {
            // The root, full mapping and endpoint evidence participate in the
            // document revision. Changing a source snapshot alone does not
            // change the resolution of expressions.
            let mut sources = super::binding_v4::encode_view(view);
            sources.policy_applied = None;
            sources.view_uuid = None;
            sources.reset_operation_id = None;
            resolution.bytes(&sources.encode_to_vec());
        }

        let mut dependencies = CanonicalFactWriter::new("novarocks.mv.binding-dependencies", 1);
        dependencies.sequence(self.dependencies.len());
        for item in &self.dependencies {
            dependencies.bytes(item.canonical_bytes());
        }

        let mut outputs = CanonicalFactWriter::new("novarocks.mv.binding-outputs", 1);
        outputs.sequence(self.outputs.len());
        for item in &self.outputs {
            outputs.u32(item.ordinal);
            outputs.text(&item.name);
            outputs.bytes(&item.logical_type_identity);
        }

        BindingDigests {
            resolution: DocumentRevision::from_canonical_bytes(&resolution.finish()),
            dependencies: DocumentRevision::from_canonical_bytes(&dependencies.finish()),
            outputs: DocumentRevision::from_canonical_bytes(&outputs.finish()),
        }
    }
}
