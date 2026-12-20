// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Numerical contributions of the original package Type decoder. No control,
//! scope, datatype grammar, allocation grant or independent budget is owned.

use super::{
    PackageTypeGraphFacts, PackageTypeProjectionFacts, PackageTypeProjectionLimits, TypeCodecError,
    graph::Node,
};
use crate::{btree_resources_v2 as btree, resource_source_model::LOCKED_FAMILY};
use arrow::datatypes::{DataType, Field};
use novarocks_proto::{physical_type_v2 as wire, plan};
use novarocks_scalar_types::{
    CompileControlError, FunctionValueType, NR_LOGICAL_TYPE_KEY,
    owned_resources::{arrow_metadata, hashmap, layout},
};
use std::{alloc::Layout, sync::Arc};
use wire::carrier_type_definition::Kind;

type E = TypeCodecError;
fn add(a: usize, b: usize) -> Result<usize, CompileControlError> {
    a.checked_add(b)
        .ok_or(CompileControlError::ResourceExhausted)
}
fn mul(a: usize, b: usize) -> Result<usize, CompileControlError> {
    a.checked_mul(b)
        .ok_or(CompileControlError::ResourceExhausted)
}
fn array<T>(n: usize) -> Result<Layout, E> {
    Layout::array::<T>(n).map_err(|_| CompileControlError::ResourceExhausted.into())
}
fn tree_error(e: btree::BTreeResourceError) -> E {
    match e {
        btree::BTreeResourceError::Arithmetic(_) => CompileControlError::ResourceExhausted.into(),
        btree::BTreeResourceError::SourceModel(s) => E::ResourceSource(s),
    }
}
fn hash_error(e: hashmap::HashMapResourceError) -> E {
    match e {
        hashmap::HashMapResourceError::Arithmetic(_) => {
            CompileControlError::ResourceExhausted.into()
        }
        hashmap::HashMapResourceError::SourceModel(s) => E::ResourceSource(s),
    }
}
fn arc(payload: Layout) -> Result<Layout, E> {
    layout::arc_layout(payload).map_err(|e| match e {
        layout::LayoutResourceError::SourceModel => {
            E::ResourceSource("type decoder Arc source model drift")
        }
        _ => CompileControlError::ResourceExhausted.into(),
    })
}

pub(super) struct TypeDecodeModel {
    source: usize,
    scoped_entities: bool,
    entity_bytes: usize,
    field_count: usize,
    definitions: usize,
    expanded: usize,
    strings: usize,
    requests: usize,
    bytes: usize,
    work: usize,
    lookup: usize,
    metadata_table_bytes: usize,
    metadata_entries: usize,
    graph: PackageTypeGraphFacts,
}
impl TypeDecodeModel {
    pub(super) fn request(
        &mut self,
        allocation: Layout,
        count: usize,
    ) -> Result<(), CompileControlError> {
        if allocation.size() == 0 || count == 0 {
            return Ok(());
        }
        let bytes = mul(allocation.size(), count)?;
        self.requests = add(self.requests, count)?;
        self.bytes = add(self.bytes, bytes)?;
        // Actual initialization/movement and abort cleanup of admitted backing.
        // Library interiors remain opaque; this is not cooperative work.
        self.work = add(self.work, Self::request_work_upper(allocation, count)?)?;
        Ok(())
    }
    /// The original request contributor's initialization/movement and abort
    /// cleanup law, also used by a funding-only forecast of those requests.
    pub(super) fn request_work_upper(
        allocation: Layout,
        count: usize,
    ) -> Result<usize, CompileControlError> {
        add(mul(mul(allocation.size(), count)?, 4)?, mul(count, 128)?)
    }
    /// Numeric projection only: per graph vertex, at most six original BTree
    /// lookups (child count, physical summary/kind, cache child kind/count,
    /// cache summary) plus at most 128 scalar/Layout checked operations in
    /// the finite scope/retention/cache branches. No source-byte walk or
    /// cooperative callback is represented by this opaque arithmetic bound.
    pub(super) fn funding_projection_work(
        nodes: usize,
        future_requests: usize,
    ) -> Result<usize, E> {
        let lookup = btree::lookup_work_typed(nodes).map_err(tree_error)?;
        // Each forecast request also has its own bounded checked/Layout
        // arithmetic. This is separate from real allocation cleanup work.
        add(
            mul(nodes, add(mul(lookup, 6)?, 128)?)?,
            mul(future_requests, 128)?,
        )
        .map_err(Into::into)
    }
    /// Classify already-known final Field requests before the first parent
    /// gate. Numerical totals remain the one original model; the parent only
    /// reserves the non-entity remainder while each entity uses its own scope.
    pub(super) fn enable_entity_scopes(&mut self) -> Result<(), E> {
        if !self.scoped_entities {
            self.entity_bytes = add(
                self.entity_bytes,
                mul(Self::field_arc()?.size(), self.field_count)?,
            )?;
            self.scoped_entities = true;
        }
        Ok(())
    }
    /// Work actually observed by the canonical cached-layout constructor.
    /// It inspects execution shape/parameters, never whole source attributes.
    pub(super) fn layout_cache_work(&mut self, units: usize) -> Result<(), CompileControlError> {
        self.work = add(self.work, units)?;
        Ok(())
    }

    pub(super) fn entity_bytes(&self) -> usize {
        self.entity_bytes
    }
    pub(super) fn entity_request(
        &mut self,
        layout: Layout,
        count: usize,
    ) -> Result<(), CompileControlError> {
        self.request(layout, count)?;
        if self.scoped_entities {
            self.entity_bytes = add(self.entity_bytes, mul(layout.size(), count)?)?;
        }
        Ok(())
    }
    fn field_arc() -> Result<Layout, E> {
        arc(Layout::new::<Field>())
    }
    fn dictionary_bytes(boxes: usize) -> Result<usize, E> {
        Ok(array::<DataType>(boxes)?.size())
    }
    /// The same final carrier allocation used by the original numerical
    /// contributor and the actual scoped constructor. Temporary Vecs remain
    /// outside this footprint, even when Arrow consumes them into an Arc.
    fn carrier_backing(kind: &Kind) -> Result<Option<Layout>, E> {
        Ok(match kind {
            Kind::StructType(fields) => Some(arc(array::<Arc<Field>>(fields.field_ids.len())?)?),
            Kind::UnionType(fields) => Some(arc(array::<(i8, Arc<Field>)>(fields.fields.len())?)?),
            Kind::Timestamp(timestamp) => timestamp
                .timezone
                .as_ref()
                .map(|zone| arc(array::<u8>(zone.len())?))
                .transpose()?,
            _ => None,
        })
    }
    pub(super) fn carrier_entity_upper(kind: &Kind, boxes: usize) -> Result<usize, E> {
        add(
            Self::carrier_backing(kind)?.map_or(0, |layout| layout.size()),
            Self::dictionary_bytes(boxes)?,
        )
        .map_err(Into::into)
    }
    pub(super) fn field_entity_upper(
        field: &wire::FieldDefinition,
        metadata: &[plan::ArrowFieldMetadataEntry],
        boxes: usize,
    ) -> Result<usize, E> {
        let mut bytes = add(Self::field_arc()?.size(), field.name.len())?;
        let retained =
            arrow_metadata::retained_backing_upper_bound(metadata.len()).map_err(tree_error)?;
        bytes = add(bytes, retained)?;
        for entry in metadata {
            bytes = add(bytes, add(entry.key.len(), entry.value.len())?)?;
        }
        add(bytes, Self::dictionary_bytes(boxes)?).map_err(Into::into)
    }
    fn tree<K, V>(&mut self, n: usize, searches: usize) -> Result<(), E> {
        let facts = btree::insertion_only::<K, V>(n).map_err(tree_error)?;
        self.requests = add(self.requests, facts.allocation_requests_upper_bound)?;
        self.bytes = add(self.bytes, facts.request_bytes_upper_bound)?;
        self.work = add(self.work, mul(facts.cumulative_work_upper_bound, searches)?)?;
        self.work = add(self.work, mul(facts.request_bytes_upper_bound, 4)?)?;
        Ok(())
    }
    fn string(&mut self, bytes: usize) -> Result<(), E> {
        self.strings = add(self.strings, bytes)?;
        self.entity_request(array::<u8>(bytes)?, 1)?;
        self.work = add(self.work, add(64, mul(bytes, 8)?)?)?;
        Ok(())
    }
    /// The summary is the caller's real topology value.
    /// All known maps/scratch/Field Arcs are admitted before any source walk.
    pub(super) fn new<Summary>(table: &wire::TypeTable, source: usize) -> Result<Self, E> {
        if !LOCKED_FAMILY {
            return Err(E::ResourceSource("type decoder library source model drift"));
        }
        let vertices = add(table.carriers.len(), table.fields.len())?;
        let definitions = add(
            add(vertices, table.value_types.len())?,
            table.logical_types.len(),
        )?;
        let mut model = Self {
            source,
            scoped_entities: false,
            entity_bytes: 0,
            field_count: table.fields.len(),
            definitions,
            expanded: 0,
            strings: 0,
            requests: 0,
            bytes: 0,
            work: 256,
            lookup: btree::lookup_work_typed(vertices.max(table.value_types.len()))
                .map_err(tree_error)?,
            metadata_table_bytes: 0,
            metadata_entries: 0,
            graph: PackageTypeGraphFacts::default(),
        };
        model.tree::<u32, super::Materialized<DataType>>(table.carriers.len(), 1)?;
        model.tree::<u32, super::Materialized<Arc<Field>>>(table.fields.len(), 1)?;
        model.tree::<u32, FunctionValueType>(table.value_types.len(), 1)?;
        model.tree::<u32, FunctionValueType>(
            table
                .fields
                .iter()
                .filter(|field| field.value_binding_id.is_some())
                .count(),
            1,
        )?;
        model.tree::<u32, ()>(table.value_types.len(), 1)?;
        model.tree::<Node, Summary>(vertices, 1)?;
        // Active entries retain false; no removal/rebuild allocation exists.
        model.tree::<Node, bool>(vertices, 2)?;
        model.request(array::<Node>(vertices)?, 1)?;
        model.request(Self::field_arc()?, table.fields.len())?;
        // Same original package Field namespace's weak origin records. These
        // are pre-admitted before their Vec and final Arc slice publication.
        type Loan =
            novarocks_scalar_types::owned_resources::metadata_materialization::MetadataFieldLoan;
        model.request(array::<Loan>(table.fields.len())?, 2)?;
        model.request(arc(array::<Loan>(table.fields.len())?)?, 1)?;
        // The closed writer-law or logical-enum diagnostic fits one text payload.
        model.request(array::<u8>(128)?, 1)?;
        // Actual profile sparse lookups and Map edge-role verification are
        // part of the existing topology pass, before any Arrow materialization.
        model.work = add(
            model.work,
            add(
                mul(definitions, add(512, mul(model.lookup, 16)?)?)?,
                mul(source, 16)?,
            )?,
        )?;
        Ok(model)
    }
    /// Standalone source graphs own their two actual sparse DTO indexes.
    /// Package graphs already observe these through their borrowed graph author.
    pub(super) fn source_indexes(&mut self, table: &wire::TypeTable) -> Result<(), E> {
        self.tree::<u32, &wire::CarrierTypeDefinition>(table.carriers.len(), 1)?;
        self.tree::<u32, &wire::FieldDefinition>(table.fields.len(), 1)?;
        Ok(())
    }
    pub(super) fn source_facts_work(&mut self, count: usize) -> Result<(), E> {
        let levels = if count <= 1 {
            1
        } else {
            usize::BITS as usize - count.leading_zeros() as usize
        };
        self.work = add(self.work, mul(count, add(mul(levels, 8)?, 16)?)?)?;
        Ok(())
    }
    /// Replace the same prepared graph contribution, including its real
    /// retained scratch/inline coexistence. The original source B is not added.
    pub(super) fn graph(
        &mut self,
        facts: PackageTypeGraphFacts,
    ) -> Result<(), CompileControlError> {
        if facts.definition_count != self.definitions {
            return Err(CompileControlError::ResourceExhausted);
        }
        self.graph = facts;
        Ok(())
    }
    pub(super) fn carrier(&mut self, kind: &Kind) -> Result<(), E> {
        self.work = add(self.work, add(256, mul(self.lookup, 4)?)?)?;
        match kind {
            Kind::StructType(fields) => {
                let n = fields.field_ids.len();
                self.request(array::<Arc<Field>>(n)?, 1)?;
                self.entity_request(
                    Self::carrier_backing(kind)?
                        .ok_or(E::ResourceSource("Struct backing model drift"))?,
                    1,
                )?;
                self.work = add(self.work, mul(n, add(256, mul(self.lookup, 4)?)?)?)?;
            }
            Kind::UnionType(fields) => {
                let n = fields.fields.len();
                self.request(array::<i8>(n)?, 1)?;
                self.request(array::<Arc<Field>>(n)?, 1)?;
                self.request(array::<(i8, Arc<Field>)>(n)?, 1)?;
                self.entity_request(
                    Self::carrier_backing(kind)?
                        .ok_or(E::ResourceSource("Union backing model drift"))?,
                    1,
                )?;
                self.work = add(self.work, mul(n, add(512, mul(self.lookup, 4)?)?)?)?;
            }
            Kind::Timestamp(timestamp) => {
                if let Some(zone) = &timestamp.timezone {
                    self.strings = add(self.strings, zone.len())?;
                    self.entity_request(
                        Self::carrier_backing(kind)?
                            .ok_or(E::ResourceSource("Timestamp backing model drift"))?,
                        1,
                    )?;
                    self.work = add(self.work, add(128, mul(zone.len(), 8)?)?)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    pub(super) fn field(&mut self, field: &wire::FieldDefinition) -> Result<(), E> {
        self.field_header(field)
    }
    pub(super) fn field_header(&mut self, field: &wire::FieldDefinition) -> Result<(), E> {
        self.string(field.name.len())
    }
    pub(super) fn field_metadata(
        &mut self,
        metadata: &[plan::ArrowFieldMetadataEntry],
    ) -> Result<(), E> {
        let entries = metadata.len();
        let mut key_bytes = 0usize;
        let mut max_key_bytes = 0usize;
        for entry in metadata {
            key_bytes = add(key_bytes, entry.key.len())?;
            max_key_bytes = max_key_bytes.max(entry.key.len());
        }

        let table = hashmap::entry_layout::<String, String>(entries).map_err(hash_error)?;
        self.metadata_table_bytes = self.metadata_table_bytes.max(table.size());
        self.metadata_entries = self.metadata_entries.max(entries);
        // The temporary table is consumed before the shared Metadata escapes.
        self.request(table, 1)?;
        let conversion =
            arrow_metadata::hashmap_conversion_requests(entries).map_err(tree_error)?;
        self.entity_request(conversion.entry, conversion.entries)?;
        if let Some(map) = conversion.map_arc {
            self.entity_request(map, 1)?;
        }
        self.work = add(
            self.work,
            arrow_metadata::hashmap_conversion_work_upper_bound(entries, max_key_bytes)
                .map_err(tree_error)?,
        )?;
        self.work = add(
            self.work,
            hashmap::fresh_string_table_work_upper_bound(entries, key_bytes, max_key_bytes)
                .map_err(hash_error)?,
        )?;
        self.work = add(
            self.work,
            hashmap::source_iterator_work_upper_bound(table.size(), entries).map_err(hash_error)?,
        )?;
        self.work = add(self.work, add(256, mul(self.lookup, 4)?)?)?;
        Ok(())
    }
    pub(super) fn entry(&mut self, entry: &plan::ArrowFieldMetadataEntry) -> Result<(), E> {
        self.string(entry.key.len())?;
        self.string(entry.value.len())?;
        // Sole ordered-key comparison reads at most the original two strings.
        self.work = add(self.work, add(128, mul(entry.key.len(), 4)?)?)?;
        Ok(())
    }
    /// Every C/F/V unfolded contribution, with actual Dictionary clone/own
    /// Boxes separately counted by the original decoder's topology summary.
    pub(super) fn expanded(
        &mut self,
        nodes: usize,
        dictionary_boxes: usize,
    ) -> Result<(), CompileControlError> {
        self.expanded = add(self.expanded, nodes)?;
        self.work = add(self.work, mul(nodes, add(256, mul(self.lookup, 8)?)?)?)?;
        self.entity_request(Layout::new::<DataType>(), dictionary_boxes)?;
        Ok(())
    }
    /// Validate against actual metadata records and key comparisons.
    fn metadata_validation(&mut self, visits: usize) -> Result<(), E> {
        let key = NR_LOGICAL_TYPE_KEY.len();
        let lookup = hashmap::string_operations_work_upper_bound(
            self.metadata_entries,
            visits,
            mul(visits, key)?,
            key,
        )
        .map_err(hash_error)?;
        let iteration = hashmap::source_iterator_work_upper_bound(
            self.metadata_table_bytes,
            self.metadata_entries,
        )
        .map_err(hash_error)?;
        self.work = add(self.work, add(lookup, mul(visits, iteration)?)?)?;
        // Strict byte/entry checks are bounded by their original owner caps;
        // Writer checks read lengths only. No String payload is copied here.
        self.work = add(
            self.work,
            mul(visits, add(256, mul(self.metadata_entries, 16)?)?)?,
        )?;
        Ok(())
    }
    pub(super) fn validation(&mut self, nodes: usize) -> Result<(), E> {
        self.work = add(self.work, mul(nodes, 128)?)?;
        self.metadata_validation(nodes)?;
        Ok(())
    }
    pub(super) fn writer_roots(
        &mut self,
        roots: usize,
        expanded: usize,
        source_visit_work: usize,
    ) -> Result<(), E> {
        // A second root-source visit is a caller contribution, not reuse of
        // the graph preparation's already consumed one-visit contribution.
        // This is supplied by that exact root source, including empty recipes
        // and Schema/IPC headers, not inferred from Writer root cardinality.
        self.work = add(self.work, source_visit_work)?;
        self.work = add(
            self.work,
            add(
                mul(roots, add(256, mul(self.lookup, 4)?)?)?,
                mul(expanded, add(256, mul(self.lookup, 8)?)?)?,
            )?,
        )?;
        self.metadata_validation(expanded)?;
        Ok(())
    }
    pub(super) fn source_projection_graph(
        &mut self,
        vertices: usize,
        edges: usize,
    ) -> Result<(), E> {
        self.tree::<Node, ()>(vertices, 2)?;
        self.request(array::<Node>(vertices)?, 1)?;
        self.work = add(
            self.work,
            mul(add(vertices, edges)?, add(256, mul(self.lookup, 8)?)?)?,
        )?;
        Ok(())
    }
    pub(super) fn source_role_work(&mut self, vertices: usize, edges: usize) -> Result<(), E> {
        let height = usize::try_from(usize::BITS - vertices.leading_zeros())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        // Actual entry-count sorted scratch: one position lookup per vertex
        // and edge, plus each original fixed-width key comparison and OR.
        self.work = add(
            self.work,
            mul(add(vertices, edges)?, add(32, mul(height, 4)?)?)?,
        )?;
        Ok(())
    }
    pub(super) fn semantic_profile(
        &mut self,
        profile: &super::semantic::Profile,
    ) -> Result<(), CompileControlError> {
        // Definition headers already include the logical namespace.
        self.expanded = add(self.expanded, profile.expanded)?;
        self.strings = add(self.strings, profile.strings)?;
        self.work = add(self.work, profile.work)?;
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn facts(
        &self,
        limits: PackageTypeProjectionLimits,
    ) -> Result<PackageTypeProjectionFacts, CompileControlError> {
        self.facts_in(Some(limits))
    }
    /// Input-derived construction keeps this sole checked model and real
    /// caller request ports without inventing a receiving capacity threshold.
    pub(super) fn facts_in(
        &self,
        limits: Option<PackageTypeProjectionLimits>,
    ) -> Result<PackageTypeProjectionFacts, CompileControlError> {
        let request_bytes = add(self.bytes, self.graph.request_bytes_upper_bound)?;
        let facts = PackageTypeProjectionFacts {
            definition_count: self.definitions,
            expanded_node_count: self.expanded,
            string_bytes: self.strings,
            allocation_requests_upper_bound: add(
                self.requests,
                self.graph.allocation_requests_upper_bound,
            )?,
            allocation_request_bytes_upper_bound: request_bytes,
            coexisting_source_and_request_bytes_upper_bound: add(
                self.source.max(self.graph.coexistence_bytes_upper_bound),
                self.bytes,
            )?,
            cumulative_work_upper_bound: add(self.work, self.graph.cumulative_work_upper_bound)?,
        };
        if let Some(limits) = limits
            && (facts.definition_count > limits.max_definitions
                || facts.expanded_node_count > limits.max_expanded_nodes
                || facts.string_bytes > limits.max_string_bytes
                || facts.allocation_requests_upper_bound > limits.max_allocation_requests
                || facts.allocation_request_bytes_upper_bound > limits.max_allocation_request_bytes
                || facts.coexisting_source_and_request_bytes_upper_bound
                    > limits.max_coexisting_source_and_request_bytes
                || facts.cumulative_work_upper_bound > limits.max_work)
        {
            return Err(CompileControlError::ResourceExhausted);
        }
        Ok(facts)
    }
}

#[cfg(test)]
mod tests;
