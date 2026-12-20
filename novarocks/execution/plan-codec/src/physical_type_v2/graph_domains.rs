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

//! Reachability classifications from actual borrowed package root sources.
//! This is not acyclicity, Arrow/type legality, a Writer-law grant, materialized
//! output, complete package validation or an allocation/MEM grant.

use super::{
    TypeCodecError,
    graph::{Index, Node},
    root_sources::{PackageTypeRootSource, PackageTypeRootSources},
};
use crate::btree_resources_v2::{self as btree, BTreeResourceError, InsertionOnlyFacts};
use novarocks_proto::{physical_package_v2 as package_wire, physical_type_v2 as wire};
use novarocks_scalar_types::{ArrowTypeProfile, CompileCheckpoints, CompileControlError};
use std::{alloc::Layout, collections::BTreeMap};

const STRICT: u8 = 1;
const WRITER: u8 = 2;
// Original strict roots are recorded without enqueueing until W is complete.
const STRICT_ROOT: u8 = 4;
// Profiles follow actual root occurrences, independently of attribute laws.
// A shared physical occurrence retains the original stricter physical policy.
const TYPED: u8 = 8;
const PHYSICAL: u8 = 16;
const TYPED_ROOT: u8 = 32;
const PHYSICAL_ROOT: u8 = 64;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct TypeGraphDomainFacts {
    pub(super) definitions: usize,
    pub(super) graph_edges: usize,
    pub(super) root_occurrences: usize,
    pub(super) allocation_requests_upper_bound: usize,
    pub(super) request_bytes_upper_bound: usize,
    pub(super) coexistence_bytes_upper_bound: usize,
    /// Own classification plus one original root-source prepare/visit bound.
    /// A parent that already admits that source contribution must merge it
    /// once, not add it again. Visitor/type/Writer validation is not included.
    pub(super) cumulative_work_upper_bound: usize,
}

type DomainAdmission<'a, H> = dyn FnMut(
        &TypeGraphDomainFacts,
    ) -> Result<(), crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>>
    + 'a;

pub(super) struct RootDomains<'source> {
    table: &'source wire::TypeTable,
    flags: BTreeMap<Node, u8>,
    facts: TypeGraphDomainFacts,
}
impl RootDomains<'_> {
    pub(super) fn facts(&self) -> TypeGraphDomainFacts {
        self.facts
    }
    fn bits(&self, index: &Index<'_>, node: Node) -> Result<u8, TypeCodecError> {
        if !std::ptr::eq(self.table, index.table) {
            return Err(TypeCodecError::InvalidShape(
                "type graph domains belong to another table",
            ));
        }
        self.flags
            .get(&node)
            .copied()
            .ok_or(TypeCodecError::InvalidShape(
                "type graph domain node is absent",
            ))
    }
    pub(super) fn strict(&self, index: &Index<'_>, node: Node) -> Result<bool, TypeCodecError> {
        Ok(self.bits(index, node)? & STRICT != 0)
    }
    pub(super) fn depth_profile(
        &self,
        index: &Index<'_>,
        node: Node,
    ) -> Result<Option<ArrowTypeProfile>, TypeCodecError> {
        let bits = self.bits(index, node)?;
        Ok(if bits & PHYSICAL != 0 {
            Some(ArrowTypeProfile::Physical)
        } else if bits & TYPED != 0 {
            Some(ArrowTypeProfile::CanonicalValue)
        } else {
            None
        })
    }
    pub(super) fn writer(&self, index: &Index<'_>, node: Node) -> Result<bool, TypeCodecError> {
        Ok(self.bits(index, node)? & WRITER != 0)
    }
}
fn add(left: usize, right: usize) -> Result<usize, CompileControlError> {
    left.checked_add(right)
        .ok_or(CompileControlError::ResourceExhausted)
}
fn mul(left: usize, right: usize) -> Result<usize, CompileControlError> {
    left.checked_mul(right)
        .ok_or(CompileControlError::ResourceExhausted)
}

/// Sole pure discovery scratch layout, available before source observation.
/// Neither the layouts nor their request bounds allocate scratch or grant MEM.
#[derive(Clone, Copy)]
pub(super) struct DomainScratchFacts {
    definitions: usize,
    insertion: InsertionOnlyFacts,
    lookup: usize,
    stack_layout: Layout,
}
impl DomainScratchFacts {
    pub(super) fn prepare(definitions: usize) -> Result<Self, TypeCodecError> {
        Ok(Self {
            definitions,
            insertion: btree::insertion_only::<Node, u8>(definitions).map_err(tree_error)?,
            lookup: btree::lookup_work_typed(definitions).map_err(tree_error)?,
            stack_layout: Layout::array::<Node>(definitions)
                .map_err(|_| CompileControlError::ResourceExhausted)?,
        })
    }
    pub(super) fn projection_facts(
        &self,
        edges: usize,
        roots: usize,
        source_bytes: usize,
        root_work: usize,
    ) -> Result<TypeGraphDomainFacts, CompileControlError> {
        let requested = add(
            self.insertion.request_bytes_upper_bound,
            self.stack_layout.size(),
        )?;
        Ok(TypeGraphDomainFacts {
            definitions: self.definitions,
            graph_edges: edges,
            root_occurrences: roots,
            allocation_requests_upper_bound: add(
                self.insertion.allocation_requests_upper_bound,
                usize::from(self.stack_layout.size() != 0),
            )?,
            request_bytes_upper_bound: requested,
            coexistence_bytes_upper_bound: add(source_bytes, requested)?,
            cumulative_work_upper_bound: domain_work(
                self.definitions,
                edges,
                roots,
                source_bytes,
                root_work,
                &self.insertion,
                self.lookup,
            )?,
        })
    }
}

fn domain_work(
    n: usize,
    edges: usize,
    roots: usize,
    source_bytes: usize,
    root_work: usize,
    insertion: &InsertionOnlyFacts,
    lookup: usize,
) -> Result<usize, CompileControlError> {
    // Five child-count passes, four edge walks, discovery flags and strict
    // and profile fallback. All ordered/repeated roots incur their own sparse lookups.
    let lookups = add(add(mul(n, 64)?, mul(edges, 64)?)?, mul(roots, 32)?)?;
    let inline = mul(add(add(mul(n, 8)?, mul(edges, 4)?)?, roots)?, 256)?;
    // Two original Index iterations are opaque. The truthful union invoice
    // bounds their actual backing; occupied entries are never capacity.
    let source_iterations = mul(source_bytes, 32)?;
    add(
        add(add(256, root_work)?, insertion.cumulative_work_upper_bound)?,
        add(add(mul(lookups, lookup)?, inline)?, source_iterations)?,
    )
}
fn tree_error(error: BTreeResourceError) -> TypeCodecError {
    match error {
        BTreeResourceError::Arithmetic(_) => CompileControlError::ResourceExhausted.into(),
        BTreeResourceError::SourceModel(message) => TypeCodecError::InvalidShape(message),
    }
}

struct Classification<'index, 'source, 'admit, H> {
    index: &'index Index<'source>,
    flags: BTreeMap<Node, u8>,
    stack: Vec<Node>,
    facts: TypeGraphDomainFacts,
    source_bytes: usize,
    lookup: usize,
    insertion: InsertionOnlyFacts,
    root_work: usize,
    admit: &'admit mut DomainAdmission<'admit, H>,
}
impl<H> Classification<'_, '_, '_, H> {
    fn gate(
        &mut self,
    ) -> Result<(), crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
        self.facts.cumulative_work_upper_bound = domain_work(
            self.facts.definitions,
            self.facts.graph_edges,
            self.facts.root_occurrences,
            self.source_bytes,
            self.root_work,
            &self.insertion,
            self.lookup,
        )?;
        (self.admit)(&self.facts)?;
        Ok(())
    }
    fn valid_node(
        &mut self,
        node: Node,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
        self.gate()?;
        work.flush()?;
        let found = match node {
            Node::Carrier(id) => self.index.carrier(id).map(|_| ()),
            Node::Field(id) => self.index.field(id).map(|_| ()),
        };
        work.step()?;
        work.flush()?;
        found.map_err(Into::into)
    }
    fn bits(
        &mut self,
        node: Node,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u8, crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
        self.gate()?;
        work.flush()?;
        let bits = self.flags.get(&node).copied().unwrap_or(0);
        work.step()?;
        work.flush()?;
        Ok(bits)
    }
    fn mark(
        &mut self,
        node: Node,
        bit: u8,
        enqueue: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
        self.valid_node(node, work)?;
        let previous = self.bits(node, work)?;
        if previous & bit == 0 {
            self.gate()?;
            work.flush()?;
            self.flags.insert(node, previous | bit);
            work.step()?;
            work.flush()?;
            if enqueue {
                // A vertex is marked before pushing, and each domain is
                // drained separately. Never more than N distinct pending nodes.
                if self.stack.len() >= self.facts.definitions {
                    return Err(CompileControlError::ResourceExhausted.into());
                }
                self.stack.push(node);
                work.step()?;
            }
        }
        Ok(())
    }
    fn drain(
        &mut self,
        domain: u8,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
        while let Some(node) = self.stack.pop() {
            work.step()?;
            self.gate()?;
            work.flush()?;
            let count = self.index.child_count(node);
            work.step()?;
            work.flush()?;
            for ordinal in 0..count? {
                self.gate()?;
                work.flush()?;
                let child = self.index.child(node, ordinal);
                work.step()?;
                work.flush()?;
                self.mark(child?, domain, true, work)?;
            }
        }
        Ok(())
    }
}

/// Classify actual source roots using the original child grammar. The Index's
/// own allocations/work are a separate caller contribution. This component
/// admits only its discovery flags/one reusable stack plus enumeration work;
/// the caller supplies a complete retained union invoice and owns all tails.
pub(super) fn prepare_domains_with_host<'source, H>(
    index: &Index<'source>,
    roots: &PackageTypeRootSources<'source>,
    package: &'source package_wire::FragmentPackage,
    source_bytes: usize,
    admit: &mut DomainAdmission<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<RootDomains<'source>, crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
    let definitions = index.vertex_count()?;
    let scratch = DomainScratchFacts::prepare(definitions)?;
    let insertion = scratch.insertion;
    let lookup = scratch.lookup;
    let root_facts = roots.facts();
    let facts = scratch.projection_facts(
        0,
        add(
            add(
                root_facts.value_root_count,
                root_facts.strict_field_root_count,
            )?,
            root_facts.writer_field_root_count,
        )?,
        source_bytes,
        root_facts.cumulative_work_upper_bound,
    )?;
    // Necessary occupied keys/borrowed handles and actual raw definition Vecs,
    // not any estimate of private retained BTree node capacity.
    let occupied = add(
        mul(
            index.carriers.len(),
            add(size_of::<u32>(), size_of::<&wire::CarrierTypeDefinition>())?,
        )?,
        mul(
            index.fields.len(),
            add(size_of::<u32>(), size_of::<&wire::FieldDefinition>())?,
        )?,
    )?;
    let raw_arrays = add(
        mul(
            index.table.carriers.capacity(),
            size_of::<wire::CarrierTypeDefinition>(),
        )?,
        mul(
            index.table.fields.capacity(),
            size_of::<wire::FieldDefinition>(),
        )?,
    )?;
    let source_floor = add(
        add(root_facts.source_floor, size_of::<Index<'_>>())?,
        add(occupied, raw_arrays)?,
    )?;
    let mut state = Classification {
        index,
        flags: BTreeMap::new(),
        stack: Vec::new(),
        facts,
        source_bytes,
        lookup,
        insertion,
        root_work: root_facts.cumulative_work_upper_bound,
        admit,
    };
    state.gate()?;
    let table = roots.table_for(package);
    work.step()?;
    let table = table?;
    let same_table = std::ptr::eq(table, index.table);
    work.step()?;
    if !same_table {
        return Err(TypeCodecError::InvalidShape(
            "type graph roots and index have different tables",
        )
        .into());
    }
    if source_floor > source_bytes {
        return Err(TypeCodecError::InvalidShape(
            "type graph domain source invoice is understated",
        )
        .into());
    }
    state.gate()?;
    // Admit each newly exposed edge count before the completed header callback.
    for node in index
        .carriers
        .keys()
        .map(|&id| Node::Carrier(id))
        .chain(index.fields.keys().map(|&id| Node::Field(id)))
    {
        state.gate()?;
        work.flush()?;
        let children = index.child_count(node);
        if let Ok(children) = &children {
            state.facts.graph_edges = add(state.facts.graph_edges, *children)?;
        }
        state.gate()?;
        work.step()?;
        work.flush()?;
        children?;
    }
    state.gate()?;
    work.flush()?;
    let reservation = state.stack.try_reserve_exact(definitions);
    reservation.map_err(|_| CompileControlError::ResourceExhausted)?;
    work.step()?;
    work.flush()?;
    roots.visit::<crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>>(
        &mut |source, work| {
            let root =
                match source {
                    PackageTypeRootSource::Value(value) => {
                        value.carrier_type_id.map(Node::Carrier).ok_or(
                            TypeCodecError::InvalidShape("missing value root carrier reference"),
                        )
                    }
                    PackageTypeRootSource::SchemaField { field_id, .. }
                    | PackageTypeRootSource::IpcField { field_id, .. } => Ok(Node::Field(field_id)),
                    PackageTypeRootSource::WriterField { binding, .. } => {
                        binding.source_field_id.map(Node::Field).ok_or(
                            TypeCodecError::InvalidShape("missing writer root field reference"),
                        )
                    }
                };
            work.step()?;
            let node = root?;
            match source {
                PackageTypeRootSource::WriterField { .. } => state.mark(node, WRITER, true, work),
                _ => {
                    state.mark(node, STRICT_ROOT, false, work)?;
                    // A complete Value binding authorizes semantic depth. A
                    // bare carrier, logical tag or IPC schema does not.
                    let typed = match source {
                        PackageTypeRootSource::Value(_) => true,
                        PackageTypeRootSource::SchemaField { field_id, .. } => {
                            state.gate()?;
                            work.flush()?;
                            let field = state.index.field(field_id);
                            work.step()?;
                            work.flush()?;
                            field?.value_binding_id.is_some()
                        }
                        _ => false,
                    };
                    state.mark(
                        node,
                        if typed { TYPED_ROOT } else { PHYSICAL_ROOT },
                        false,
                        work,
                    )
                }
            }
        },
        work,
    )?;
    state.drain(WRITER, work)?;
    for node in index
        .carriers
        .keys()
        .map(|&id| Node::Carrier(id))
        .chain(index.fields.keys().map(|&id| Node::Field(id)))
    {
        if state.bits(node, work)? & TYPED_ROOT != 0 {
            state.mark(node, TYPED, true, work)?;
        }
    }
    state.drain(TYPED, work)?;
    for node in index
        .carriers
        .keys()
        .map(|&id| Node::Carrier(id))
        .chain(index.fields.keys().map(|&id| Node::Field(id)))
    {
        let bits = state.bits(node, work)?;
        // Uncovered definitions cannot borrow a semantic profile from an
        // unrelated declaration. Writer-only definitions keep their own law.
        if bits & PHYSICAL_ROOT != 0 || bits & (TYPED | WRITER) == 0 {
            state.mark(node, PHYSICAL, true, work)?;
        }
    }
    state.drain(PHYSICAL, work)?;
    // Every uncovered definition is a strict root; no unreferenced definition
    // is dropped. Descendants shared with Writer-only roots become intersection.
    for node in index
        .carriers
        .keys()
        .map(|&id| Node::Carrier(id))
        .chain(index.fields.keys().map(|&id| Node::Field(id)))
    {
        let bits = state.bits(node, work)?;
        if bits & STRICT_ROOT != 0 || bits & WRITER == 0 {
            state.mark(node, STRICT, true, work)?;
        }
    }
    state.drain(STRICT, work)?;
    let facts = state.facts;
    Ok(RootDomains {
        table,
        flags: state.flags,
        facts,
    })
}

#[cfg(test)]
pub(super) fn prepare_domains<'source>(
    index: &Index<'source>,
    roots: &PackageTypeRootSources<'source>,
    package: &'source package_wire::FragmentPackage,
    source_bytes: usize,
    admit: &mut impl FnMut(&TypeGraphDomainFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<RootDomains<'source>, TypeCodecError> {
    prepare_domains_with_host::<std::convert::Infallible>(
        index,
        roots,
        package,
        source_bytes,
        &mut |facts| admit(facts).map_err(Into::into),
        work,
    )
    .map_err(crate::host_projection_v2::ProjectionFailure::without_host)
}

#[cfg(test)]
mod tests;
