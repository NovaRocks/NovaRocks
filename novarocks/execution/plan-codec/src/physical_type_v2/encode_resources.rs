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

//! Numerical contributions of the original package Type encoder. The caller
//! owns the meter, source union invoice, actual grammar and allocation scope.
//! This model neither observes synthetic work nor grants host memory.

use super::{
    FieldRootSources, PackageTypeProjectionFacts, PackageTypeProjectionLimits, TypeCodecError,
    ValueRootSources,
};
use crate::{btree_resources_v2 as btree, resource_source_model::LOCKED_FAMILY};
use arrow::datatypes::{DataType, Field};
use novarocks_proto::{physical_type_v2 as wire, plan};
use novarocks_scalar_types::CompileControlError;
use std::{alloc::Layout, sync::Arc};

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
fn tree_error(error: btree::BTreeResourceError) -> E {
    match error {
        btree::BTreeResourceError::Arithmetic(_) => CompileControlError::ResourceExhausted.into(),
        btree::BTreeResourceError::SourceModel(message) => E::ResourceSource(message),
    }
}

enum RootStorage<'source> {
    OwnedCounts {
        values: usize,
        fields: usize,
    },
    Sources {
        values: ValueRootSources<'source>,
        fields: FieldRootSources<'source>,
    },
}
impl RootStorage<'_> {
    fn counts(&self) -> (usize, usize) {
        match self {
            Self::OwnedCounts { values, fields } => (*values, *fields),
            Self::Sources { values, fields } => (values.len(), fields.len()),
        }
    }
    fn payload_floor(&self) -> Result<usize, E> {
        match self {
            Self::OwnedCounts { values, fields } => Ok(array::<(
                u32,
                novarocks_scalar_types::FunctionValueType,
            )>(*values)?
            .size()
            .max(array::<(u32, Arc<Field>)>(*fields)?.size())),
            Self::Sources { values, fields } => Ok(values
                .payload_layout()?
                .size()
                .max(fields.payload_layout()?.size())),
        }
    }
}

pub(super) struct Model {
    source: usize,
    definitions: usize,
    expanded: usize,
    strings: usize,
    requests: usize,
    bytes: usize,
    work: usize,
    /// Fixed per-node bound of one strict validator visit pair (the Field
    /// leading to a node and the node's carrier), derived from the source.
    strict_node_work: usize,
}
impl Model {
    pub(super) fn request(
        &mut self,
        layout: Layout,
        count: usize,
    ) -> Result<(), CompileControlError> {
        if layout.size() == 0 || count == 0 {
            return Ok(());
        }
        let bytes = mul(layout.size(), count)?;
        self.requests = add(self.requests, count)?;
        self.bytes = add(self.bytes, bytes)?;
        // Initialization/copy/movement and abort cleanup of real requested
        // buffers. Opaque library internals do not acquire callbacks here.
        self.work = add(self.work, add(mul(bytes, 4)?, mul(count, 128)?)?)?;
        Ok(())
    }
    fn tree(&mut self, count: usize) -> Result<(), E> {
        let facts = btree::insertion_only::<u32, ()>(count).map_err(tree_error)?;
        self.requests = add(self.requests, facts.allocation_requests_upper_bound)?;
        self.bytes = add(self.bytes, facts.request_bytes_upper_bound)?;
        self.work = add(
            self.work,
            add(
                facts.cumulative_work_upper_bound,
                mul(facts.request_bytes_upper_bound, 4)?,
            )?,
        )?;
        Ok(())
    }
    /// Before the first source walk: the two actual ID sets and count/emission
    /// bookkeeping are admitted. Each strict validator's heap stack and walk
    /// are admitted later by `strict_nodes`, from that root's actual type.
    /// Writer sources must be the caller's immutable checked Drafts; root
    /// counts confer no Writer law or source proof of their own.
    pub(super) fn new(
        source: usize,
        value_roots: usize,
        strict_field_roots: usize,
        writer_sources: usize,
        writer_fields: usize,
        limits: impl Into<Option<PackageTypeProjectionLimits>>,
    ) -> Result<Self, E> {
        Self::new_core(
            source,
            RootStorage::OwnedCounts {
                values: value_roots,
                fields: strict_field_roots,
            },
            writer_sources,
            writer_fields,
            limits,
        )
    }
    /// Borrowed tuple storage changes only the necessary source floor. The
    /// original source trees, traversal and output request model are retained.
    pub(super) fn new_sources(
        source: usize,
        values: ValueRootSources<'_>,
        fields: FieldRootSources<'_>,
        writer_sources: usize,
        writer_fields: usize,
        limits: impl Into<Option<PackageTypeProjectionLimits>>,
    ) -> Result<Self, E> {
        match (values, fields) {
            (ValueRootSources::Owned(values), FieldRootSources::Owned(fields)) => Self::new(
                source,
                values.len(),
                fields.len(),
                writer_sources,
                writer_fields,
                limits,
            ),
            _ => Self::new_core(
                source,
                RootStorage::Sources { values, fields },
                writer_sources,
                writer_fields,
                limits,
            ),
        }
    }
    fn new_core(
        source: usize,
        roots: RootStorage<'_>,
        writer_sources: usize,
        writer_fields: usize,
        limits: impl Into<Option<PackageTypeProjectionLimits>>,
    ) -> Result<Self, E> {
        let limits = limits.into();
        if !LOCKED_FAMILY {
            return Err(E::ResourceSource("type encoder library source model drift"));
        }
        // Borrowed root slices may alias/share allocation, so their necessary
        // payload floors are combined by max, never summed into a fake union.
        let (value_roots, strict_field_roots) = roots.counts();
        let floor = roots
            .payload_floor()?
            .max(array::<super::WriterTypeSource<'_>>(writer_sources)?.size())
            .max(array::<u32>(writer_fields)?.size());
        if limits.is_some() && source < floor {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        let source = source.max(floor);
        let field_roots = add(strict_field_roots, writer_fields)?;
        let roots = add(value_roots, field_roots)?;
        if limits.is_some_and(|limits| roots > limits.max_definitions) {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        // Strict walks inspect actual carrier/Field events below. Header and
        // stack work is known here; metadata-free nodes do not probe an
        // imagined source annotation map or scan the caller's whole invoice.
        let mut model = Self {
            source,
            definitions: 0,
            expanded: 0,
            strings: 0,
            requests: 0,
            bytes: 0,
            work: 256,
            strict_node_work: 1024,
        };
        model.tree(value_roots)?;
        model.tree(field_roots)?;
        // Caller-supplied bounds retain their original admission. The input
        // path accounts for actual expanded occurrences as they are visited.
        let expanded = limits.map_or(0, |limits| limits.max_expanded_nodes);
        let lookup = btree::lookup_work_typed(add(field_roots, expanded)?).map_err(tree_error)?;
        model.work = add(model.work, mul(expanded, add(512, mul(lookup, 8)?)?)?)?;
        model.work = add(
            model.work,
            add(
                mul(roots, add(256, mul(lookup, 4)?)?)?,
                mul(writer_sources, 256)?,
            )?,
        )?;
        // The closed decimal/enum diagnostic fits one 128-byte text payload.
        model.request(array::<u8>(128)?, 1)?;
        model.facts(limits)?;
        Ok(model)
    }
    /// Account for actual visited type nodes. The path cursor is fixed.
    pub(super) fn strict_nodes(&mut self, count: usize) -> Result<(), E> {
        self.work = add(self.work, mul(count, self.strict_node_work)?)?;
        Ok(())
    }

    pub(super) fn strict_field(&mut self, field: &Field) -> Result<(), E> {
        self.work = add(
            self.work,
            add(
                add(128, mul(field.name().len(), 8)?)?,
                mul(field.metadata().len(), 16)?,
            )?,
        )?;
        Ok(())
    }
    pub(super) fn strict_carrier(&mut self, ty: &DataType) -> Result<(), E> {
        if let DataType::Timestamp(_, Some(zone)) = ty {
            self.work = add(self.work, mul(zone.len(), 8)?)?;
        }
        Ok(())
    }
    /// Header-only numerical contribution, before any child traversal.
    pub(super) fn carrier(&mut self, ty: &DataType) -> Result<(), E> {
        match ty {
            DataType::Struct(fields) => self.request(array::<u32>(fields.len())?, 1)?,
            DataType::Union(fields, _) => {
                self.request(array::<wire::UnionField>(fields.len())?, 1)?
            }
            DataType::Timestamp(_, Some(zone)) => self.string(zone.len())?,
            _ => {}
        }
        Ok(())
    }
    /// Account for one real DTO Vec and its occupied field facts.
    pub(super) fn field(&mut self, field: &Field) -> Result<(), E> {
        let entries = field.metadata().len();
        let floor = add(
            add(std::mem::size_of::<Field>(), field.name().len())?,
            array::<(String, String)>(entries)?.size(),
        )?;
        if self.source < floor {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        self.string(field.name().len())?;
        self.request(array::<plan::ArrowFieldMetadataEntry>(entries)?, 1)?;
        self.work = add(self.work, mul(entries, 128)?)?;
        Ok(())
    }
    /// Exactly one actual emitted String request. Metadata callers use this
    /// once for key and once for value; name and zone are already included.
    pub(super) fn string(&mut self, length: usize) -> Result<(), E> {
        if length > self.source {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        self.strings = add(self.strings, length)?;
        self.request(array::<u8>(length)?, 1)?;
        self.work = add(self.work, add(64, mul(length, 8)?)?)?;
        Ok(())
    }
    pub(super) fn definition(&mut self, count: usize) -> Result<(), CompileControlError> {
        self.definitions = add(self.definitions, count)?;
        Ok(())
    }
    pub(super) fn expansion(&mut self, count: usize) -> Result<(), CompileControlError> {
        self.expanded = add(self.expanded, count)?;
        let lookup = btree::lookup_work_typed(self.expanded)
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work = add(self.work, mul(count, add(512, mul(lookup, 8)?)?)?)?;
        Ok(())
    }
    /// The actual three DTO Vec requests, after complete count preflight and
    /// before the first output allocation. Nested buffers were counted above.
    pub(super) fn output(
        &mut self,
        carriers: usize,
        fields: usize,
        values: usize,
    ) -> Result<(), E> {
        self.request(array::<wire::CarrierTypeDefinition>(carriers)?, 1)?;
        self.request(array::<wire::FieldDefinition>(fields)?, 1)?;
        self.request(array::<wire::ValueTypeDefinition>(values)?, 1)?;
        Ok(())
    }
    pub(super) fn source_output(&mut self, fields: usize) -> Result<(), E> {
        self.request(array::<wire::SourceArrowFieldFacts>(fields)?, 1)?;
        Ok(())
    }
    pub(super) fn additional_value_roots(&mut self, roots: usize) -> Result<(), E> {
        self.tree(roots)?;
        self.work = add(self.work, mul(roots, 256)?)?;
        Ok(())
    }
    pub(super) fn associated_field_work(
        &mut self,
        actual_profile_work: usize,
    ) -> Result<(), CompileControlError> {
        // A second borrowed exact layout walk of this actual semantic tree.
        // Its nodes, role wrappers, names and parameters fit the shared per-node
        // work profile; it does not allocate metadata fingerprint buckets.
        self.work = add(self.work, actual_profile_work)?;
        Ok(())
    }
    pub(super) fn semantic_profile(
        &mut self,
        profile: &super::semantic::Profile,
    ) -> Result<(), CompileControlError> {
        self.definitions = add(self.definitions, profile.definitions)?;
        self.expanded = add(self.expanded, profile.expanded)?;
        self.strings = add(self.strings, profile.strings)?;
        self.work = add(self.work, profile.work)?;
        Ok(())
    }
    pub(super) fn facts(
        &self,
        limits: impl Into<Option<PackageTypeProjectionLimits>>,
    ) -> Result<PackageTypeProjectionFacts, CompileControlError> {
        let facts = PackageTypeProjectionFacts {
            definition_count: self.definitions,
            expanded_node_count: self.expanded,
            string_bytes: self.strings,
            allocation_requests_upper_bound: self.requests,
            allocation_request_bytes_upper_bound: self.bytes,
            coexisting_source_and_request_bytes_upper_bound: add(self.source, self.bytes)?,
            cumulative_work_upper_bound: self.work,
        };
        if let Some(limits) = limits.into()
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
    #[cfg(test)]
    pub(super) fn gate(
        &self,
        limits: impl Into<Option<PackageTypeProjectionLimits>>,
        admit: &mut (
                 impl FnMut(&PackageTypeProjectionFacts) -> Result<(), CompileControlError> + ?Sized
             ),
    ) -> Result<(), E> {
        self.gate_with_host(limits, &mut |facts| {
            admit(facts).map_err(
                crate::host_projection_v2::AdmissionRefusal::<std::convert::Infallible>::Control,
            )
        })
        .map_err(crate::host_projection_v2::ProjectionFailure::without_host)
    }
    pub(super) fn gate_with_host<H>(
        &self,
        limits: impl Into<Option<PackageTypeProjectionLimits>>,
        admit: &mut (
                 impl FnMut(
            &PackageTypeProjectionFacts,
        ) -> Result<(), crate::host_projection_v2::AdmissionRefusal<H>>
                 + ?Sized
             ),
    ) -> Result<(), crate::host_projection_v2::ProjectionFailure<E, H>> {
        let facts = self.facts(limits)?;
        match admit(&facts) {
            Ok(()) => Ok(()),
            Err(crate::host_projection_v2::AdmissionRefusal::Control(cause)) => Err(cause.into()),
            Err(crate::host_projection_v2::AdmissionRefusal::Host(error)) => {
                Err(crate::host_projection_v2::ProjectionFailure::Host(error))
            }
        }
    }
}

#[cfg(test)]
mod tests;
