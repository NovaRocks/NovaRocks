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
//! Validate Arrow schema provenance and nested type structure at Root handoff.
use arrow::datatypes::{DataType, FieldRef, Fields, SchemaRef, TimeUnit};
use novarocks_local_program::arrow_metadata_owner::{FieldMetadataOrigins, MetadataOwnedSchema};
use novarocks_result_types::RootProfileV1;
use novarocks_scalar_types::owned_resources::metadata_materialization::{
    MetadataFieldLoan, SharedMaterializedSchema,
};

/// Borrowed, positively authored namespaces. No content equality or numerical
/// conversion between independent construction receipts establishes identity.
#[derive(Clone, Copy)]
pub(crate) enum RootFieldSource<'a> {
    /// Only the private immutable typed ChunkSchema can elect this source.
    /// No retained metadata table exists; each actual Field is still checked.
    CanonicalExecution,
    M07(&'a FieldMetadataOrigins),
    Original {
        index: &'a [MetadataFieldLoan],
        attached: Option<&'a FieldMetadataOrigins>,
    },
}
impl RootFieldSource<'_> {
    fn check_field(self, field: &FieldRef) -> Result<(), RootSchemaBackingError> {
        let known = match self {
            Self::CanonicalExecution => field.metadata().as_arc().is_none(),
            Self::M07(origins) => origins.metadata_bytes_for(field).is_some(),
            Self::Original { index, attached } => {
                let pointer = std::sync::Arc::as_ptr(field) as usize;
                index
                    .binary_search_by_key(&pointer, MetadataFieldLoan::original_address)
                    .is_ok()
                    || attached.is_some_and(|o| o.metadata_bytes_for(field).is_some())
            }
        };
        known
            .then_some(())
            .ok_or(RootSchemaBackingError::UnknownFieldMetadataOwner)
    }
    fn same_index(self, other: Self) -> bool {
        match (self, other) {
            (Self::CanonicalExecution, Self::CanonicalExecution) => true,
            (Self::M07(a), Self::M07(b)) => {
                a.owners().as_ptr() == b.owners().as_ptr() && a.owners().len() == b.owners().len()
            }
            (
                Self::Original {
                    index: a,
                    attached: x,
                },
                Self::Original {
                    index: b,
                    attached: y,
                },
            ) => {
                a.as_ptr() == b.as_ptr()
                    && a.len() == b.len()
                    && match (x, y) {
                        (None, None) => true,
                        (Some(x), Some(y)) => {
                            x.owners().as_ptr() == y.owners().as_ptr()
                                && x.owners().len() == y.owners().len()
                        }
                        _ => false,
                    }
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum RootSchemaSource<'a> {
    CanonicalExecution,
    M07(&'a MetadataOwnedSchema),
    Original(&'a SharedMaterializedSchema),
}

const MAX_AUXILIARY_NODES: usize = 65_536;

/// Inspection and refusal paths need no allocated diagnostic.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootSchemaBackingError {
    UnknownSchemaMetadataOwner,
    UnknownFieldMetadataOwner,
    UninspectedOriginIndex,
    UnsupportedType,
    WorkExceeded,
}

pub(crate) struct RootSchemaInspection<'a> {
    node_limit: Option<usize>,
    depth_limit: usize,
    nodes: usize,
    auxiliary_nodes: usize,
    // Keep the checked immutable backing alive by borrowing its owner. A raw
    // cached pointer alone could accept a later allocator address reuse.
    inspected_origin_index: Option<RootFieldSource<'a>>,
}

impl<'a> RootSchemaInspection<'a> {
    #[cfg(test)]
    pub(crate) fn new(nodes: usize, depth: usize) -> Self {
        Self {
            node_limit: Some(nodes.min(2 * RootProfileV1::SCHEMA_TYPE_NODES)),
            depth_limit: depth.min(RootProfileV1::MAX_DEPTH),
            ..Self::for_root(true)
        }
    }

    pub(crate) fn for_root(client: bool) -> Self {
        Self {
            // Carrier-only Dictionary keys and Map entries also consume client work.
            node_limit: client.then_some(2 * RootProfileV1::SCHEMA_TYPE_NODES),
            depth_limit: RootProfileV1::MAX_DEPTH,
            nodes: 0,
            auxiliary_nodes: 0,
            inspected_origin_index: None,
        }
    }

    pub(crate) fn enter_auxiliary_node(
        &mut self,
        depth: usize,
    ) -> Result<(), RootSchemaBackingError> {
        if depth > self.depth_limit {
            return Err(RootSchemaBackingError::WorkExceeded);
        }
        self.auxiliary_nodes = self
            .auxiliary_nodes
            .checked_add(1)
            .filter(|nodes| self.node_limit.is_none() || *nodes <= MAX_AUXILIARY_NODES)
            .ok_or(RootSchemaBackingError::WorkExceeded)?;
        Ok(())
    }

    /// Check every retained owner, including owners unreachable from the
    /// current schema. Each owner charges its own Field/name/map and DataType
    /// heaps. Child Field owners are checked for membership, not recursively
    /// walked here, so a deeply nested index takes bounded linear work.
    ///
    /// On success this exact immutable index can support inspect_data_type.
    /// If several per-slot indices are inspected, inspect the aggregate index
    /// last before inspecting actual array DataTypes.
    pub(crate) fn inspect_origin_index(
        &mut self,
        origins: &'a FieldMetadataOrigins,
    ) -> Result<(), RootSchemaBackingError> {
        self.inspected_origin_index = None;
        let owners = origins.owners();
        self.preflight_auxiliary(owners.len())?;
        for owner in owners {
            self.enter_auxiliary_node(0)?;
            RootFieldSource::M07(origins).check_field(owner.field())?;
            self.check_type(owner.field().data_type(), RootFieldSource::M07(origins), 0)?;
        }
        self.inspected_origin_index = Some(RootFieldSource::M07(origins));
        Ok(())
    }

    /// The actual schema tree is independently checked for bounded semantic
    /// depth and carrier node count. Exact field receipts come from the supplied index;
    /// structural equality with a compiled schema is never sufficient.
    #[cfg(test)]
    pub(crate) fn inspect_schema(
        &mut self,
        schema: &SchemaRef,
        owner: &MetadataOwnedSchema,
        origins: &FieldMetadataOrigins,
    ) -> Result<(), RootSchemaBackingError> {
        self.inspect_schema_source(
            schema,
            RootSchemaSource::M07(owner),
            RootFieldSource::M07(origins),
        )
    }

    pub(crate) fn inspect_original_index(
        &mut self,
        index: &'a [MetadataFieldLoan],
        attached: Option<&'a FieldMetadataOrigins>,
    ) -> Result<(), RootSchemaBackingError> {
        self.inspected_origin_index = None;
        self.preflight_auxiliary(index.len())?;
        if !index.is_sorted_by_key(MetadataFieldLoan::original_address) {
            return Err(RootSchemaBackingError::UninspectedOriginIndex);
        }
        let source = RootFieldSource::Original { index, attached };
        for loan in index {
            self.enter_auxiliary_node(0)?;
            if let Some(field) = loan.borrow_original_field() {
                source.check_field(&field)?;
                self.check_type(field.data_type(), source, 0)?;
            }
        }
        self.inspected_origin_index = Some(source);
        Ok(())
    }

    pub(crate) fn inspect_schema_source(
        &mut self,
        schema: &SchemaRef,
        owner: RootSchemaSource<'_>,
        origins: RootFieldSource<'_>,
    ) -> Result<(), RootSchemaBackingError> {
        let known = match owner {
            RootSchemaSource::CanonicalExecution => schema.metadata().as_arc().is_none(),
            RootSchemaSource::M07(owner) => owner.backing_bytes_for(schema).is_some(),
            RootSchemaSource::Original(owner) => owner.lends(schema),
        };
        if !known {
            return Err(RootSchemaBackingError::UnknownSchemaMetadataOwner);
        }
        if self.node_limit.is_some() && schema.fields.len() > RootProfileV1::MAX_COLUMNS {
            return Err(RootSchemaBackingError::WorkExceeded);
        }
        self.preflight_tree_fields(&schema.fields)?;
        for field in &schema.fields {
            self.inspect_field_at(field, origins, 0)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn inspect_field(
        &mut self,
        field: &FieldRef,
        origins: &FieldMetadataOrigins,
    ) -> Result<(), RootSchemaBackingError> {
        self.inspect_field_at(field, RootFieldSource::M07(origins), 0)
    }
    #[cfg(test)]
    pub(crate) fn inspect_data_type(
        &mut self,
        data_type: &DataType,
        origins: &FieldMetadataOrigins,
    ) -> Result<(), RootSchemaBackingError> {
        self.inspect_data_type_source(data_type, RootFieldSource::M07(origins))
    }

    pub(crate) fn inspect_data_type_source(
        &mut self,
        data_type: &DataType,
        origins: RootFieldSource<'_>,
    ) -> Result<(), RootSchemaBackingError> {
        if !matches!(origins, RootFieldSource::CanonicalExecution)
            && !self
                .inspected_origin_index
                .is_some_and(|checked| checked.same_index(origins))
        {
            return Err(RootSchemaBackingError::UninspectedOriginIndex);
        }
        self.check_type(data_type, origins, 0)
    }

    fn inspect_field_at(
        &mut self,
        field: &FieldRef,
        origins: RootFieldSource<'_>,
        depth: usize,
    ) -> Result<(), RootSchemaBackingError> {
        self.enter_tree_node(depth)?;
        origins.check_field(field)?;
        let data_type = field.data_type();
        self.check_type(data_type, origins, depth)?;
        match data_type {
            DataType::List(child) | DataType::LargeList(child) => {
                self.inspect_field_at(child, origins, depth + 1)?;
            }
            DataType::Map(entries, _) => {
                // The physical entries Struct belongs to the Map's semantic
                // level; its key/value fields consume the one nested level.
                self.inspect_field_at(entries, origins, depth)?;
            }
            DataType::Struct(fields) => {
                self.preflight_tree_fields(fields)?;
                for child in fields {
                    self.inspect_field_at(child, origins, depth + 1)?;
                }
            }
            DataType::Dictionary(_, _) => {
                // The closed dictionary vocabulary below has two primitive
                // boxed DataTypes. Count their work without a nesting level.
                self.enter_tree_node(depth)?;
                self.enter_tree_node(depth)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn check_type(
        &mut self,
        data_type: &DataType,
        origins: RootFieldSource<'_>,
        depth: usize,
    ) -> Result<(), RootSchemaBackingError> {
        self.enter_auxiliary_node(depth)?;
        match data_type {
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => {}
            DataType::Timestamp(_, _) => {}
            DataType::List(child) | DataType::LargeList(child) | DataType::Map(child, _) => {
                self.require_child(child, origins, depth)?;
            }
            DataType::Struct(fields) => {
                self.preflight_auxiliary(fields.len())?;
                for child in fields {
                    self.require_child(child, origins, depth)?;
                }
            }
            DataType::Dictionary(key, value)
                if matches!(key.as_ref(), DataType::Int32)
                    && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8) => {}
            _ => return Err(RootSchemaBackingError::UnsupportedType),
        }
        Ok(())
    }

    fn require_child(
        &mut self,
        child: &FieldRef,
        origins: RootFieldSource<'_>,
        depth: usize,
    ) -> Result<(), RootSchemaBackingError> {
        self.enter_auxiliary_node(depth)?;
        origins.check_field(child)
    }

    fn enter_tree_node(&mut self, depth: usize) -> Result<(), RootSchemaBackingError> {
        if depth > self.depth_limit {
            return Err(RootSchemaBackingError::WorkExceeded);
        }
        self.nodes = self
            .nodes
            .checked_add(1)
            .filter(|nodes| self.node_limit.is_none_or(|limit| *nodes <= limit))
            .ok_or(RootSchemaBackingError::WorkExceeded)?;
        Ok(())
    }

    fn preflight_tree_fields(&self, fields: &Fields) -> Result<(), RootSchemaBackingError> {
        if self
            .node_limit
            .is_some_and(|limit| fields.len() > limit.saturating_sub(self.nodes))
        {
            return Err(RootSchemaBackingError::WorkExceeded);
        }
        Ok(())
    }

    fn preflight_auxiliary(&self, nodes: usize) -> Result<(), RootSchemaBackingError> {
        if self.node_limit.is_some()
            && nodes > MAX_AUXILIARY_NODES.saturating_sub(self.auxiliary_nodes)
        {
            return Err(RootSchemaBackingError::WorkExceeded);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
