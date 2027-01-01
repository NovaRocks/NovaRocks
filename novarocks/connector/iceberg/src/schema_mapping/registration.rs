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

//! Field identities that must survive a rebase of an ID-free registration.

use super::{
    NameMapping, SchemaRef, evolution::joined_id, mapped_path_segments, parquet_name_matches,
    visit_physical_fields,
};
use crate::iceberg::spec::{Schema, Type};
use novarocks_connector_api::connector::ConnectorPayloadRetentionGuard;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

/// Preorder keeps one copy of each segment, including ignored subtrees.
/// The footer and the mapped Arrow schema can both be dropped after preview.
struct Segment {
    depth: usize,
    name: Box<str>,
    id: Option<i32>,
}

pub(crate) struct RegistrationNames {
    segments: Vec<Segment>,
    _retention: ConnectorPayloadRetentionGuard,
}

impl RegistrationNames {
    pub(crate) fn capture(
        resolved: &SchemaRef,
        author: &ConnectorPayloadRetentionGuard,
    ) -> Result<Self, ConnectorError> {
        let mut bytes = 0usize;
        let mut count = 0;
        visit_physical_fields(resolved, &mut |path, _| {
            let name = path.last().expect("physical path");
            bytes = bytes
                .checked_add(size_of::<Segment>())
                .and_then(|n| n.checked_add(name.len()))
                .ok_or_else(|| "Iceberg registration name extent overflow".to_owned())?;
            count += 1;
            Ok(())
        })
        .map_err(|message| ConnectorError::new(ConnectorErrorKind::ResourceExhausted, message))?;
        let retention = author.reserve_owned_bytes(bytes)?;
        let mut segments = Vec::with_capacity(count);
        visit_physical_fields(resolved, &mut |path, id| {
            segments.push(Segment {
                depth: path.len(),
                name: Box::from(*path.last().expect("physical path")),
                id,
            });
            Ok(())
        })
        .map_err(|message| ConnectorError::new(ConnectorErrorKind::CorruptData, message))?;
        Ok(Self {
            segments,
            _retention: retention,
        })
    }

    pub(crate) fn validate(&self, mapping: &NameMapping, schema: &Schema) -> Result<(), String> {
        let mut path = Vec::new();
        let mut parents = Vec::new();
        for field in &self.segments {
            path.truncate(field.depth - 1);
            parents.truncate(field.depth - 1);
            path.push(field.name.as_ref());
            if mapped_path_segments(mapping, path.iter().copied())? != field.id {
                return Err(format!(
                    "Iceberg name mapping changed the binding of registered path {}",
                    path.join(".")
                ));
            }
            // A literal dot can make a different path visible to Java readers.
            if joined_id(mapping, &path, true)? != field.id {
                return Err(format!(
                    "Ambiguous Iceberg name mapping for dotted path {}",
                    path.join(".")
                ));
            }
            // Match children under the resolved parent ID. A renamed parent
            // can still be reached through any one of its published aliases.
            let current = current_field(schema, parents.last().copied(), &field.name);
            if current.is_some() && current != field.id {
                return Err(format!(
                    "ADD FILES has no matching Iceberg name mapping for current field {}",
                    path.join(".")
                ));
            }
            parents.push(field.id);
        }
        Ok(())
    }
}

fn current_field(schema: &Schema, parent: Option<Option<i32>>, name: &str) -> Option<i32> {
    let fields = match parent {
        None => schema.as_struct(),
        Some(None) => return None,
        Some(Some(id)) => match schema.field_by_id(id)?.field_type.as_ref() {
            Type::Struct(fields) => fields,
            Type::List(list) => return (name == "element").then_some(list.element_field.id),
            Type::Map(map) => {
                return match name {
                    "key" => Some(map.key_field.id),
                    "value" => Some(map.value_field.id),
                    _ => None,
                };
            }
            Type::Primitive(_) | Type::Variant(_) => return None,
        },
    };
    fields
        .fields()
        .iter()
        .find(|field| parquet_name_matches(&field.name, name))
        .map(|field| field.id)
}
