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

//! Keep root ordinals, ORC type IDs and repeated output slots distinct.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use orc_rust::{projection::ProjectionMask, proto::r#type::Kind, schema::RootDataType};

use super::{OrcFooterRead, OrcType, corrupt};
use crate::{FileError, FileErrorKind, FileProjection, FileResult};

pub(super) struct Layout {
    pub(super) roots: RootDataType,
    pub(super) decoded: SchemaRef,
    pub(super) output: SchemaRef,
    pub(super) slots: Vec<usize>,
}

impl Layout {
    pub(super) fn bind(footer: &OrcFooterRead, projection: FileProjection) -> FileResult<Self> {
        let types = &footer.facts().types;
        let file = footer.metadata.root_data_type();
        let root = &types[0];
        let requested = resolve(&root.field_names, projection)?;
        let (roots, slots) = project(file, &root.subtypes, requested)?;
        // Check wire kinds before the SDK maps them to Arrow. Unknown enum
        // numbers can otherwise look like a BOOLEAN, including nested leaves.
        for (id, node) in types.iter().enumerate().skip(1) {
            if roots.contains_column_index(id) {
                check_type(id, node)?;
            }
        }
        let decoded = Arc::new(roots.create_arrow_schema(&HashMap::new()));
        let output = Arc::new(decoded.project(&slots).map_err(|err| {
            FileError::with_source(FileErrorKind::Internal, "invalid ORC output slots", err)
        })?);
        Ok(Self {
            roots,
            decoded,
            output,
            slots,
        })
    }
}

fn resolve(names: &[String], projection: FileProjection) -> FileResult<Vec<usize>> {
    match projection {
        FileProjection::All => Ok((0..names.len()).collect()),
        FileProjection::RootIndices(indices) => Ok(indices),
        FileProjection::RootNames(requested) => {
            let mut by_name = HashMap::with_capacity(names.len());
            for (index, name) in names.iter().enumerate() {
                by_name
                    .entry(name)
                    .and_modify(|slot| *slot = None)
                    .or_insert(Some(index));
            }
            requested
                .iter()
                .map(|name| match by_name.get(name) {
                    Some(Some(index)) => Ok(*index),
                    Some(None) => Err(FileError::invalid(format!("ambiguous ORC root: {name}"))),
                    None => Err(FileError::invalid(format!("unknown ORC root: {name}"))),
                })
                .collect()
        }
        FileProjection::FieldIds(_) => Err(FileError::unsupported(
            "ORC root projection requires physical names or indices",
        )),
    }
}

fn project(
    file: &RootDataType,
    root_ids: &[u32],
    mut requested: Vec<usize>,
) -> FileResult<(RootDataType, Vec<usize>)> {
    let mut slots = vec![None; root_ids.len()];
    for &index in &requested {
        let slot = slots.get_mut(index).ok_or_else(|| {
            FileError::invalid(format!("ORC root projection index out of bounds: {index}"))
        })?;
        *slot = Some(0);
    }
    let mut ids = Vec::new();
    for (slot, &id) in slots.iter_mut().zip(root_ids) {
        if slot.is_some() {
            *slot = Some(ids.len());
            ids.push(id as usize);
        }
    }
    let mask = if ids.len() == root_ids.len() {
        ProjectionMask::all()
    } else {
        ProjectionMask::roots(file, ids.iter().copied())
    };
    let roots = file.project(&mask);
    if !roots
        .children()
        .iter()
        .map(|col| col.data_type().column_index())
        .eq(ids)
    {
        return Err(corrupt("ambiguous ORC root type IDs"));
    }
    for index in &mut requested {
        *index = slots[*index].expect("requested root has a decoder slot");
    }
    Ok((roots, requested))
}

fn check_type(id: usize, node: &OrcType) -> FileResult<()> {
    let reason = match Kind::try_from(node.kind) {
        Err(_) => "unknown physical kind",
        Ok(Kind::Decimal) => "DECIMAL decoder cannot guarantee exact rescaling",
        Ok(Kind::Struct) if node.subtypes.is_empty() => {
            "empty STRUCT decoder cannot preserve length"
        }
        Ok(Kind::Union) => "UNION child validity is unsupported",
        Ok(Kind::Timestamp | Kind::TimestampInstant) => {
            "timestamp decoding requires an explicit time representation"
        }
        _ => return Ok(()),
    };
    Err(FileError::unsupported(format!(
        "ORC type {id} (kind {}): {reason}",
        node.kind
    )))
}

#[cfg(test)]
mod tests;
