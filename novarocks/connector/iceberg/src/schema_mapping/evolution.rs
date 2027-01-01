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

//! Evolve a single field under its original parent IDs. Never infer
//! previously ignored physical paths from the table's logical schema.
use super::{
    MappedField, NameMapping, mapped_path_segments, name_mapping_from_schema, visit_physical_fields,
};
use crate::iceberg::spec::Schema;
use arrow::datatypes::SchemaRef;
use std::sync::Arc;

pub(crate) const PROPERTY: &str = "schema.name-mapping.default";

pub(crate) fn evolve(
    mapping: &NameMapping,
    schema: &Schema,
    changed: i32,
    added: bool,
) -> Result<NameMapping, String> {
    let canonical = name_mapping_from_schema(schema);
    let mut path = Vec::new();
    if !find(canonical.fields().iter(), changed, &mut path) {
        return Err(format!("missing changed Iceberg field {changed}"));
    }
    let mut fields = mapping.fields().to_vec();
    edit(&mut fields, &path, added)?;
    let result = NameMapping::new(fields);
    // Reject duplicate IDs even when the original mapping placed a field
    // outside the parent in which the schema now declares it.
    super::validate_name_mapping_json(&serde_json::to_value(&result).map_err(|e| e.to_string())?)?;
    let segments = path
        .iter()
        .map(|field| field.names()[0].as_str())
        .collect::<Vec<_>>();
    for lower in [false, true] {
        let _ = joined_id(&result, &segments, lower)?;
    }
    Ok(result)
}

/// Overlay every current path while retaining aliases for old snapshots.
/// The caller checks the single final mapping against all retained files.
pub(crate) fn replace(mapping: &NameMapping, schema: &Schema) -> Result<NameMapping, String> {
    fn merge<'a>(
        field: &'a MappedField,
        path: &mut Vec<&'a MappedField>,
        fields: &mut Vec<MappedField>,
    ) -> Result<(), String> {
        path.push(field);
        edit(fields, path, false)?;
        for child in field.fields() {
            merge(child, path, fields)?;
        }
        path.pop();
        Ok(())
    }
    let canonical = name_mapping_from_schema(schema);
    let mut fields = mapping.fields().to_vec();
    let mut path = Vec::new();
    for field in canonical.fields() {
        merge(field, &mut path, &mut fields)?;
    }
    let result = NameMapping::new(fields);
    super::validate_name_mapping_json(&serde_json::to_value(&result).map_err(|e| e.to_string())?)?;
    Ok(result)
}

fn find<'a>(
    fields: impl Iterator<Item = &'a MappedField>,
    id: i32,
    path: &mut Vec<&'a MappedField>,
) -> bool {
    for field in fields {
        path.push(field);
        if field.field_id() == Some(id) || find(field.fields().iter().map(Arc::as_ref), id, path) {
            return true;
        }
        path.pop();
    }
    false
}

fn edit(fields: &mut Vec<MappedField>, path: &[&MappedField], added: bool) -> Result<(), String> {
    let (current, rest) = path.split_first().expect("nonempty canonical path");
    let id = current.field_id();
    let name = &current.names()[0];
    let slot = fields.iter().position(|entry| entry.field_id() == id);
    if rest.is_empty() && added && slot.is_some() {
        return Err(format!(
            "new Iceberg field {name} already has a mapping for ID {id:?}"
        ));
    }
    if rest.is_empty() || slot.is_none() {
        // Iceberg moves a reassigned name, retaining other aliases on the
        // old ID. An explicit id-less entry remains an ignored path.
        let lower = name.to_lowercase();
        for other in fields.iter_mut().filter(|entry| entry.field_id() != id) {
            for alias in other.names() {
                if alias.to_lowercase() == lower && (alias != name || other.field_id().is_none()) {
                    return Err(format!(
                        "ambiguous Iceberg name mapping for {name} and {alias}"
                    ));
                }
            }
            if other.names().contains(name) {
                *other = MappedField::new(
                    other.field_id(),
                    other
                        .names()
                        .iter()
                        .filter(|&n| n != name)
                        .cloned()
                        .collect(),
                    children(other),
                );
            }
        }
    }
    let mut names = slot
        .map(|index| fields[index].names().to_vec())
        .unwrap_or_default();
    if (rest.is_empty() || slot.is_none()) && !names.contains(name) {
        names.push(name.clone());
    }
    let mut nested = slot
        .map(|index| children(&fields[index]))
        .unwrap_or_default();
    if !rest.is_empty() {
        edit(&mut nested, rest, added)?;
    } else if added {
        nested = children(current);
    }
    let replacement = MappedField::new(id, names, nested);
    if let Some(index) = slot {
        fields[index] = replacement;
    } else {
        fields.push(replacement);
    }
    Ok(())
}

fn children(field: &MappedField) -> Vec<MappedField> {
    field
        .fields()
        .iter()
        .map(|entry| entry.as_ref().clone())
        .collect()
}

/// Java joins path segments with dots. Match prefixes of this actual path
/// without materializing the Cartesian product of aliases in a deep schema.
pub(super) fn joined_id(
    mapping: &NameMapping,
    path: &[&str],
    lower: bool,
) -> Result<Option<i32>, String> {
    fn lookup<'a>(
        fields: impl Iterator<Item = &'a MappedField>,
        key: &str,
        lower: bool,
        found: &mut Option<i32>,
    ) -> Result<(), String> {
        for field in fields {
            let Some(id) = field.field_id() else { continue };
            for name in field.names() {
                let folded;
                let alias = if lower {
                    folded = name.to_lowercase();
                    folded.as_str()
                } else {
                    name.as_str()
                };
                let Some(tail) = key.strip_prefix(alias) else {
                    continue;
                };
                if tail.is_empty() {
                    if let Some(previous) = found.replace(id)
                        && previous != id
                    {
                        return Err(format!(
                            "ambiguous Iceberg name mapping for {key} (IDs {previous} and {id})"
                        ));
                    }
                } else if let Some(rest) = tail.strip_prefix('.') {
                    lookup(field.fields().iter().map(Arc::as_ref), rest, lower, found)?;
                }
            }
        }
        Ok(())
    }
    let key = path.join(".");
    let mut result = None;
    let key = if lower { key.to_lowercase() } else { key };
    lookup(mapping.fields().iter(), &key, lower, &mut result)?;
    Ok(result)
}

pub(crate) fn check_retained_file(
    schema: &SchemaRef,
    before: &NameMapping,
    after: &NameMapping,
) -> Result<(), String> {
    visit_physical_fields(schema, &mut |path, _| {
        let resolve = |mapping: &NameMapping| -> Result<_, String> {
            Ok([
                mapped_path_segments(mapping, path.iter().copied())?,
                joined_id(mapping, path, false)?,
                joined_id(mapping, path, true)?,
            ])
        };
        let old = resolve(before)?;
        let new = resolve(after)?;
        if old != new {
            return Err(format!(
                "changing the Iceberg name mapping would rebind retained path {} from {old:?} to {new:?}",
                path.join(".")
            ));
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests;
