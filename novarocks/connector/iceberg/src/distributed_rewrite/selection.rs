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

//! Selection is complete or rejected. File statistics alone cannot justify
//! replacing an entire file, even if all the current rows happen to match.
use super::{ConnectorError, ConnectorErrorKind, corrupt, invalid, validate_context};
use crate::iceberg::spec::{
    Literal, PartitionSpec, PrimitiveType, StructType, TableMetadata, Type,
};
use crate::manifest::domain_projection::{connector_value_ref, connector_value_type};
use crate::typed_read::absorption::transform_absorbs;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, ConnectorRewriteFilter as Filter, RewriteComparison as Op,
};
use novarocks_connector_types::{
    Bound, ConnectorValue as Value, ConnectorValueType as Kind, Domain, Range, ValueSet,
};
use std::collections::{BTreeMap, BTreeSet};

fn residual() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Connector cannot handle provided WHERE expression for OPTIMIZE without row filtering",
    )
    .with_public_failure_detail()
}

fn column(filter: &Filter) -> Option<&str> {
    match filter {
        Filter::None => None,
        Filter::IsNull { column, .. }
        | Filter::In { column, .. }
        | Filter::Compare { column, .. } => Some(column),
    }
}

fn domain(filter: &Filter, kind: Kind) -> Result<Domain, ConnectorError> {
    let convert = |v: &Value| {
        if v.value_type() == kind {
            return Ok(v.clone());
        }
        if let (Kind::Integer, Value::BigInt(n)) = (kind, v) {
            return Ok(Value::Integer(i32::try_from(*n).map_err(|_| residual())?));
        }
        Err(residual())
    };
    use Bound::{Exclusive as E, Inclusive as I, Unbounded as U};
    let values = match filter {
        Filter::None => return Ok(Domain::none(kind)),
        Filter::IsNull { negated, .. } => {
            return Ok(if *negated {
                Domain::not_null(kind)
            } else {
                Domain::only_null(kind)
            });
        }
        Filter::In { values, .. } => {
            ValueSet::of_values(kind, values.iter().map(convert).collect::<Result<_, _>>()?)?
        }
        Filter::Compare {
            operation, value, ..
        } => {
            let value = convert(value)?;
            let ranges = match operation {
                Op::Eq => vec![Range::equal(value)],
                Op::Ne => vec![
                    Range::try_new(kind, U, E(value.clone()))?,
                    Range::try_new(kind, E(value), U)?,
                ],
                Op::Lt => vec![Range::try_new(kind, U, E(value))?],
                Op::Le => vec![Range::try_new(kind, U, I(value))?],
                Op::Gt => vec![Range::try_new(kind, E(value), U)?],
                Op::Ge => vec![Range::try_new(kind, I(value), U)?],
            };
            ValueSet::of_ranges(kind, ranges)?
        }
    };
    Ok(Domain::new(values, false))
}

#[derive(Default)]
pub(super) struct RewriteScope {
    pub(super) sort_order: Option<crate::iceberg::spec::SortOrder>,
    pub(super) limited_files: bool,
    pub(super) limited_partitions: bool,
    pub(super) modified: Option<Domain>,
}

pub(super) fn select(
    metadata: &TableMetadata,
    snapshot: Option<
        &mut crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::ScopedReadSnapshot,
    >,
    options: &novarocks_connector_api::connector::ConnectorRewriteOptions,
    context: &ConnectorRequestContext,
) -> Result<RewriteScope, ConnectorError> {
    let sort_order = options
        .sorted_by
        .as_ref()
        .map(|fields| {
            crate::table_properties::layout::bind_sort(metadata.current_schema(), fields, context)
                .map_err(ConnectorError::with_public_failure_detail)
        })
        .transpose()?;
    let no_specs = BTreeSet::new();
    let specs = match snapshot.as_ref() {
        Some(snapshot) => {
            &snapshot
                .rewrite_entries
                .as_ref()
                .ok_or_else(|| corrupt("Missing OPTIMIZE removal observation"))?
                .data_specs
        }
        None => &no_specs,
    };
    let predicate = Selection::bind(metadata, specs, &options.filters)?;
    if let Some(snapshot) = snapshot
        && !options.filters.is_empty()
    {
        let files = &mut snapshot.files;
        let mut retained = 0;
        for index in 0..files.len() {
            validate_context(context)?;
            if predicate.includes(metadata, &files[index])? {
                files.swap(index, retained);
                retained += 1;
            }
        }
        files.truncate(retained);
    }
    Ok(RewriteScope {
        sort_order,
        limited_files: predicate.limited_files(),
        limited_partitions: predicate.limited_partitions(),
        modified: predicate.modified,
    })
}

#[derive(Default)]
struct Selection {
    empty: bool,
    path: Option<Domain>,
    partition: Option<Domain>,
    modified: Option<Domain>,
    fields: BTreeMap<i32, Vec<(usize, PrimitiveType, Domain)>>,
    types: BTreeMap<i32, StructType>,
}

fn intersect(slot: &mut Option<Domain>, constraint: Domain) -> Result<(), ConnectorError> {
    *slot = Some(match slot.take() {
        Some(current) => current.intersect(&constraint)?,
        None => constraint,
    });
    Ok(())
}

impl Selection {
    fn bind(
        metadata: &TableMetadata,
        specs: &BTreeSet<i32>,
        filters: &[Filter],
    ) -> Result<Self, ConnectorError> {
        let mut result = Self::default();
        if filters.is_empty() {
            return Ok(result);
        }
        let schema = metadata.current_schema();
        let mut sources = BTreeMap::new();
        let visible = |name| {
            crate::typed_read::IcebergMetadataColumn::public_for_schema(
                schema,
                crate::schema_facts::row_lineage_enabled(metadata),
            )
            .any(|c| c.column_name() == name)
        };
        for filter in filters {
            match column(filter) {
                None => result.empty = true,
                Some("$path") if visible("$path") => {
                    intersect(&mut result.path, domain(filter, Kind::Varchar)?)?
                }
                Some("$partition") if visible("$partition") => {
                    intersect(&mut result.partition, domain(filter, Kind::Varchar)?)?
                }
                Some("$file_modified_time") if visible("$file_modified_time") => intersect(
                    &mut result.modified,
                    domain(filter, Kind::TimestampTzMicros)?,
                )?,
                Some(name) => {
                    let field = schema
                        .as_struct()
                        .fields()
                        .iter()
                        .find(|f| f.name.eq_ignore_ascii_case(name))
                        .ok_or_else(|| {
                            invalid(format!("Column '{name}' cannot be resolved"))
                                .with_public_failure_detail()
                        })?;
                    let Type::Primitive(primitive) = &*field.field_type else {
                        return Err(residual());
                    };
                    let kind = connector_value_type(primitive).ok_or_else(residual)?;
                    let entry = sources
                        .entry(field.id)
                        .or_insert_with(|| (primitive, Domain::all(kind)));
                    entry.1 = entry.1.intersect(&domain(filter, kind)?)?;
                }
            }
        }
        if sources.is_empty() && result.partition.is_none() {
            return Ok(result);
        }
        result.types =
            crate::read_snapshot::frozen_partition_types(metadata, schema).map_err(corrupt)?;
        let fallback = BTreeSet::from([metadata.default_partition_spec_id()]);
        for id in if specs.is_empty() { &fallback } else { specs } {
            let spec = metadata
                .partition_spec_by_id(*id)
                .ok_or_else(|| corrupt("Missing OPTIMIZE partition spec"))?;
            let types = result
                .types
                .get(id)
                .ok_or_else(|| corrupt("Missing OPTIMIZE partition type"))?;
            for (&source, &(primitive, ref constraint)) in &sources {
                let (index, field) = spec
                    .fields()
                    .iter()
                    .enumerate()
                    .find(|(_, field)| {
                        field.source_id == source
                            && transform_absorbs(primitive, &field.transform, constraint)
                    })
                    .ok_or_else(residual)?;
                let Type::Primitive(target) = &*types.fields()[index].field_type else {
                    return Err(residual());
                };
                let projected = crate::manifest::scan_pruning::project_partition(
                    field.transform,
                    primitive,
                    metadata.format_version(),
                    target,
                    constraint,
                )?
                .ok_or_else(residual)?;
                result
                    .fields
                    .entry(*id)
                    .or_default()
                    .push((index, target.clone(), projected));
            }
        }
        Ok(result)
    }

    fn limited_files(&self) -> bool {
        self.path.is_some() || self.modified.is_some()
    }
    fn limited_partitions(&self) -> bool {
        self.partition.is_some() || !self.fields.is_empty()
    }

    fn includes(
        &self,
        metadata: &TableMetadata,
        file: &crate::read_model::IcebergReadFile,
    ) -> Result<bool, ConnectorError> {
        if self.empty {
            return Ok(false);
        }
        if let Some(path) = &self.path
            && !path
                .values()
                .contains_value(&Value::Varchar(file.path.as_str().into()))?
        {
            return Ok(false);
        }
        if !self.limited_partitions() {
            return Ok(true);
        }
        let id = file
            .partition_spec_id
            .ok_or_else(|| corrupt("Missing OPTIMIZE data spec"))?;
        let spec = metadata
            .partition_spec_by_id(id)
            .ok_or_else(|| corrupt("Unknown OPTIMIZE data spec"))?;
        let values = file
            .partition_values
            .as_ref()
            .map(|p| p.fields())
            .unwrap_or_default();
        if values.len() != spec.fields().len() {
            return Err(corrupt("Invalid OPTIMIZE partition tuple"));
        }
        if let Some(domain) = &self.partition {
            let types = self
                .types
                .get(&id)
                .ok_or_else(|| corrupt("Unknown OPTIMIZE partition type"))?;
            let path = partition_path(spec, types, values);
            if !domain
                .values()
                .contains_value(&Value::Varchar(path.into()))?
            {
                return Ok(false);
            }
        }
        for (index, ty, domain) in self.fields.get(&id).into_iter().flatten() {
            match &values[*index] {
                None if domain.null_allowed() => (),
                None => return Ok(false),
                Some(Literal::Primitive(value)) => {
                    let bound = connector_value_ref(value, ty).ok_or_else(residual)?;
                    if !domain.overlaps_bounds(false, true, Some(bound), Some(bound))? {
                        return Ok(false);
                    }
                }
                _ => return Err(residual()),
            }
        }
        Ok(true)
    }
}

pub(crate) fn partition_path(
    spec: &PartitionSpec,
    types: &StructType,
    values: &[Option<Literal>],
) -> String {
    let mut path = String::new();
    for ((field, ty), value) in spec.fields().iter().zip(types.fields()).zip(values) {
        if !path.is_empty() {
            path.push('/')
        }
        let value = field
            .transform
            .to_human_string(&ty.field_type, value.as_ref());
        path.push_str(
            &url::form_urlencoded::Serializer::new(String::new())
                .append_pair(&field.name, &value)
                .finish(),
        );
    }
    path
}

pub(super) async fn filter_modified(
    files: &mut Vec<crate::read_model::IcebergReadFile>,
    modified: &Domain,
    binding: &crate::access_binding::IcebergReadBinding,
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    let cancellation = novarocks_fs::FileCancellation::from_connector_request(context);
    let mut retained = 0;
    for index in 0..files.len() {
        validate_context(context)?;
        let file = &files[index];
        let access = crate::fs_io::resolve_request_access_for_location(&file.path, binding).await?;
        let identity = novarocks_fs::FileIdentity::new(
            file.path.clone(),
            u64::try_from(file.size).map_err(|_| corrupt("Negative OPTIMIZE file size"))?,
            None,
        );
        let bound = access
            .handle()
            .bind(0, identity)
            .map_err(|e| super::unavailable(e.to_string()))?;
        let millis = bound
            .modification_time_ms(&cancellation)
            .await
            .map_err(|e| super::unavailable(e.to_string()))?;
        let micros = millis
            .checked_mul(1000)
            .ok_or_else(|| corrupt("File time outside timestamp range"))?;
        if modified
            .values()
            .contains_value(&Value::TimestampTzMicros(micros))?
        {
            files.swap(index, retained);
            retained += 1;
        }
    }
    files.truncate(retained);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_predicates_require_all_data_specs_and_respect_physical_column_names() {
        let metadata = super::super::tests::evolved_metadata();
        let id = metadata.default_partition_spec_id();
        let exact = Filter::Compare {
            column: "id".into(),
            operation: Op::Eq,
            value: Value::BigInt(7),
        };
        let both = BTreeSet::from([0, id]);
        let current = BTreeSet::from([id]);
        assert!(Selection::bind(&metadata, &both, std::slice::from_ref(&exact)).is_err());
        assert!(Selection::bind(&metadata, &current, &[exact]).is_ok());
        let shadow = Filter::Compare {
            column: "$path".into(),
            operation: Op::Eq,
            value: Value::Varchar("s3://bucket/a".into()),
        };
        assert!(Selection::bind(&metadata, &current, &[shadow]).is_err());
    }
}
