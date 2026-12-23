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

//! Borrowed package root-source enumeration, not a domain grant or decoder.
//! No graph lookup, root legality, reference proof, writer recipe validation,
//! allocation request or MEM admission is supplied by this component.

use super::TypeCodecError;
use novarocks_proto::{physical_package_v2 as raw, physical_type_v2 as types};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum WriterTypeRootRole {
    Data,
    RowLineageData,
    RowLineageIdentity,
    PositionDeleteIdentity,
    PositionDeletePartition,
    DeletionVectorIdentity,
    DeletionVectorPartition,
    EqualityDelete,
}

#[derive(Clone, Copy, Debug)]
pub enum PackageTypeRootSource<'source> {
    Value(&'source types::ValueTypeDefinition),
    SchemaField {
        schema: &'source raw::SchemaDefinition,
        ordinal: usize,
        field_id: u32,
    },
    IpcField {
        pool: &'source raw::IpcConstantPool,
        field_id: u32,
    },
    WriterField {
        recipe: &'source raw::FrozenWriterRecipe,
        role: WriterTypeRootRole,
        ordinal: usize,
        binding: &'source raw::ConnectorWriteFieldBinding,
    },
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PackageTypeRootSourceFacts {
    pub value_root_count: usize,
    pub strict_field_root_count: usize,
    pub writer_recipe_count: usize,
    pub writer_field_root_count: usize,
    /// Necessary original inline/visited Vec backing only, never complete B.
    pub source_floor: usize,
    /// Covers this enumerator's one preparation and one full visit only.
    /// Visitor graph lookups, validation and other work belong to the caller.
    /// A repeated visit requires another caller-admitted contribution.
    pub cumulative_work_upper_bound: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TypeNamespace {
    Execution,
    Source,
}
impl TypeNamespace {
    pub(super) fn table(
        self,
        package: &raw::FragmentPackage,
    ) -> Result<&types::TypeTable, TypeCodecError> {
        match self {
            Self::Execution => package.types.as_ref().ok_or(TypeCodecError::InvalidShape(
                "package execution types are absent",
            )),
            Self::Source => package
                .source_fields
                .as_ref()
                .and_then(|owner| owner.shape.as_ref())
                .ok_or(TypeCodecError::InvalidShape(
                    "package source field shape is absent",
                )),
        }
    }
}
pub struct PackageTypeRootSources<'source> {
    namespace: TypeNamespace,
    package: &'source raw::FragmentPackage,
    facts: PackageTypeRootSourceFacts,
}

type RoleGroups<'a> = [Option<(WriterTypeRootRole, &'a Vec<raw::ConnectorWriteFieldBinding>)>; 2];

// One closed role decomposition is reused by preparation and visitation. It
// preserves original optional IDs/tokens rather than authenticating them.
fn writer_roles(recipe: &raw::FrozenWriterRecipe) -> Result<RoleGroups<'_>, TypeCodecError> {
    let input = recipe.input.as_ref().ok_or(TypeCodecError::InvalidShape(
        "writer type roots input is absent",
    ))?;
    let kind = input.kind.as_ref().ok_or(TypeCodecError::InvalidShape(
        "writer type roots input kind is absent",
    ))?;
    Ok(writer_field_groups(kind))
}

fn writer_field_groups(kind: &raw::connector_write_input_shape::Kind) -> RoleGroups<'_> {
    use WriterTypeRootRole::*;
    use raw::connector_write_input_shape::Kind;
    match kind {
        Kind::Data(input) => [Some((Data, &input.fields)), None],
        Kind::RowLineage(input) => [
            Some((RowLineageData, &input.data_fields)),
            Some((RowLineageIdentity, &input.row_identity_fields)),
        ],
        Kind::PositionDelete(input) => [
            Some((PositionDeleteIdentity, &input.identity_fields)),
            Some((PositionDeletePartition, &input.partition_source_fields)),
        ],
        Kind::DeletionVector(input) => [
            Some((DeletionVectorIdentity, &input.identity_fields)),
            Some((DeletionVectorPartition, &input.partition_source_fields)),
        ],
        Kind::EqualityDelete(input) => [Some((EqualityDelete, &input.equality_fields)), None],
    }
}

fn add(left: usize, right: usize) -> Result<usize, TypeCodecError> {
    left.checked_add(right)
        .ok_or_else(|| CompileControlError::ResourceExhausted.into())
}
fn mul(left: usize, right: usize) -> Result<usize, TypeCodecError> {
    left.checked_mul(right)
        .ok_or_else(|| CompileControlError::ResourceExhausted.into())
}
fn backing<T>(values: &Vec<T>) -> Result<usize, TypeCodecError> {
    mul(values.capacity(), size_of::<T>())
}

// Wire admission counts initialized records. Once Prost has materialized
// the DTO, the type graph also borrows the unused slots of these vectors.
// Include just that difference once, using the actual backing capacities.
pub(crate) fn type_source_spare_bytes_in(
    package: &raw::FragmentPackage,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, TypeCodecError> {
    fn spare<T>(items: &Vec<T>) -> Result<usize, TypeCodecError> {
        mul(items.capacity() - items.len(), size_of::<T>())
    }

    let mut bytes = add(spare(&package.schemas)?, spare(&package.constants)?)?;
    bytes = add(bytes, spare(&package.writes)?)?;
    let source = package.source_fields.as_ref();
    if let Some(fields) = source {
        bytes = add(bytes, spare(&fields.field_facts)?)?;
    }
    for table in [
        package.types.as_ref(),
        source.and_then(|fields| fields.shape.as_ref()),
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(bytes, spare(&table.carriers)?)?;
        bytes = add(bytes, spare(&table.fields)?)?;
        bytes = add(bytes, spare(&table.value_types)?)?;
        bytes = add(bytes, spare(&table.logical_types)?)?;
    }
    // The execution and source root floors also include field list backing.
    // Visit each header, independent of the number of fields. Absent writer
    // shapes have no arrays and keep their original validation point.
    for schema in &package.schemas {
        bytes = add(bytes, spare(&schema.field_ids)?)?;
        work.step()?;
    }
    for recipe in &package.writes {
        if let Some(kind) = recipe.input.as_ref().and_then(|input| input.kind.as_ref()) {
            for (_, fields) in writer_field_groups(kind).into_iter().flatten() {
                bytes = add(bytes, spare(fields)?)?;
            }
        }
        work.step()?;
    }
    Ok(bytes)
}

fn gate<H>(
    facts: &mut PackageTypeRootSourceFacts,
    package: &raw::FragmentPackage,
    source_retained_bytes: usize,
    admit: &mut impl FnMut(
        &PackageTypeRootSourceFacts,
    ) -> Result<
        (),
        crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>,
    >,
) -> Result<(), crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>> {
    // Closed scalar/header bookkeeping, preparation plus one full visit.
    // This is not fabricated graph work or a cooperative library-operation bound.
    let mut units = 128;
    for (count, multiplier) in [
        (facts.value_root_count, 16),
        (facts.strict_field_root_count, 16),
        (package.schemas.len(), 128),
        (package.constants.len(), 128),
        (facts.writer_recipe_count, 256),
        (facts.writer_field_root_count, 32),
    ] {
        units = add(units, mul(count, multiplier)?)?;
    }
    facts.cumulative_work_upper_bound = units;
    admit(facts)?;
    if facts.source_floor > source_retained_bytes {
        return Err(TypeCodecError::InvalidShape(
            "package type roots source invoice is understated",
        )
        .into());
    }
    Ok(())
}

/// Borrow the original raw owner and enumerate source classifications only.
/// The caller supplies its whole original-source invoice and owns its scope.
/// Known arithmetic/work refusals return before any later checkpoint. No type
/// tree walk, scratch initialization, allocation, copy, or control is created.
pub(super) fn prepare_package_type_root_sources_with_host<'source, H>(
    package: &'source raw::FragmentPackage,
    source_retained_bytes: usize,
    admit: &mut impl FnMut(
        &PackageTypeRootSourceFacts,
    ) -> Result<
        (),
        crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>,
    >,
    work: &mut CompileCheckpoints<'_>,
) -> Result<
    PackageTypeRootSources<'source>,
    crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>,
> {
    prepare_package_type_root_sources_namespace_with_host(
        package,
        TypeNamespace::Execution,
        source_retained_bytes,
        admit,
        work,
    )
}

pub(super) fn prepare_package_type_root_sources_namespace_with_host<'source, H>(
    package: &'source raw::FragmentPackage,
    namespace: TypeNamespace,
    source_retained_bytes: usize,
    admit: &mut impl FnMut(
        &PackageTypeRootSourceFacts,
    ) -> Result<
        (),
        crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>,
    >,
    work: &mut CompileCheckpoints<'_>,
) -> Result<
    PackageTypeRootSources<'source>,
    crate::host_projection_v2::ProjectionFailure<TypeCodecError, H>,
> {
    let mut facts = PackageTypeRootSourceFacts {
        value_root_count: namespace
            .table(package)
            .map_or(0, |table| table.value_types.len()),
        writer_recipe_count: package.writes.len(),
        source_floor: size_of::<raw::FragmentPackage>(),
        ..Default::default()
    };
    for bytes in [
        backing(&package.schemas)?,
        backing(&package.constants)?,
        backing(&package.writes)?,
    ] {
        facts.source_floor = add(facts.source_floor, bytes)?;
    }
    if let Ok(table) = namespace.table(package) {
        facts.source_floor = add(facts.source_floor, backing(&table.value_types)?)?;
    }
    gate(&mut facts, package, source_retained_bytes, admit)?;
    let table = namespace.table(package);
    work.step()?;
    table?;
    for schema in if namespace == TypeNamespace::Execution {
        package.schemas.as_slice()
    } else {
        &[]
    } {
        facts.strict_field_root_count = add(facts.strict_field_root_count, schema.field_ids.len())?;
        facts.source_floor = add(facts.source_floor, backing(&schema.field_ids)?)?;
        gate(&mut facts, package, source_retained_bytes, admit)?;
        work.step()?;
    }
    for pool in if namespace == TypeNamespace::Source {
        package.constants.as_slice()
    } else {
        &[]
    } {
        if pool.source_field_id.is_some() {
            facts.strict_field_root_count = add(facts.strict_field_root_count, 1)?;
        }
        gate(&mut facts, package, source_retained_bytes, admit)?;
        work.step()?;
    }
    for recipe in if namespace == TypeNamespace::Source {
        package.writes.as_slice()
    } else {
        &[]
    } {
        let groups = writer_roles(recipe);
        // A successful closed shape lookup already exposes both role headers.
        // Admit all their known counts/backing before observing that lookup,
        // so a pending quantum cannot replace its originating resource refusal.
        if let Ok(groups) = &groups {
            for (_, fields) in groups.iter().flatten() {
                facts.writer_field_root_count = add(facts.writer_field_root_count, fields.len())?;
                facts.source_floor = add(facts.source_floor, backing(fields)?)?;
            }
        }
        gate(&mut facts, package, source_retained_bytes, admit)?;
        work.step()?;
        // An ordinary shape error retains its completed lookup observation.
        for _ in groups?.into_iter().flatten() {
            work.step()?;
        }
    }
    Ok(PackageTypeRootSources {
        namespace,
        package,
        facts,
    })
}

pub fn prepare_package_type_root_sources<'source>(
    package: &'source raw::FragmentPackage,
    source_retained_bytes: usize,
    admit: &mut impl FnMut(&PackageTypeRootSourceFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PackageTypeRootSources<'source>, TypeCodecError> {
    prepare_package_type_root_sources_with_host::<std::convert::Infallible>(
        package,
        source_retained_bytes,
        &mut |facts| admit(facts).map_err(Into::into),
        work,
    )
    .map_err(crate::host_projection_v2::ProjectionFailure::without_host)
}

impl<'source> PackageTypeRootSources<'source> {
    pub fn facts(&self) -> PackageTypeRootSourceFacts {
        self.facts
    }

    /// The actual raw owner, never equality of a foreign clone, binds this loan.
    pub fn table_for(
        &self,
        package: &raw::FragmentPackage,
    ) -> Result<&'source types::TypeTable, TypeCodecError> {
        if !std::ptr::eq(self.package, package) {
            return Err(TypeCodecError::InvalidShape(
                "package type roots belong to another raw package",
            ));
        }
        self.namespace.table(self.package)
    }

    /// No own entry/footer. One admitted visit emits source order and repeated
    /// occurrences; the visitor owns its own additional work and contributions.
    pub fn visit<E: From<TypeCodecError>>(
        &self,
        visitor: &mut impl FnMut(
            PackageTypeRootSource<'source>,
            &mut CompileCheckpoints<'_>,
        ) -> Result<(), E>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), E> {
        fn emit<'a, E: From<TypeCodecError>>(
            source: PackageTypeRootSource<'a>,
            visitor: &mut impl FnMut(
                PackageTypeRootSource<'a>,
                &mut CompileCheckpoints<'_>,
            ) -> Result<(), E>,
            work: &mut CompileCheckpoints<'_>,
        ) -> Result<(), E> {
            work.step().map_err(TypeCodecError::from).map_err(E::from)?;
            visitor(source, work)
        }
        let table = self.table_for(self.package).map_err(E::from)?;
        for value in &table.value_types {
            emit(PackageTypeRootSource::Value(value), visitor, work)?;
        }
        for schema in if self.namespace == TypeNamespace::Execution {
            self.package.schemas.as_slice()
        } else {
            &[]
        } {
            work.step().map_err(TypeCodecError::from).map_err(E::from)?;
            for (ordinal, &field_id) in schema.field_ids.iter().enumerate() {
                emit(
                    PackageTypeRootSource::SchemaField {
                        schema,
                        ordinal,
                        field_id,
                    },
                    visitor,
                    work,
                )?;
            }
        }
        for pool in if self.namespace == TypeNamespace::Source {
            self.package.constants.as_slice()
        } else {
            &[]
        } {
            let field_id = pool.source_field_id;
            work.step().map_err(TypeCodecError::from).map_err(E::from)?;
            if let Some(field_id) = field_id {
                emit(
                    PackageTypeRootSource::IpcField { pool, field_id },
                    visitor,
                    work,
                )?;
            }
        }
        for recipe in if self.namespace == TypeNamespace::Source {
            self.package.writes.as_slice()
        } else {
            &[]
        } {
            let groups = writer_roles(recipe);
            work.step().map_err(TypeCodecError::from).map_err(E::from)?;
            for (role, fields) in groups.map_err(E::from)?.into_iter().flatten() {
                work.step().map_err(TypeCodecError::from).map_err(E::from)?;
                for (ordinal, binding) in fields.iter().enumerate() {
                    emit(
                        PackageTypeRootSource::WriterField {
                            recipe,
                            role,
                            ordinal,
                            binding,
                        },
                        visitor,
                        work,
                    )?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
