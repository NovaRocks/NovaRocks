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

//! Exact connector-output and writer-input links in one checked local graph.
//!
//! This checks borrowed public recipes, not connector private facts again. The
//! compiler still owns physical-source/token correspondence and provenance.

use std::{collections::BTreeMap, fmt};

use novarocks_connector_api::ConnectorWriteRecipe;
use novarocks_connector_types::ConnectorReadPublicFacts;
#[cfg(test)]
use novarocks_scalar_types::arrow_data_types_exact;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    ValueTypeError, arrow_fields_exact,
};

use crate::{
    ProgramChannelLayoutRole, ProgramChannelSite, ProgramNodeId, ProgramNodeKind,
    ProgramTypedChannels, StaticLayout,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorLinkError {
    Control(CompileControlError),
    ValueType(ValueTypeError),
    MissingWriterRecipe(ProgramNodeId),
    UnexpectedWriterRecipe(ProgramNodeId),
    ColumnCount(ProgramNodeId),
    SchemaMetadata(ProgramNodeId),
    FieldMismatch { node: ProgramNodeId, ordinal: u32 },
    MissingChannel(ProgramChannelSite),
    TypeMismatch(ProgramChannelSite),
    OrdinalOverflow(ProgramNodeId),
}
impl From<CompileControlError> for ConnectorLinkError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl From<novarocks_scalar_types::ExecutionValueTypeError> for ConnectorLinkError {
    fn from(error: novarocks_scalar_types::ExecutionValueTypeError) -> Self {
        Self::ValueType(ValueTypeError::from(error))
    }
}

impl From<ValueTypeError> for ConnectorLinkError {
    fn from(error: ValueTypeError) -> Self {
        Self::ValueType(error)
    }
}
impl fmt::Display for ConnectorLinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid local connector link: {self:?}")
    }
}
impl std::error::Error for ConnectorLinkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(error) => Some(error),
            Self::ValueType(error) => Some(error),
            _ => None,
        }
    }
}

/// Require compiled scan sources and precisely one recipe per actual writer.
/// Arrow/schema helpers below remain opaque bounded-by-owner operations:
/// checkpoints surround them but do not certify their internal work quantum
/// or authorize allocations. No fields, recipes or capabilities are copied.
pub(crate) fn validate_connector_column_links(
    graph: &crate::LocalProgramGraph,
    channels: &crate::ProgramTypedChannels,
    writes: &BTreeMap<ProgramNodeId, ConnectorWriteRecipe>,
    control: &dyn PureCompileControl,
) -> Result<(), ConnectorLinkError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = validate_core(graph, channels, writes, &mut work);
    // Preserve a first control refusal; ordinary errors and success must still
    // observe their completed tail before returning to the final program owner.
    if matches!(result, Err(ConnectorLinkError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

fn validate_core(
    graph: &crate::LocalProgramGraph,
    channels: &crate::ProgramTypedChannels,
    writes: &BTreeMap<ProgramNodeId, ConnectorWriteRecipe>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConnectorLinkError> {
    for (index, node) in graph.nodes().iter().enumerate() {
        let id = ProgramNodeId::new(index);
        let kind = node.kind();
        work.step()?;
        match kind {
            ProgramNodeKind::Scan { source, .. } => {
                validate_read(
                    id,
                    source.frozen().public_facts(),
                    node.output_layout(),
                    channels,
                    work,
                )?;
            }
            ProgramNodeKind::TableWriter { projection, .. } => {
                let recipe = writes.get(&id);
                work.step()?;
                let recipe = recipe.ok_or(ConnectorLinkError::MissingWriterRecipe(id))?;
                let input = recipe.draft().input();
                let count_matches =
                    input.field_count() == projection.layout.schema().fields().len();
                work.step()?;
                if !count_matches {
                    return Err(ConnectorLinkError::ColumnCount(id));
                }
                for (ordinal, (binding, actual)) in input
                    .fields_iter()
                    .zip(projection.layout.schema().fields())
                    .enumerate()
                {
                    let ordinal = ordinal_id(id, ordinal)?;
                    let expected = binding.field();
                    work.step()?;
                    if !projection.layout.is_typed() {
                        return Err(ConnectorLinkError::TypeMismatch(
                            ProgramChannelSite::Layout {
                                node: id,
                                role: ProgramChannelLayoutRole::WriterProjection,
                                ordinal,
                            },
                        ));
                    }
                    {
                        let site = ProgramChannelSite::Layout {
                            node: id,
                            role: ProgramChannelLayoutRole::WriterProjection,
                            ordinal,
                        };
                        let ty = channel(channels, site, work)?;
                        let signed = binding
                            .execution_type()
                            .ok_or(ConnectorLinkError::TypeMismatch(site))?;
                        // The complete connector-signed value contract owns
                        // semantics. Format attributes remain in the recipe.
                        // Only root NULL differs as a writer row obligation.
                        if actual.is_nullable() != ty.nullable()
                            || !signed.same_physical_binding_ignoring_root_nullability_observed(
                                ty,
                                || {
                                    work.step()?;
                                    Ok::<_, ConnectorLinkError>(())
                                },
                            )?
                        {
                            return Err(ConnectorLinkError::TypeMismatch(site));
                        }
                        work.step()?;
                        if expected.name().len() != actual.name().len() {
                            return Err(ConnectorLinkError::FieldMismatch { node: id, ordinal });
                        }
                        for (expected, actual) in expected
                            .name()
                            .as_bytes()
                            .chunks(1024)
                            .zip(actual.name().as_bytes().chunks(1024))
                        {
                            for _ in expected {
                                work.step()?;
                            }
                            if expected != actual {
                                return Err(ConnectorLinkError::FieldMismatch {
                                    node: id,
                                    ordinal,
                                });
                            }
                        }
                        if !signed
                            .typed_binding()
                            .layout()
                            .matches_projection_observed(actual.data_type(), |units| {
                                for _ in 0..units {
                                    work.step()?;
                                }
                                Ok::<_, ConnectorLinkError>(())
                            })?
                        {
                            return Err(ConnectorLinkError::FieldMismatch { node: id, ordinal });
                        }
                        continue;
                    }
                }
            }
            _ => {}
        }
    }
    // A recipe for a finish, nonwriter or unknown node cannot be hidden by
    // successful validation of the actual writers.
    for id in writes.keys() {
        let matches = graph
            .nodes()
            .get(id.index())
            .is_some_and(|node| matches!(node.kind(), ProgramNodeKind::TableWriter { .. }));
        work.step()?;
        if !matches {
            return Err(ConnectorLinkError::UnexpectedWriterRecipe(*id));
        }
    }
    Ok(())
}

fn validate_read(
    node: ProgramNodeId,
    facts: &ConnectorReadPublicFacts,
    layout: &StaticLayout,
    channels: &ProgramTypedChannels,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConnectorLinkError> {
    let expected = facts.schema();
    let actual = layout.schema();
    let count_matches = expected.fields().len() == actual.fields().len();
    work.step()?;
    if !count_matches {
        return Err(ConnectorLinkError::ColumnCount(node));
    }
    // Schema-level metadata is separate from root/nested Field metadata.
    work.flush()?;
    let metadata_matches = expected.metadata() == actual.metadata();
    work.flush()?;
    if !metadata_matches {
        return Err(ConnectorLinkError::SchemaMetadata(node));
    }
    for (ordinal, (expected, actual)) in expected.fields().iter().zip(actual.fields()).enumerate() {
        let ordinal = ordinal_id(node, ordinal)?;
        work.step()?;
        require_field(node, ordinal, expected, actual, work)?;
        let site = ProgramChannelSite::Layout {
            node,
            role: ProgramChannelLayoutRole::NodeOutput,
            ordinal,
        };
        let ty = channel(channels, site, work)?;
        // The read owner stores explicit root identities even when the Field
        // has no duplicate root tag. Never substitute Field/carrier inference.
        work.flush()?;
        let matches = facts.matches_value_type(ordinal as usize, ty);
        work.flush()?;
        if !matches {
            return Err(ConnectorLinkError::TypeMismatch(site));
        }
    }
    Ok(())
}

fn channel<'a>(
    channels: &'a ProgramTypedChannels,
    site: ProgramChannelSite,
    work: &mut CompileCheckpoints<'_>,
) -> Result<&'a FunctionValueType, ConnectorLinkError> {
    let ty = channels.channel_type(site);
    work.step()?;
    ty.ok_or(ConnectorLinkError::MissingChannel(site))
}

fn require_field(
    node: ProgramNodeId,
    ordinal: u32,
    expected: &arrow_schema::Field,
    actual: &arrow_schema::Field,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConnectorLinkError> {
    work.flush()?;
    let matches = arrow_fields_exact(expected, actual);
    work.flush()?;
    if matches {
        Ok(())
    } else {
        Err(ConnectorLinkError::FieldMismatch { node, ordinal })
    }
}

#[cfg(test)]
fn require_carrier(
    expected: &arrow_schema::DataType,
    actual: &FunctionValueType,
    site: ProgramChannelSite,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ConnectorLinkError> {
    work.flush()?;
    let matches = arrow_data_types_exact(expected, actual.data_type());
    work.flush()?;
    if matches {
        Ok(())
    } else {
        Err(ConnectorLinkError::TypeMismatch(site))
    }
}

fn ordinal_id(node: ProgramNodeId, ordinal: usize) -> Result<u32, ConnectorLinkError> {
    u32::try_from(ordinal).map_err(|_| ConnectorLinkError::OrdinalOverflow(node))
}

#[cfg(test)]
mod tests;
