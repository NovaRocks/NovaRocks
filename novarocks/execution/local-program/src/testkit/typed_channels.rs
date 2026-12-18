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

//! Checked channel inputs shared by public graph tests and private storage checks.

use super::relational::{self as fixture, UnitInputs};
use crate::*;
use arrow_array::{RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Schema};
use novarocks_functions::{FunctionKind, FunctionValueType, PureKernelAbi};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueSchemaCreationScope,
};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub struct Control {
    pub failure: Option<(u32, CompileControlError)>,
    pub seen: Mutex<Vec<u32>>,
}

impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::LowerProgram);
        assert!(work <= 256);
        self.seen.lock().unwrap().push(work);
        if let Some((at, error)) = self.failure.clone()
            && work == at
        {
            Err(error)
        } else {
            Ok(())
        }
    }
}

pub fn i64_type(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, nullable)
}

pub fn site(node: usize, role: ProgramChannelLayoutRole, ordinal: u32) -> ProgramChannelSite {
    ProgramChannelSite::Layout {
        node: ProgramNodeId::new(node),
        role,
        ordinal,
    }
}

pub fn output(node: usize) -> ProgramChannelSite {
    site(node, ProgramChannelLayoutRole::NodeOutput, 0)
}

// Fragment tests keep the real graph/table alongside relation attachments;
// no checked expression wrapper supplies a second graph or type namespace.
#[derive(Clone, Debug)]
pub struct TypedFixture {
    pub graph: LocalProgramGraph,
    pub units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
    pub calls: ProgramResolvedCalls,
}

pub fn resolve_source(
    source: fixture::Fixture,
    tokens: Vec<(ProgramCallSite, novarocks_functions::PureCallSpecialization)>,
    control: &dyn PureCompileControl,
) -> Result<TypedFixture, ProgramResolvedCallsError> {
    let calls = ProgramResolvedCalls::try_new(&source.graph, &source.units, tokens, control)?;
    Ok(TypedFixture {
        graph: source.graph,
        units: source.units,
        calls,
    })
}

pub fn declared_expression_calls(
    inputs: UnitInputs<'_>,
    mut source: TypedFixture,
    types: &[FunctionValueType],
) -> TypedFixture {
    source.units = source
        .units
        .iter()
        .map(|unit| {
            let values = unit
                .definitions()
                .nodes()
                .iter()
                .zip(types)
                .map(|(node, ty)| {
                    let novarocks_expression::StaticExprKind::Constant(value) = node.kind() else {
                        panic!("fixture source is a checked integer constant")
                    };
                    match ty.data_type() {
                        DataType::Int64 => crate::testkit::integer_typed(
                            value.try_i64().unwrap().unwrap(),
                            ty.clone(),
                        ),
                        DataType::Int32 => crate::testkit::int32_typed(
                            value
                                .pool()
                                .array()
                                .as_any()
                                .downcast_ref::<arrow_array::Int32Array>()
                                .unwrap()
                                .value(value.ordinal() as usize),
                            ty.clone(),
                        ),
                        _ => panic!("fixture constant has no declared integer factory"),
                    }
                })
                .collect::<Vec<_>>();
            let roots = unit
                .roots()
                .iter()
                .map(|r| (r.definition.index(), r.demand))
                .collect::<Vec<_>>();
            crate::testkit::constant_unit(&values, &roots, inputs.catalog, inputs.environment)
        })
        .collect();
    source
}

pub fn expression_types(
    inputs: UnitInputs<'_>,
    source: TypedFixture,
    nullable: bool,
) -> TypedFixture {
    let count = source
        .units
        .iter()
        .map(|u| u.definitions().nodes().len())
        .max()
        .unwrap_or(0);
    declared_expression_calls(inputs, source, &vec![i64_type(nullable); count])
}

#[derive(Debug)]
pub struct CheckedChannels {
    pub fixture: TypedFixture,
    channels: ProgramTypedChannels,
}

impl std::ops::Deref for CheckedChannels {
    type Target = ProgramTypedChannels;
    fn deref(&self) -> &Self::Target {
        &self.channels
    }
}

impl CheckedChannels {
    pub fn channel_layout(
        &self,
        node: ProgramNodeId,
        role: ProgramChannelLayoutRole,
    ) -> Option<&StaticLayout> {
        self.channels
            .channel_layout(&self.fixture.graph, node, role)
    }
    pub fn channel_slot(&self, site: ProgramChannelSite) -> Option<SlotId> {
        self.channels.channel_slot(&self.fixture.graph, site)
    }
}

pub fn check_channels(
    fixture: TypedFixture,
    entries: Vec<(ProgramChannelSite, FunctionValueType)>,
    control: &dyn PureCompileControl,
) -> Result<CheckedChannels, ProgramChannelTypeError> {
    let channels = ProgramTypedChannels::try_new(
        &fixture.graph,
        &fixture.units,
        &fixture.calls,
        entries,
        control,
    )?;
    Ok(CheckedChannels { fixture, channels })
}

pub fn check_channels_created<H>(
    fixture: TypedFixture,
    entries: Vec<(ProgramChannelSite, FunctionValueType)>,
    creation: &mut dyn ValueSchemaCreationScope<H>,
    control: &dyn PureCompileControl,
) -> Result<CheckedChannels, ProgramCreationFailure<ProgramChannelTypeError, H>> {
    let channels = ProgramTypedChannels::try_new_with_creator_in(
        &fixture.graph,
        &fixture.units,
        &fixture.calls,
        entries,
        creation,
        control,
    )?;
    Ok(CheckedChannels { fixture, channels })
}

pub fn writer(inputs: UnitInputs<'_>) -> TypedFixture {
    let owner = Arc::new(fixture::Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = fixture::aggregate_catalog(owner.clone());
    let calls = resolve_source(
        fixture::writer_program(inputs, &owner, 1, 2),
        fixture::writer_tokens(inputs, &catalog, &owner),
        &Control::default(),
    )
    .unwrap();
    expression_types(inputs, calls, false)
}

pub fn writer_channels() -> Vec<(ProgramChannelSite, FunctionValueType)> {
    use ProgramChannelLayoutRole as Role;
    vec![
        output(0),
        output(1),
        output(2),
        site(1, Role::WriterProjection, 0),
        site(1, Role::WriterMultiplex, 0),
        site(2, Role::WriterMultiplex, 0),
        site(2, Role::WriterRootResult, 0),
        ProgramChannelSite::WriterFinalOutput {
            node: ProgramNodeId::new(2),
            call: 0,
        },
    ]
    .into_iter()
    .map(|key| (key, i64_type(false)))
    .collect()
}

pub fn values_program(fields: Vec<Field>) -> TypedFixture {
    let schema = Arc::new(Schema::new(fields));
    let arrays = schema
        .fields()
        .iter()
        .map(|field| new_null_array(field.data_type(), 1))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let slots = (0..schema.fields().len())
        .map(|ordinal| SlotId::new(u32::try_from(ordinal + 1).unwrap()))
        .collect::<Vec<_>>();
    let layout = StaticLayout::try_new(schema, slots.into()).unwrap();
    let profile = CompileProfile::new(
        NonZeroUsize::new(1).unwrap(),
        None,
        layout.identity().unwrap(),
        KernelAbiVersion::CURRENT,
    );

    let program = LocalProgramGraph::try_new(
        vec![ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values {
                values: StaticValues::try_new(batch, layout.clone()).unwrap(),
            },
            layout,
        )],
        ProgramNodeId::new(0),
        &[],
        profile,
        BindingRequirements::try_new(vec![]).unwrap(),
    )
    .unwrap();
    resolve_source(
        fixture::Fixture {
            graph: program,
            units: vec![],
        },
        vec![],
        &Control::default(),
    )
    .unwrap()
}

#[derive(Debug, Eq, PartialEq)]
pub struct CallerRefusal {
    pub operation: usize,
    pub original: u64,
}
