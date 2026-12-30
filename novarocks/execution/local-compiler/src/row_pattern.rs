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

//! Lower one checked row pattern node. The navigated reads form their own
//! layout, which is the only input its conditions see.

use crate::{
    FragmentCreationError, assert_rows::reserve_vec, expressions::RootMap,
    lowering::FragmentCompileError, typed_layout,
};
use novarocks_local_program::{
    LocalRowPattern, ProgramNodeId, ProgramNodeKind, SlotId, StaticLayout, StreamOrderingKey,
};
use novarocks_physical_plan::{
    Fragment, FragmentPackage, NullOrdering, PhysicalNode, ResultPort, RowPatternSpec,
    SortDirection, ValueId,
};
use novarocks_scalar_types::{
    CompileCheckpoints, RowPatternRead, RowPatternSource, ValueSchemaCreation,
};

/// The condition port: one nullable channel per read, in read order.
pub(crate) fn reads_layout<H>(
    fragment: &Fragment,
    node: &PhysicalNode,
    spec: &RowPatternSpec,
    slots: &[SlotId],
    work: &mut CompileCheckpoints<'_>,
    creation: &mut ValueSchemaCreation<'_, H>,
) -> Result<StaticLayout, FragmentCreationError<H>> {
    let mut values = Vec::new();
    reserve_vec(&mut values, spec.reads.len(), work)?;
    values.extend(spec.reads.iter().map(|read| read.output));
    layout(
        fragment,
        node,
        "local_pattern_read",
        None,
        &values,
        slots,
        work,
        creation,
    )
}

fn layout<H>(
    fragment: &Fragment,
    node: &PhysicalNode,
    prefix: &str,
    result: Option<&ResultPort>,
    values: &[ValueId],
    slots: &[SlotId],
    work: &mut CompileCheckpoints<'_>,
    creation: &mut ValueSchemaCreation<'_, H>,
) -> Result<StaticLayout, FragmentCreationError<H>> {
    let mut typed =
        typed_layout::TypedLayoutBuilder::new_with_creation(values.len(), work, creation)?;
    for (ordinal, value) in values.iter().enumerate() {
        let ty = &fragment
            .values()
            .get(value)
            .ok_or(FragmentCompileError::Invalid("missing row pattern value"))?
            .ty;
        let name = match result {
            Some(result) => {
                let field = result
                    .fields
                    .get(ordinal)
                    .ok_or(FragmentCompileError::Invalid(
                        "missing row pattern result label",
                    ))?;
                let label = field.alias.as_deref().unwrap_or(&field.name);
                typed_layout::copy_name_with_creation(label, work, creation)?
            }
            None => typed_layout::local_name_with_creation(
                prefix,
                node.id.get(),
                ordinal,
                work,
                creation,
            )?,
        };
        typed.push_with_creation(ty, name, work, creation)?;
        work.step()?;
    }
    Ok(typed.finish_with_creation(slots, work, creation)?)
}

pub(crate) struct Input<'a> {
    pub node: ProgramNodeId,
    pub values: &'a [ValueId],
    pub layout: &'a StaticLayout,
}

impl Input<'_> {
    fn slot(
        &self,
        value: ValueId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<SlotId, FragmentCompileError> {
        for (column, slot) in self.values.iter().zip(self.layout.slots()) {
            work.step()?;
            if *column == value {
                return Ok(*slot);
            }
        }
        Err(FragmentCompileError::Invalid(
            "row pattern value is outside its input",
        ))
    }

    fn reads(
        &self,
        reads: &[RowPatternRead<ValueId, ValueId>],
        outputs: &[SlotId],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Box<[RowPatternRead<SlotId, SlotId>]>, FragmentCompileError> {
        if reads.len() != outputs.len() {
            return Err(FragmentCompileError::Invalid(
                "row pattern read channels differ",
            ));
        }
        let mut lowered = Vec::new();
        reserve_vec(&mut lowered, reads.len(), work)?;
        for (read, output) in reads.iter().zip(outputs) {
            lowered.push(RowPatternRead {
                source: match read.source {
                    RowPatternSource::Input(input) => {
                        RowPatternSource::Input(self.slot(input, work)?)
                    }
                    RowPatternSource::Classifier => RowPatternSource::Classifier,
                    RowPatternSource::MatchNumber => RowPatternSource::MatchNumber,
                },
                navigation: read.navigation.clone(),
                output: *output,
            });
        }
        Ok(lowered.into_boxed_slice())
    }
}

/// `slots` is the planned output: the input slots, then one per measure.
pub(crate) fn lower<H>(
    package: &FragmentPackage,
    node: &PhysicalNode,
    spec: &RowPatternSpec,
    input: Input<'_>,
    reads_layout: StaticLayout,
    expressions: &RootMap,
    slots: &[SlotId],
    work: &mut CompileCheckpoints<'_>,
    creation: &mut ValueSchemaCreation<'_, H>,
) -> Result<(ProgramNodeKind, StaticLayout), FragmentCreationError<H>> {
    let mut partition_by = Vec::new();
    reserve_vec(&mut partition_by, spec.partition_by.len(), work)?;
    for key in &spec.partition_by {
        partition_by.push(input.slot(*key, work)?);
    }
    let mut order_by = Vec::new();
    reserve_vec(&mut order_by, spec.order_by.len(), work)?;
    for key in &spec.order_by {
        order_by.push(StreamOrderingKey {
            slot: input.slot(key.value, work)?,
            ascending: key.direction == SortDirection::Ascending,
            nulls_first: key.null_ordering == NullOrdering::First,
        });
    }
    let mut definitions = Vec::new();
    reserve_vec(&mut definitions, spec.definitions.len(), work)?;
    for (label, root) in &spec.definitions {
        work.step()?;
        let condition = expressions.get(root).ok_or(FragmentCompileError::Invalid(
            "missing lowered row pattern condition",
        ))?;
        definitions.push((*label, *condition));
    }
    let measures = slots
        .get(input.layout.slots().len()..)
        .ok_or(FragmentCompileError::Invalid(
            "row pattern output width differs",
        ))?;
    let program = LocalRowPattern {
        partition_by: partition_by.into_boxed_slice(),
        order_by: order_by.into_boxed_slice(),
        labels: spec.labels.clone(),
        pattern: spec.pattern.clone(),
        skip: spec.skip.clone(),
        output: spec.output,
        reads: input.reads(&spec.reads, reads_layout.slots(), work)?,
        reads_layout,
        definitions: definitions.into_boxed_slice(),
        measures: input.reads(&spec.measures, measures, work)?,
    };
    // The result labels apply when the matches are the result.
    let result = package
        .result()
        .filter(|result| result.output.columns == node.output.columns);
    let output = layout(
        package.fragment(),
        node,
        "local_pattern",
        result,
        &node.output.columns,
        slots,
        work,
        creation,
    )?;
    Ok((
        ProgramNodeKind::RowPattern {
            input: input.node,
            spec: Box::new(program),
        },
        output,
    ))
}
