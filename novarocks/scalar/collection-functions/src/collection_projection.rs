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

use std::sync::Arc;

use arrow_array::{Array as ArrowArray, ArrayRef, ListArray, MapArray, StructArray};
use arrow_schema::DataType;
use novarocks_functions::{
    AggregateStateAllocator, EngineFunctionCatalogBuilder, EvaluationCheckpoints,
    FunctionBindingError, FunctionBindingRequest, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError::NoRowError,
    FunctionVisibility::{Hidden, Public},
    FunctionVolatility, KernelEvaluationControl, KernelFailure, ScalarCallContract,
    ScalarCallInput, SelectedValues,
    authoring::{
        ArgumentControl, BatchAlgorithm, CompileCheckpoints, FunctionEffectDeclaration,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        ScalarFunctionFacts, ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
        ValueRelation, batch,
        row::{Array, BigInt, Map, Nested, RowFailure, RowFunction, RowInputs, RowResult, RowWork},
        row_field_ordinal,
    },
    collection_arrow::{ArrowSite, arrow_failure, select},
    compile_failure, invalid,
};
use novarocks_scalar_types::CompilePhase;

use crate::Profile;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let lengths = Profile::new("cardinality")?;
    let length =
        |argument| Signature::new(vec![argument], TypeSpec::Int64).with_collection_length_input();
    let array = length(TypeSpec::List(Box::new(TypeSpec::Any("T"))));
    let map = length(TypeSpec::Map(
        Box::new(TypeSpec::Any("K")),
        Box::new(TypeSpec::Any("V")),
    ));
    lengths.install(
        builder,
        Public,
        vec![
            lengths.row(array, NoRowError, ArrayLength),
            lengths.row(map, NoRowError, MapLength),
        ],
    )?;

    for (name, visibility, signature, null_behavior, implementation) in [
        (
            "map_entries",
            Public,
            ValueRelation::MapEntries,
            FunctionNullBehavior::Strict,
            batch(|_, _, _, _| Ok(Projection::Entries)),
        ),
        (
            "row",
            Hidden,
            ValueRelation::Row,
            FunctionNullBehavior::CalledOnNull,
            batch(|_, _, _, _| Ok(Projection::Construct)),
        ),
        (
            "__row_field",
            Hidden,
            ValueRelation::RowField,
            FunctionNullBehavior::CalledOnNull,
            batch(|_, request, _, control| {
                let mut work =
                    CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
                        .map_err(compile_failure)?;
                let result = row_field_ordinal(request, &mut work)
                    .map(Projection::Field)
                    .map_err(|error| match error {
                        FunctionBindingError::Control(error) => compile_failure(error),
                        _ => invalid("ROW field preparation lacks its exact ordinal"),
                    });
                work.finish_result(result, compile_failure)
            }),
        ),
    ] {
        let profile = Profile::new(name)?;
        builder.register_partial_scalar(
            "collection-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility,
                    description: "",
                },
                overloads: vec![ScalarOverload {
                    signature,
                    implementation,
                    implementation_id: profile.implementation_id,
                    effects: FunctionEffectDeclaration {
                        value_stability: FunctionVolatility::Immutable,
                        own_row_error: NoRowError,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        null_behavior,
                        argument_control: ArgumentControl::OrderedNull,
                        instance_state: FunctionInstanceState::None,
                        observable_effects: ObservableEffects::NONE,
                        environment_dependencies: Box::new([]),
                    },
                    result_type: None,
                    static_row_error: None,
                    preimage: None,
                    refine_effects: None,
                    dependencies: vec![],
                    may_raise_invocation_data: false,
                }],
            },
        )?;
    }
    Ok(())
}

// Both views read an offset difference. Even a LargeList offset fits BIGINT.
macro_rules! length {
    ($body:ident, $input:ty) => {
        struct $body;
        impl RowFunction for $body {
            type Inputs = $input;
            type Output = BigInt;
            type State = ();

            fn prepare(
                &self,
                _: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<(), KernelFailure> {
                Ok(())
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                value: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<i64>, RowFailure> {
                Ok(match value {
                    Some(collection) => RowResult::Value(collection.len() as i64),
                    None => RowResult::Null,
                })
            }
        }
    };
}

length!(ArrayLength, Array<Nested>);
length!(MapLength, Map<Nested, Nested>);

enum Projection {
    Entries,
    Construct,
    Field(usize),
}

impl BatchAlgorithm for Projection {
    type State = ();

    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let selection = input.selection();
        let target = input.contract().result_type().data_type();
        let values = match self {
            Self::Entries => {
                let [argument] = input.arguments() else {
                    return Err(invalid("map_entries requires one MAP argument"));
                };
                let map = argument
                    .array()
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(|| invalid("map_entries requires a Map carrier"))?;
                work.flush()?;
                let entries = project_entries(map, target)?;
                work.flush()?;
                select(*argument, &entries, None, selection, &mut work)?
            }
            Self::Construct => {
                let DataType::Struct(fields) = target else {
                    return Err(invalid("ROW constructor requires its frozen Struct result"));
                };
                let mut children = Vec::with_capacity(input.arguments().len());
                if fields.len() != input.arguments().len() {
                    return Err(invalid("ROW constructor width differs from its result"));
                }
                for (field, &argument) in fields.iter().zip(input.arguments()) {
                    work.step()?;
                    let child = select(argument, argument.array(), None, selection, &mut work)?;
                    // The checked carrier can declare a required nested field
                    // nullable. Arrow requires the exact child declaration when
                    // assembling the parent, even after row validation.
                    let expected = field.data_type();
                    if child.data_type() == expected {
                        children.push(child);
                        continue;
                    }
                    if !novarocks_scalar_types::arrow_data_types_exact_with_profile_and_nullability_observed::<KernelFailure>(
                        expected,
                        child.data_type(),
                        novarocks_scalar_types::ArrowTypeProfile::Value,
                        novarocks_scalar_types::CarrierNullabilityPolicy::Permissive,
                        || work.step(),
                    )? {
                        return Err(invalid("ROW child differs from its declared type"));
                    }
                    work.flush()?;
                    children.push(novarocks_functions::collection_arrow::cast_output(
                        child,
                        Some(expected),
                        "row",
                    )?);
                }
                work.flush()?;
                let result = StructArray::try_new_with_length(
                    fields.clone(),
                    children,
                    None,
                    selection.len(),
                )
                .map_err(|source| arrow_failure("row", ArrowSite::Construct, source))?;
                Arc::new(result) as ArrayRef
            }
            Self::Field(ordinal) => {
                let [argument, _] = input.arguments() else {
                    return Err(invalid(
                        "ROW projection requires the source and frozen ordinal",
                    ));
                };
                let row = argument
                    .array()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| invalid("ROW projection requires a Struct carrier"))?;
                let child = row
                    .columns()
                    .get(*ordinal)
                    .ok_or_else(|| invalid("ROW carrier lacks its frozen field ordinal"))?;
                select(*argument, child, Some(row), selection, &mut work)?
            }
        };
        let output = SelectedValues::try_new_observed::<KernelFailure>(
            selection,
            target,
            values,
            Box::default(),
            || work.step(),
        );
        work.finish_result(output)
    }
}

// The result has anonymous fields. Replace only the structural wrappers so a
// contiguous selection keeps the exact offsets, null mask and both columns.
fn project_entries(map: &MapArray, target: &DataType) -> Result<ArrayRef, KernelFailure> {
    let DataType::List(item) = target else {
        return Err(invalid("map_entries requires an ARRAY result"));
    };
    let DataType::Struct(fields) = item.data_type() else {
        return Err(invalid("map_entries requires ROW elements"));
    };
    let failed = |error| arrow_failure("map_entries", ArrowSite::Construct, error);
    let entries = StructArray::try_new_with_length(
        fields.clone(),
        map.entries().columns().to_vec(),
        map.entries().nulls().cloned(),
        map.entries().len(),
    )
    .map_err(failed)?;
    let list = ListArray::try_new(
        item.clone(),
        map.offsets().clone(),
        Arc::new(entries),
        map.nulls().cloned(),
    )
    .map_err(failed)?;
    Ok(Arc::new(list))
}

#[cfg(test)]
mod raw;
