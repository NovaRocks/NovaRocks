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

use super::*;
use crate::builtin::catalogue::builtin_engine_function_catalog;
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, StructArray};
use novarocks_type_contract::{
    CompileControlError, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
    ExpressionEffectContext, ExpressionUseId, RelationCallId, RelationEffectContext,
    SemanticParameters,
};
use std::{num::NonZeroUsize, time::Duration};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("the fixed extrema kernel does not wait")
    }
}

fn sealed() -> PureEngineFunctionCatalog {
    let metadata = builtin_engine_function_catalog();
    let definitions = [
        ("min", FunctionKind::Aggregate),
        ("max", FunctionKind::Aggregate),
        (MvExtremumKernel::MinDelta.name(), FunctionKind::Aggregate),
        (MvExtremumKernel::MaxDelta.name(), FunctionKind::Aggregate),
        (MvExtremumKernel::MinApply.name(), FunctionKind::Scalar),
        (MvExtremumKernel::MaxApply.name(), FunctionKind::Scalar),
        (
            MvExtremumKernel::MinAppendApply.name(),
            FunctionKind::Scalar,
        ),
        (
            MvExtremumKernel::MaxAppendApply.name(),
            FunctionKind::Scalar,
        ),
    ];
    let mut builder = EngineFunctionCatalogBuilder::new();
    let ids = definitions
        .into_iter()
        .map(|(name, kind)| {
            let definition = metadata.definition(name, kind).unwrap();
            builder.register(definition.clone()).unwrap();
            definition
                .binding_declaration()
                .unwrap()
                .function_id()
                .clone()
        })
        .collect::<Vec<_>>();
    builder
        .seal_checked_pure(
            metadata
                .checked_pure_installations()
                .filter(|entry| ids.contains(&entry.identity().function)),
        )
        .unwrap()
}

fn value(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

fn count(nullable: bool) -> FunctionArgument {
    value(FunctionValueType::new(DataType::Int64, nullable))
}

fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}

fn selected_delta(
    catalog: &PureEngineFunctionCatalog,
    route: MvExtremumKernel,
    phase: AggregateKernelPhase,
) -> PreparedAggregateHandle {
    let arguments = [count(true), count(false)];
    let request = request(&arguments);
    let bound = route.bind(catalog.metadata(), request, &Control).unwrap();
    let selected = Arc::new(bound.selected);
    let context = RelationEffectContext::call(RelationCallId::new(91));
    let state_input_type = (!phase.consumes_logical_arguments()).then(|| {
        selected
            .aggregate
            .as_ref()
            .unwrap()
            .intermediate_type
            .clone()
    });
    let uses = [Some(ExpressionUseId::new(1)), Some(ExpressionUseId::new(2))];
    let source = match &state_input_type {
        Some(input) => CallArgumentUses::AggregateMerge {
            phase,
            state_context: ExpressionEffectContext {
                use_id: ExpressionUseId::new(17),
                region: EvaluationRegionId::new(0),
                demand: EvaluationDemand::Value,
            }
            .into(),
            state_input_type: input,
        },
        None => CallArgumentUses::SelectedChannels(&uses),
    };
    let specialized = catalog
        .prepare_fresh(
            CallEffectInput {
                function_id: &bound.function_id,
                kind: bound.kind,
                selected: &selected,
                request,
                argument_uses: source,
                context: context.into(),
                parameters: &SemanticParameters::try_new([]).unwrap(),
                environment: &[],
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            selected.clone(),
            PureCallPreparation::Aggregate {
                arguments: ScopedRelationalEffects::pure_value(context),
                options: AggregatePreparationOptions {
                    phase,
                    distinct: false,
                    order_keys: Arc::from([]),
                    state_input_type: state_input_type.clone(),
                    state_interpretation: None,
                },
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Aggregate(handle) = specialized.prepared() else {
        panic!("delta is an original selected aggregate kernel");
    };
    handle.clone()
}

fn open_state(handle: &PreparedAggregateHandle) -> AggregateStateColumn {
    let mut state = AggregateStateColumn::try_new(
        handle.clone(),
        crate::builtin::array_invocation_test_support::Host::with_limit(usize::MAX),
        NonZeroUsize::MIN,
    )
    .unwrap();
    state.push(&Control).unwrap();
    state
}

fn build(
    handle: &PreparedAggregateHandle,
    values: Vec<Option<i64>>,
    weights: Vec<i64>,
) -> ArrayRef {
    let mut state = open_state(handle);
    let rows = values.len();
    let values = Arc::new(Int64Array::from(values)) as ArrayRef;
    let weights = Arc::new(Int64Array::from(weights)) as ArrayRef;
    let args = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&weights),
    ];
    let input = SelectedAggregateUpdateInput::try_new(
        handle.contract(),
        Selection::all(rows),
        &args,
        &[],
        &Control,
    )
    .unwrap();
    state
        .prepare_update_batch(&vec![0; rows], input, &Control)
        .unwrap()
        .run(&Control)
        .unwrap();
    state.emit_evaluation(&[0], 1, &Control).unwrap()
}

fn merge(handle: &PreparedAggregateHandle, partial: ArrayRef) -> ArrayRef {
    let mut state = open_state(handle);
    let input = SelectedAggregateMergeInput::try_new(
        handle.contract(),
        Selection::all(partial.len()),
        EvaluatedArgument::Column(&partial),
        &Control,
    )
    .unwrap();
    state
        .prepare_merge_batch(&vec![0; partial.len()], input, &Control)
        .unwrap()
        .run(&Control)
        .unwrap();
    state.emit_evaluation(&[0], 1, &Control).unwrap()
}

fn apply(
    catalog: &PureEngineFunctionCatalog,
    route: MvExtremumKernel,
    receipt_type: &FunctionValueType,
    receipt: ArrayRef,
    old: [Option<i64>; 4],
    new_rows: i64,
) -> Result<ArrayRef, KernelFailure> {
    apply_with_group_retractions(catalog, route, receipt_type, receipt, old, new_rows, None)
}

fn apply_with_group_retractions(
    catalog: &PureEngineFunctionCatalog,
    route: MvExtremumKernel,
    receipt_type: &FunctionValueType,
    receipt: ArrayRef,
    old: [Option<i64>; 4],
    new_rows: i64,
    group_retractions: Option<i64>,
) -> Result<ArrayRef, KernelFailure> {
    let mut arguments = vec![
        count(true),
        count(true),
        count(true),
        count(true),
        value(receipt_type.clone()),
        count(false),
    ];
    arguments.extend(group_retractions.map(|_| count(false)));
    let request = request(&arguments);
    let bound = route.bind(catalog.metadata(), request, &Control).unwrap();
    let selected = Arc::new(bound.selected);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(13),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let uses = (1..=arguments.len() as u32)
        .map(|id| Some(ExpressionUseId::new(id)))
        .collect::<Vec<_>>();
    let specialized = catalog
        .prepare_fresh(
            CallEffectInput {
                function_id: &bound.function_id,
                kind: bound.kind,
                selected: &selected,
                request,
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                context: context.into(),
                parameters: &SemanticParameters::try_new([]).unwrap(),
                environment: &[],
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Unconditional,
            },
            selected.clone(),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Scalar(kernel) = specialized.prepared() else {
        panic!("repair decision has a checked selected scalar kernel");
    };
    let mut arrays = old
        .into_iter()
        .map(|lane| Arc::new(Int64Array::from(vec![lane])) as ArrayRef)
        .collect::<Vec<_>>();
    arrays.extend([receipt, Arc::new(Int64Array::from(vec![new_rows]))]);
    if let Some(rows) = group_retractions {
        arrays.push(Arc::new(Int64Array::from(vec![rows])));
    }
    let values = arrays
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let host = crate::builtin::array_invocation_test_support::Host::with_limit(usize::MAX);
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), Some(host.clone()))?;
    let result = instance
        .evaluate(Selection::all(1), &values, &Control)
        .map(|output| output.values().clone());
    drop(instance);
    host.released();
    result
}

fn fields(out: &ArrayRef) -> (bool, Option<i64>, i64, i64) {
    let out = out.as_any().downcast_ref::<StructArray>().unwrap();
    let count = |index| {
        let values = out
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        (!values.is_null(0)).then(|| values.value(0))
    };
    let repair = out
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap()
        .value(0);
    (repair, count(1), count(2).unwrap(), count(3).unwrap())
}

#[test]
fn mv_signed_extrema_checked_exchange_yields_ready_or_needs_repair() {
    let catalog = sealed();
    for (delta, apply_route, old, replacement) in [
        (MvExtremumKernel::MinDelta, MvExtremumKernel::MinApply, 5, 4),
        (
            MvExtremumKernel::MaxDelta,
            MvExtremumKernel::MaxApply,
            10,
            11,
        ),
    ] {
        let partial = selected_delta(&catalog, delta, AggregateKernelPhase::Partial);
        let final_stage = selected_delta(&catalog, delta, AggregateKernelPhase::Final);
        let receipt_type = final_stage.contract().final_type();
        let positive = build(&partial, vec![Some(replacement), None], vec![1, 100]);
        let negative = build(&partial, vec![Some(old)], vec![-1]);
        let both = arrow_select::concat::concat(&[positive.as_ref(), negative.as_ref()]).unwrap();
        let receipt = merge(&final_stage, both);
        let held = [Some(old), Some(1), Some(3), Some(3)];
        assert_eq!(
            fields(&apply(&catalog, apply_route, receipt_type, receipt, held, 3).unwrap()),
            (false, Some(replacement), 1, 3),
        );
        let removal = merge(&final_stage, negative);
        assert_eq!(
            fields(
                &apply(
                    &catalog,
                    apply_route,
                    receipt_type,
                    removal.clone(),
                    held,
                    2
                )
                .unwrap()
            ),
            (true, None, 0, 0),
        );
        let singleton = [Some(old), Some(1), Some(1), Some(1)];
        assert_eq!(
            fields(&apply(&catalog, apply_route, receipt_type, removal, singleton, 0).unwrap()),
            (false, None, 0, 0),
        );
    }
}

#[test]
fn mv_signed_extrema_checks_known_over_retract_before_better_or_empty() {
    use novarocks_failure_contract::FailureProjection;
    let catalog = sealed();
    let delta = selected_delta(
        &catalog,
        MvExtremumKernel::MinDelta,
        AggregateKernelPhase::Single,
    );
    let finish = MvExtremumKernel::MinApply;
    let receipt_type = delta.contract().final_type();
    let wrong_direction = [
        count(true),
        count(true),
        count(true),
        count(true),
        value(receipt_type.clone()),
        count(false),
    ];
    assert!(
        MvExtremumKernel::MaxApply
            .bind(catalog.metadata(), request(&wrong_direction), &Control)
            .is_err()
    );
    for (values, weights, old_rows, new_rows) in [
        (vec![Some(5), Some(4)], vec![-2, 1], 3, 2),
        (vec![Some(5)], vec![-2], 2, 0),
    ] {
        let receipt = build(&delta, values, weights);
        let held = [Some(5), Some(1), Some(old_rows), Some(old_rows)];
        let error = apply(&catalog, finish, receipt_type, receipt, held, new_rows).unwrap_err();
        assert_eq!(
            error.failure_fact().reason(),
            MV_AGGREGATE_STATE_INCONSISTENT
        );
        assert!(error.to_string().contains("retract"));
    }
}

#[test]
fn mv_signed_extrema_append_only_emits_three_lanes_and_fences_both_retractions() {
    use novarocks_failure_contract::FailureProjection;
    let catalog = sealed();
    let delta = selected_delta(
        &catalog,
        MvExtremumKernel::MinDelta,
        AggregateKernelPhase::Single,
    );
    let finish = MvExtremumKernel::MinAppendApply;
    let receipt_type = delta.contract().final_type();
    let old = [Some(5), Some(1), Some(2), Some(3)];
    let appended = build(&delta, vec![Some(4), None], vec![2, 1]);
    let result =
        apply_with_group_retractions(&catalog, finish, receipt_type, appended, old, 6, Some(0))
            .unwrap();
    let result = result.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(result.num_columns(), 3);
    for (value, expected) in result.columns().iter().zip([4, 2, 4]) {
        assert_eq!(
            value
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }

    for (value, rows) in [(Some(5), 0), (None, 1)] {
        let retraction = build(&delta, vec![value], vec![-1]);
        let error = apply_with_group_retractions(
            &catalog,
            finish,
            receipt_type,
            retraction,
            old,
            2,
            Some(rows),
        )
        .unwrap_err();
        assert_eq!(
            error.failure_fact().reason(),
            MV_AGGREGATE_STATE_INCONSISTENT
        );
        assert!(
            error
                .to_string()
                .contains("append-only extremum received retractions")
        );
    }
}
