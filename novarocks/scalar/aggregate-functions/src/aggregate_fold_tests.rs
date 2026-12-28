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
//! Prepare and execute the installed grouped or window owner with actual
//! host accounting. Used by aggregates backed by the shared frame fold.

use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use arrow_array::ArrayRef;
use novarocks_functions::testkit::output_contract::{Stage, assert_aggregate, assert_values};
use novarocks_functions::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::sync::Arc;

use novarocks_scalar_types::{
    CallProofScope, CompileControlError, DecimalOverflowPolicy, ExpressionUseId, RelationCallId,
    RelationEffectContext, SemanticParameters,
};
use std::mem::MaybeUninit;

pub(crate) struct Compile;
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub(crate) fn prepare(
    name: &str,
    types: &[FunctionValueType],
    distinct: bool,
    window: bool,
) -> PreparedPureKernel {
    let args = types
        .iter()
        .cloned()
        .map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
        .collect::<Vec<_>>();
    prepare_arguments(name, &args, distinct, window)
}

pub(crate) fn prepare_arguments(
    name: &str,
    args: &[FunctionArgument],
    distinct: bool,
    window: bool,
) -> PreparedPureKernel {
    prepare_ordered(name, args, distinct, window, Arc::from([]))
}

pub(crate) fn prepare_ordered(
    name: &str,
    args: &[FunctionArgument],
    distinct: bool,
    window: bool,
    order_keys: Arc<[AggregateOrderKey]>,
) -> PreparedPureKernel {
    let catalog = crate::catalogue::builtin_engine_function_catalog();
    let uses = (0..args.len())
        .map(|i| Some(ExpressionUseId::new((i + 1) as u32)))
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        arguments: args,
        logical_argument_count: args.len() - order_keys.len(),
        expected_result_type: None,
    };
    let bound = catalog
        .resolve_bound_trusted(name, FunctionKind::Aggregate, request, &Compile)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let context = RelationEffectContext::call(RelationCallId::new(1));
    let arguments = ScopedRelationalEffects::pure_value(context);
    let options = AggregatePreparationOptions {
        state_interpretation: None,
        phase: AggregateKernelPhase::Single,
        distinct,
        order_keys,
        state_input_type: None,
    };
    let preparation = if window {
        PureCallPreparation::AggregateWindow {
            arguments,
            options: AggregateWindowPreparationOptions {
                aggregate: options,
                window: WindowCallOptions::try_new(None, false, &Compile).unwrap(),
            },
        }
    } else {
        PureCallPreparation::Aggregate { arguments, options }
    };
    let mut prepared = catalog
        .prepare_fresh_selected(
            CallEffectInput {
                function_id: &bound.function_id,
                kind: FunctionKind::Aggregate,
                selected: &selected,
                request,
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                context: context.into(),
                parameters: &SemanticParameters::try_new([]).unwrap(),
                environment: &[],
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            selected.clone(),
            preparation,
            &Compile,
        )
        .unwrap();
    if !window {
        prepared.prepare_local_aggregate_stages(&Compile).unwrap();
    }
    prepared.into_prepared()
}

/// White-box kernels can build either stage in any phase, so the caller names
/// the stage it built.
#[track_caller]
pub(crate) fn assert_state(contract: &AggregateCallContract, output: &ArrayRef) {
    assert_values(
        Stage::AggregateIntermediate,
        contract.call().function_id(),
        output,
        contract.intermediate_type(),
    );
}

#[track_caller]
pub(crate) fn assert_final(contract: &AggregateCallContract, output: &ArrayRef) {
    assert_values(
        Stage::AggregateFinal,
        contract.call().function_id(),
        output,
        contract.final_type(),
    );
}

pub(crate) fn run_columns(kernel: &PreparedAggregateHandle, columns: &[ArrayRef]) -> ArrayRef {
    let layout = kernel.state_layout();
    let mut storage = vec![MaybeUninit::<u8>::uninit(); layout.size() + layout.align()];
    let offset = storage.as_ptr().align_offset(layout.align());
    let storage = &mut storage[offset..offset + layout.size()];
    let values = &columns[0];
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut states = [kernel
        .initialize_in_with_allocator(storage, Some(host.clone()), &control)
        .unwrap()];
    let mapping = vec![0; values.len()];
    let arguments = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let selection = Selection::all(values.len());
    if kernel.contract().phase().consumes_logical_arguments() {
        let batch = SelectedAggregateUpdateInput::try_new(
            kernel.contract(),
            selection,
            &arguments,
            &[],
            &control,
        )
        .unwrap();
        kernel
            .prepare_update_batch(&mut states, &mapping, batch, &control)
            .unwrap()
            .run(&control)
            .unwrap();
    } else {
        let batch = SelectedAggregateMergeInput::try_new(
            kernel.contract(),
            selection,
            arguments[0],
            &control,
        )
        .unwrap();
        kernel
            .prepare_merge_batch(&mut states, &mapping, batch, &control)
            .unwrap()
            .run(&control)
            .unwrap();
    }
    let allocated = host
        .ledger
        .lock()
        .unwrap()
        .blocks
        .iter()
        .map(|(_, layout)| layout.size())
        .sum::<usize>();
    assert_eq!(states[0].retained_heap_bytes(), allocated);
    let result = kernel
        .emit(&states, &[0], 1, &control)
        .inspect(|out| assert_aggregate(kernel.contract(), out))
        .unwrap();
    drop(states);
    clean(&host);
    result
}

#[path = "aggregate_public_qdigest/tests.rs"]
mod qdigest;
