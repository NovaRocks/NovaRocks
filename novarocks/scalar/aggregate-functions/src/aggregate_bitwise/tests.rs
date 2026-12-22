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
//! Exercise the actual installed Single and its derived local stages.

use super::*;
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use arrow_array::BinaryArray;
use novarocks_scalar_types::{
    CallProofScope, CompileControlError, DecimalOverflowPolicy, ExpressionUseId, RelationCallId,
    RelationEffectContext, SemanticParameters, ValueLogicalType,
};
use std::mem::MaybeUninit;

struct Compile;
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn prepare(name: &str, ty: FunctionValueType, distinct: bool, window: bool) -> PreparedPureKernel {
    let catalog = crate::catalogue::builtin_engine_function_catalog();
    let args = [FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: 1,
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
        order_keys: Arc::from([]),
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
                argument_uses: CallArgumentUses::SelectedChannels(&[Some(ExpressionUseId::new(1))]),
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

fn bigint() -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(DataType::Int64, true)
}

fn run(kernel: &PreparedAggregateHandle, input: &[Option<i64>]) -> ArrayRef {
    run_array(kernel, Arc::new(Int64Array::from(input.to_vec())))
}

fn run_array(kernel: &PreparedAggregateHandle, values: ArrayRef) -> ArrayRef {
    #[repr(align(16))]
    struct Storage([MaybeUninit<u8>; size_of::<BitwiseState>()]);
    let mut storage = Storage([MaybeUninit::uninit(); size_of::<BitwiseState>()]);
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut states = [kernel
        .initialize_in_with_allocator(&mut storage.0, Some(host.clone()), &control)
        .unwrap()];
    let mapping = vec![0; values.len()];
    let argument = EvaluatedArgument::Column(&values);
    let selection = Selection::all(values.len());
    if kernel.contract().phase().consumes_logical_arguments() {
        let arguments = [argument];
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
        let batch =
            SelectedAggregateMergeInput::try_new(kernel.contract(), selection, argument, &control)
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
    let result = kernel.emit(&states, &[0], 1, &control).unwrap();
    drop(states);
    clean(&host);
    result
}

fn int_result(output: &ArrayRef) -> Option<i64> {
    let values = output.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(values.len(), 1);
    values.iter().next().unwrap()
}
fn checksum_result(output: &ArrayRef) -> Option<[u8; 8]> {
    let values = output.as_any().downcast_ref::<BinaryArray>().unwrap();
    assert_eq!(values.len(), 1);
    values
        .iter()
        .next()
        .unwrap()
        .map(|bytes| bytes.try_into().unwrap())
}

#[test]
fn bitwise_single_and_both_merge_orders_preserve_empty_partials_and_sign() {
    for (name, expected) in [
        ("bitwise_and_agg", 2),
        ("bitwise_or_agg", 7),
        ("bitwise_xor_agg", 6),
        ("checksum", 0),
    ] {
        let PreparedPureKernel::Aggregate(kernel) = prepare(name, bigint(), false, false) else {
            panic!()
        };
        let stages = kernel.local_stages().unwrap();
        let data = [Some(6), Some(3), Some(3), None];
        let check = |values: &ArrayRef| {
            if name == "checksum" {
                assert_eq!(
                    checksum_result(values),
                    Some([0xaa, 0x71, 0x60, 0x0e, 0x9e, 0xb6, 0x57, 0x4c])
                );
            } else {
                assert_eq!(int_result(values), Some(expected));
            }
        };
        check(&run(&kernel, &data));
        assert!(run(&kernel, &[]).is_null(0));
        assert!(run(stages.final_stage(), &[None, None]).is_null(0));
        for cut in 0..=data.len() {
            let left = int_result(&run(stages.partial(), &data[..cut]));
            let right = int_result(&run(stages.partial(), &data[cut..]));
            check(&run(stages.final_stage(), &[left, right]));
            check(&run(stages.final_stage(), &[right, left]));
        }
        if name == "checksum" {
            assert_eq!(
                checksum_result(&run(&kernel, &[None])),
                Some([0x87, 0xca, 0xeb, 0x85, 0xb1, 0x79, 0x37, 0x9e])
            );
            assert_eq!(
                checksum_result(&run(stages.final_stage(), &[Some(-1), Some(1)])),
                Some([0; 8])
            );
        } else {
            assert_eq!(
                int_result(&run(&kernel, &[Some(i64::MIN), None])),
                Some(i64::MIN)
            );
            assert_eq!(int_result(&run(&kernel, &[None])), None);
        }
    }
}

#[test]
fn checksum_signed_zero_matches_across_separate_double_partials() {
    let ty = FunctionValueType::from_legacy_declared_projection(DataType::Float64, true);
    let PreparedPureKernel::Aggregate(kernel) = prepare("checksum", ty, false, false) else {
        panic!()
    };
    let stages = kernel.local_stages().unwrap();
    let partial = |value: f64| {
        int_result(&run_array(
            stages.partial(),
            Arc::new(arrow_array::Float64Array::from(vec![value])),
        ))
        .unwrap()
    };
    let positive = partial(0.0);
    let negative = partial(-0.0);
    assert_eq!(positive, negative);
    assert_eq!(
        checksum_result(&run(
            stages.final_stage(),
            &[Some(negative), Some(positive)]
        )),
        Some([0x3a, 0x5b, 0x2c, 0xf2, 0xd8, 0xa0, 0x22, 0xd5])
    );
}

#[test]
fn checksum_distinct_keeps_one_null_and_repeated_operands_once() {
    let PreparedPureKernel::Aggregate(kernel) = prepare("checksum", bigint(), true, false) else {
        panic!()
    };
    assert!(kernel.local_stages().is_none());
    assert_eq!(
        checksum_result(&run(&kernel, &[None, Some(6), Some(3), Some(3), None])),
        Some([0x63, 0x0d, 0x18, 0xf7, 0xe8, 0xc6, 0x2e, 0x7d])
    );
}

#[test]
fn checksum_variant_local_final_keeps_the_policy_without_hash_scratch() {
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let PreparedPureKernel::Aggregate(kernel) = prepare("checksum", ty, false, false) else {
        panic!()
    };
    let stages = kernel.local_stages().unwrap();
    for stage in [&kernel, stages.partial(), stages.final_stage()] {
        assert_eq!(
            stage.memory_policy(),
            AggregateStateMemoryPolicy::AllocationTracked
        );
    }
    assert_eq!(
        checksum_result(&run(stages.final_stage(), &[Some(1), Some(2)])),
        Some(3u64.to_le_bytes())
    );
}

#[test]
fn bitwise_distinct_window_reconsiders_keys_after_a_frame_moves() {
    let PreparedPureKernel::Window(kernel) = prepare("bitwise_xor_agg", bigint(), true, true)
    else {
        panic!()
    };
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![2, 3, 2]));
    let arguments = [EvaluatedArgument::Column(&values)];
    let full =
        FullPartitionWindowInput::try_new(kernel.contract(), 3, &arguments, &[], &control).unwrap();
    let peers = [WindowRowRange { start: 0, end: 3 }];
    let frames = [(0, 1), (0, 2), (1, 3)].map(|(start, end)| WindowRowRange { start, end });
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &control).unwrap();
    let mut partition = kernel
        .clone()
        .begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            &control,
        )
        .unwrap();
    let (_, out, _) = partition
        .evaluate(Selection::all(3), 3, &control)
        .unwrap()
        .into_parts();
    assert_eq!(
        out.as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[2, 1, 1]
    );
    partition.finish(&control).unwrap();
    drop(partition);
    clean(&host);
}

#[test]
fn checksum_distinct_nested_json_keys_preserve_the_domain_and_sql_null() {
    use arrow_array::{LargeBinaryArray, ListArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Field;
    use novarocks_functions::json_value::VERSION;
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};

    // [1], [1.0], [JSON null], [SQL NULL]. The first two use different
    // carriers for the same JSON number under NovaRocks' grouping relation.
    let one = [VERSION, 0x4a, 1, 0, 0, 0];
    let mut equal = [VERSION, 0x50, 0, 0, 0, 0, 0, 0, 0, 0];
    equal[2..].copy_from_slice(&1.0_f64.to_le_bytes());
    let null = [VERSION, 0x20];
    let array: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::LargeBinary, true)),
        OffsetBuffer::from_lengths([1, 1, 1, 1]),
        Arc::new(LargeBinaryArray::from(vec![
            Some(one.as_slice()),
            Some(equal.as_slice()),
            Some(null.as_slice()),
            None,
        ])),
        None,
    ));
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let storage = ValueTypeStorageLifetime::pure();
    let list = ValueTypeRef::try_new(
        ValueKind::List(ty.value_type().clone()),
        true,
        storage.clone(),
    )
    .unwrap();
    let input = FunctionValueType::try_from_value(
        list,
        ValueLayout::try_new(array.data_type(), storage).unwrap(),
    )
    .unwrap();
    let mut compile =
        CompileCheckpoints::try_new(&Compile, CompilePhase::FunctionSpecialization).unwrap();
    let key = distinct::prepare(&input, &mut compile).unwrap();
    compile.finish().unwrap();

    let host = Arc::new(Host::default());
    let control = control(&host, None);
    observed(&control, |work, control| {
        let allocator = HostAggregateAllocator::try_new(host.clone())?;
        let mut keys = distinct::new(&allocator)?;
        let bound = distinct::Bound::bind(&key, &array, work)?;
        for (i, expected) in [true, false, true, true].into_iter().enumerate() {
            assert_eq!(bound.insert(&mut keys, i, work, control)?, expected);
        }
        Ok(())
    })
    .unwrap();
    clean(&host);
}

#[test]
fn checksum_distinct_large_key_preserves_allocator_and_cancellation_failures() {
    use arrow_array::StringArray;
    let ty = FunctionValueType::from_legacy_declared_projection(DataType::Utf8, true);
    let array: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(16 * 1024)]));
    let mut compile =
        CompileCheckpoints::try_new(&Compile, CompilePhase::FunctionSpecialization).unwrap();
    let key = distinct::prepare(&ty, &mut compile).unwrap();
    compile.finish().unwrap();
    let execute = |host: &Arc<Host>, stop: Option<usize>| {
        let control = control(host, stop.map(|at| (at, KernelFailure::Cancelled)));
        let result = observed(&control, |work, control| {
            let allocator = HostAggregateAllocator::try_new(host.clone())?;
            let mut keys = distinct::new(&allocator)?;
            let bound = distinct::Bound::bind(&key, &array, work)?;
            assert!(bound.insert(&mut keys, 0, work, control)?);
            assert!(!bound.insert(&mut keys, 0, work, control)?);
            Ok(())
        });
        clean(host);
        let callbacks = control.checks.lock().unwrap().len();
        (result, callbacks)
    };
    let host = Arc::new(Host::default());
    let (result, callbacks) = execute(&host, None);
    result.unwrap();
    // Interrupt in the duplicate's byte comparison before the final flush.
    assert!(callbacks > 4);
    assert!(matches!(
        execute(&host, Some(callbacks - 3)).0,
        Err(KernelFailure::Cancelled)
    ));
    let allocations = host.ledger.lock().unwrap().typed_attempts;
    assert!(allocations > 2);
    let host = Arc::new(Host::default());
    *host.armed_typed.lock().unwrap() = Some((2, KernelFailure::DeadlineExceeded));
    assert!(matches!(
        execute(&host, None).0,
        Err(KernelFailure::DeadlineExceeded)
    ));
}
