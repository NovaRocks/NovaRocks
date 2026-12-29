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

use crate::catalogue::builtin_engine_function_catalog;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int64Array, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::opaque_memory::OpaqueAllocationHost;
use novarocks_functions::public_hll::{EMPTY_DEFAULT, PublicHll};
use novarocks_functions::testkit::output_contract::{assert_aggregate, assert_window};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy, ExpressionUseId,
    PureCompileControl, RelationCallId, RelationEffectContext, SemanticParameters,
    ValueLogicalType,
};
use std::{
    alloc::Layout,
    num::NonZeroUsize,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct Compile;
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn grouped_and_window_calls_share_each_exact_public_hll_overload() {
    let catalog = builtin_engine_function_catalog();
    let digest = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        true,
        ValueLogicalType::HyperLogLog,
    )
    .unwrap();
    let mut keys = std::collections::HashSet::new();
    for (name, ty) in [
        ("approx_set", FunctionValueType::new(DataType::Int64, true)),
        (
            "approx_set",
            FunctionValueType::new(DataType::Float64, true),
        ),
        ("approx_set", FunctionValueType::new(DataType::Utf8, true)),
        ("merge", digest.clone()),
    ] {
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
            .resolve_bound_user(name, FunctionKind::Aggregate, request, &Compile)
            .unwrap();
        let selected = &bound.selected;
        assert!(keys.insert(selected.overload.clone()));
        assert_eq!(
            selected.result_type,
            FunctionResultType::Scalar(digest.clone())
        );
        let state = selected.aggregate.as_ref().unwrap();
        assert_eq!(
            state.intermediate_type,
            FunctionValueType::new(DataType::Binary, false)
        );
        assert_eq!(
            state.state_format.as_str(),
            format!("novarocks/{name}/airlift-451-envelope-v1")
        );
        let exact = catalog
            .resolve_bound_trusted_at_overload(
                &bound.function_id,
                bound.kind,
                &selected.overload,
                request,
                &Compile,
            )
            .unwrap();
        assert_eq!(exact.selected, *selected);
        let installed = catalog
            .pure_overload_declaration_observed(
                &bound.function_id,
                bound.kind,
                &selected.overload,
                &Compile,
            )
            .unwrap();
        assert_eq!(
            installed.implementation().abi,
            PureKernelAbi::AggregateWindowV1
        );
        for lifecycle in [
            PureCallLifecycle::Aggregate,
            PureCallLifecycle::AggregateWindow {
                distinct: false,
                ordered: false,
            },
        ] {
            installed
                .admit_selected_lifecycle_observed(selected, 1, lifecycle, &Compile)
                .unwrap();
        }
        let distinct = installed.admit_selected_lifecycle_observed(
            selected,
            1,
            PureCallLifecycle::AggregateWindow {
                distinct: true,
                ordered: false,
            },
            &Compile,
        );
        assert_eq!(distinct.is_ok(), name == "approx_set");
    }
}

#[test]
fn public_hll_overloads_reject_time_on_the_bigint_carrier_during_replay() {
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let catalog = builtin_engine_function_catalog();
    let storage = ValueTypeStorageLifetime::pure();
    let clock = TemporalType::Time(TemporalPrecision::DEFAULT);
    assert_eq!(clock.carrier(), DataType::Int64);
    let time = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(clock), true, storage.clone()).unwrap(),
        ValueLayout::try_new(&DataType::Int64, storage).unwrap(),
    )
    .unwrap();
    let valid = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, true),
        constant: None,
    }];
    let invalid = [FunctionArgument::Value {
        value_type: time,
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &valid,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let bound = catalog
        .resolve_bound_user("approx_set", FunctionKind::Aggregate, request, &Compile)
        .unwrap();
    let bad = FunctionBindingRequest {
        arguments: &invalid,
        ..request
    };
    assert!(
        catalog
            .resolve_bound_user("approx_set", FunctionKind::Aggregate, bad, &Compile)
            .is_err()
    );
    assert!(
        catalog
            .resolve_bound_trusted_at_overload(
                &bound.function_id,
                bound.kind,
                &bound.selected.overload,
                bad,
                &Compile
            )
            .is_err()
    );
}

#[test]
fn merge_requires_a_digest_even_when_binary_has_the_same_carrier() {
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Binary, true),
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    assert!(
        builtin_engine_function_catalog()
            .resolve_bound_user("merge", FunctionKind::Aggregate, request, &Compile)
            .is_err()
    );
}

#[derive(Default)]
struct Host {
    typed: AtomicUsize,
    opaque: AtomicUsize,
    hashes: AtomicUsize,
    cancel_second_hash: bool,
    reject_after_hash: bool,
}

impl AggregateStateAllocator for Host {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let block = UnaccountedAggregateStateAllocator.allocate(layout)?;
        self.typed.fetch_add(layout.size(), Ordering::Relaxed);
        Ok(block)
    }
    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        self.typed.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: allocate delegated this same block and layout to the heap.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) };
    }
}
impl OpaqueAllocationHost for Host {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        if self.reject_after_hash && bytes != 0 && self.hashes.load(Ordering::Relaxed) > 0 {
            return Err(KernelFailure::ResourceExhausted);
        }
        self.opaque.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        self.opaque.fetch_sub(bytes, Ordering::Relaxed);
    }
}

const HASH_BYTES: usize = 241;
impl KernelEvaluationControl for Host {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        if units as usize == HASH_BYTES
            && self.hashes.fetch_add(1, Ordering::Relaxed) == 1
            && self.cancel_second_hash
        {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("aggregate functions do not wait for memory")
    }
}
fn clean(host: &Host) {
    assert_eq!(host.typed.load(Ordering::Relaxed), 0);
    assert_eq!(host.opaque.load(Ordering::Relaxed), 0);
}

fn binary(array: &ArrayRef) -> Option<&BinaryArray> {
    array.as_any().downcast_ref()
}

fn prepare(name: &str, ty: FunctionValueType, distinct: bool, window: bool) -> PreparedPureKernel {
    let catalog = builtin_engine_function_catalog();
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
        .resolve_bound_user(name, FunctionKind::Aggregate, request, &Compile)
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
    let uses = [Some(ExpressionUseId::new(1))];
    let input = CallEffectInput {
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
    };
    let fresh = catalog
        .prepare_fresh_selected(input, selected.clone(), preparation.clone(), &Compile)
        .unwrap();
    let mut frozen = catalog
        .prepare_frozen_selected(
            input,
            selected.clone(),
            fresh.call_contract().effects(),
            preparation,
            &Compile,
        )
        .unwrap();
    assert_eq!(fresh.implementation(), frozen.implementation());
    if !window {
        frozen.prepare_local_aggregate_stages(&Compile).unwrap();
    }
    frozen.into_prepared()
}

const SEVEN: &[u8] = &[2, 12, 1, 0, 0x81, 0x29, 0xe1, 0x30];

fn signature(values: &ArrayRef) -> (&'static str, FunctionValueType) {
    match values.data_type() {
        DataType::Binary => (
            "merge",
            FunctionValueType::try_with_logical_type(
                DataType::Binary,
                true,
                ValueLogicalType::HyperLogLog,
            )
            .unwrap(),
        ),
        ty => ("approx_set", FunctionValueType::new(ty.clone(), true)),
    }
}

fn grouped(values: &ArrayRef, distinct: bool) -> PreparedAggregateHandle {
    let (name, ty) = signature(values);
    let PreparedPureKernel::Aggregate(handle) = prepare(name, ty, distinct, false) else {
        panic!("expected grouped HyperLogLog")
    };
    handle
}

fn run(
    handle: &PreparedAggregateHandle,
    values: &ArrayRef,
    selected: Selection<'_>,
    host: &Arc<Host>,
) -> Result<ArrayRef, EvaluationFailure> {
    let c = host.as_ref();
    let initial = host.typed.load(Ordering::Relaxed);
    let mut groups =
        AggregateStateColumn::try_new(handle.clone(), host.clone(), NonZeroUsize::MIN)?;
    groups.push(c)?;
    groups.push(c)?;
    let mapping = vec![0; selected.len()];
    let arguments = [EvaluatedArgument::Column(values)];
    if handle.contract().phase().consumes_logical_arguments() {
        let input =
            SelectedAggregateUpdateInput::try_new(handle.contract(), selected, &arguments, &[], c)?;
        groups
            .prepare_update_batch_evaluation(&mapping, input, c)?
            .run(c)?;
    } else {
        let input =
            SelectedAggregateMergeInput::try_new(handle.contract(), selected, arguments[0], c)?;
        groups
            .prepare_merge_batch_evaluation(&mapping, input, c)?
            .run(c)?;
    }
    assert_eq!(
        host.typed.load(Ordering::Relaxed) - initial,
        groups.backing_bytes() + groups.retained_heap_bytes()
    );
    groups
        .emit_evaluation(&[0, 1], 2, c)
        .inspect(|out| assert_aggregate(groups.handle().contract(), out))
}

fn count(payload: &[u8]) -> i64 {
    PublicHll::cardinality_bytes(payload, |_| Ok(())).unwrap()
}

#[test]
fn all_four_overloads_share_identity_and_roundtrip_an_empty_partial() {
    let host = Arc::new(Host::default());
    let columns: [ArrayRef; 5] = [
        Arc::new(Int64Array::from(vec![None, Some(7), Some(7)])),
        Arc::new(Float64Array::from(vec![None, Some(7.25), Some(7.25)])),
        Arc::new(StringArray::from(vec![None, Some("猫"), Some("猫")])),
        Arc::new(StringViewArray::from(vec![None, Some("猫"), Some("猫")])),
        Arc::new(BinaryArray::from(vec![None, Some(SEVEN), Some(SEVEN)])),
    ];
    for values in columns {
        let handle = grouped(&values, false);
        let (name, ty) = signature(&values);
        let PreparedPureKernel::Window(window) = prepare(name, ty, false, true) else {
            panic!()
        };
        let id = &handle.contract().call().selected().overload;
        assert_eq!(
            id,
            &window
                .contract()
                .aggregate()
                .unwrap()
                .call()
                .selected()
                .overload
        );
        let stages = handle.local_stages().unwrap();
        for stage in [stages.partial(), stages.final_stage()] {
            assert_eq!(id, &stage.contract().call().selected().overload);
        }
        let single = run(&handle, &values, Selection::all(3), &host).unwrap();
        let partial = run(stages.partial(), &values, Selection::all(3), &host).unwrap();
        assert!(!partial.is_null(1));
        let final_values = run(stages.final_stage(), &partial, Selection::all(2), &host).unwrap();
        assert_eq!(binary(&single).unwrap(), binary(&final_values).unwrap());
        assert!(single.is_null(1));
        let bytes = binary(&single).unwrap().value(0);
        assert_eq!(count(bytes), 1);
        if matches!(values.data_type(), DataType::Int64 | DataType::Binary) {
            assert_eq!(bytes, SEVEN);
        }
    }
    clean(&host);
}

#[test]
fn selected_public_input_and_internal_envelope_fail_in_different_domains() {
    let host = Arc::new(Host::default());
    let values: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&[255u8][..]),
        None,
        Some(&EMPTY_DEFAULT[..]),
    ]));
    let handle = grouped(&values, false);
    let rows = |selected| {
        run(
            &handle,
            &values,
            Selection::try_sparse(3, selected).unwrap(),
            &host,
        )
    };
    assert!(rows(&[1]).unwrap().is_null(0));
    assert_eq!(
        binary(&rows(&[1, 2]).unwrap()).unwrap().value(0),
        EMPTY_DEFAULT
    );
    assert!(matches!(
        rows(&[0]),
        Err(EvaluationFailure::Kernel(KernelFailure::Source(_)))
    ));
    let final_stage = handle.local_stages().unwrap().final_stage();
    for state in [&[1u8, 0][..], &[4, 1, 255], &[4, 0, 1]] {
        let input: ArrayRef = Arc::new(BinaryArray::from(vec![state]));
        assert!(matches!(
            run(final_stage, &input, Selection::all(1), &host),
            Err(EvaluationFailure::Kernel(KernelFailure::Internal(_)))
        ));
    }
    clean(&host);
}

fn windows(
    values: &ArrayRef,
    distinct: bool,
    frames: &[WindowRowRange],
    host: &Arc<Host>,
) -> Vec<Option<i64>> {
    let c = host.as_ref();
    let (name, ty) = signature(values);
    let PreparedPureKernel::Window(kernel) = prepare(name, ty, distinct, true) else {
        panic!()
    };
    let n = values.len();
    let columns = [EvaluatedArgument::Column(values)];
    let full = FullPartitionWindowInput::try_new(kernel.contract(), n, &columns, &[], c).unwrap();
    let peers = [WindowRowRange { start: 0, end: n }];
    let input = WindowPartitionInput::try_new(full, &peers, frames, c).unwrap();
    let mut partition = kernel
        .clone()
        .begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            c,
        )
        .unwrap();
    let mut outputs = vec![];
    let positions = (0..n).collect::<Vec<_>>();
    for indices in positions.chunks(2) {
        let selection = Selection::try_sparse(n, indices).unwrap();
        let (_, array, _) = partition
            .evaluate(selection, indices.len(), c)
            .inspect(|out| assert_window(kernel.contract(), out))
            .unwrap()
            .into_parts();
        for (ordinal, &row) in indices.iter().enumerate() {
            let mut size = None;
            partition
                .visit_output_row_offsets(
                    row,
                    &mut |index, bytes| {
                        assert_eq!(index, 0);
                        size = Some(bytes);
                        Ok(())
                    },
                    c,
                )
                .unwrap();
            assert_eq!(size, Some(binary(&array).unwrap().value(ordinal).len()));
        }
        outputs.push(array);
    }
    partition.finish(c).unwrap();
    drop(partition);
    // Read all snapshots only after the live prefix and partition are gone.
    outputs
        .iter()
        .flat_map(|array| binary(array).unwrap().iter().map(|v| v.map(count)))
        .collect()
}

#[test]
fn sql_distinct_keeps_the_first_signed_zero_in_groups_and_windows() {
    let host = Arc::new(Host::default());
    let values: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, 0.0]));
    let frames = [1, 2].map(|end| WindowRowRange { start: 0, end });
    for (distinct, expected) in [(false, 2), (true, 1)] {
        let handle = grouped(&values, distinct);
        assert_eq!(handle.local_stages().is_none(), distinct);
        let out = run(&handle, &values, Selection::all(2), &host).unwrap();
        let bytes = binary(&out).unwrap().value(0);
        assert_eq!(count(bytes), expected);
        if distinct {
            let first = run(
                &handle,
                &values,
                Selection::try_sparse(2, &[0]).unwrap(),
                &host,
            )
            .unwrap();
            assert_eq!(bytes, binary(&first).unwrap().value(0));
        }
        assert_eq!(
            windows(&values, distinct, &frames, &host),
            [Some(1), Some(expected)]
        );
    }
    clean(&host);
}

#[test]
fn window_updates_only_retained_suffixes_across_batches_and_rebuilds_after_motion() {
    let host = Arc::new(Host::default());
    // One observed hash block per input. Its length distinguishes these
    // calls from the small layout and output checks in this fixture.
    let strings = ['a', 'b', 'c', 'd', 'e', 'f'].map(|v| v.to_string().repeat(HASH_BYTES));
    let values: ArrayRef = Arc::new(StringArray::from_iter_values(strings));
    let frames = [(0, 0), (0, 2), (0, 2), (0, 4), (2, 5), (2, 6)]
        .map(|(start, end)| WindowRowRange { start, end });
    assert_eq!(
        windows(&values, false, &frames, &host),
        [None, Some(2), Some(2), Some(4), Some(3), Some(4)]
    );
    let hashes = host.hashes.load(Ordering::Relaxed);
    assert_eq!(hashes, 2 * (2 + 2 + 3 + 1));
    clean(&host);
}

#[test]
fn sliding_build_and_merge_follow_the_same_trino_frames() {
    let host = Arc::new(Host::default());
    let values: ArrayRef = Arc::new(Int64Array::from(vec![7, 7, 11, 3, 1]));
    let frames = [1usize, 2, 3, 4, 5].map(|end| WindowRowRange {
        start: end.saturating_sub(2),
        end,
    });
    let expected = [Some(1), Some(1), Some(2), Some(2), Some(2)];
    assert_eq!(windows(&values, false, &frames, &host), expected);
    let handle = grouped(&values, false);
    let mut payloads = vec![];
    for i in 0..5 {
        let out = run(
            &handle,
            &values,
            Selection::try_sparse(5, &[i]).unwrap(),
            &host,
        )
        .unwrap();
        payloads.push(binary(&out).unwrap().value(0).to_vec());
    }
    let digests: ArrayRef = Arc::new(BinaryArray::from_iter_values(payloads));
    assert_eq!(windows(&digests, false, &frames, &host), expected);
    clean(&host);
}

#[test]
fn cancellation_during_updates_and_refusal_at_emission_release_the_original_state() {
    let values: ArrayRef = Arc::new(StringArray::from_iter_values([
        "a".repeat(HASH_BYTES),
        "b".repeat(HASH_BYTES),
        "c".repeat(HASH_BYTES),
    ]));
    let handle = grouped(&values, false);
    for (cancel, expected, calls) in [
        (true, KernelFailure::Cancelled, 2),
        (false, KernelFailure::ResourceExhausted, 3),
    ] {
        let host = Arc::new(Host {
            cancel_second_hash: cancel,
            reject_after_hash: !cancel,
            ..Host::default()
        });
        let error = run(&handle, &values, Selection::all(3), &host).unwrap_err();
        assert_eq!(error, EvaluationFailure::Kernel(expected));
        assert_eq!(host.hashes.load(Ordering::Relaxed), calls);
        clean(&host);
    }
}

#[test]
fn empty_window_and_all_null_frames_differ_from_a_present_empty_sketch() {
    let host = Arc::new(Host::default());
    let values: ArrayRef = Arc::new(BinaryArray::from(vec![
        None,
        Some(&EMPTY_DEFAULT[..]),
        Some(SEVEN),
        None,
    ]));
    let frames = [(0, 0), (0, 1), (0, 2), (0, 4)].map(|(start, end)| WindowRowRange { start, end });
    assert_eq!(
        windows(&values, false, &frames, &host),
        [None, None, Some(0), Some(1)]
    );
    clean(&host);
}
