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

//! Actual column emission and invocation lifecycle under a fallible host.
mod distinct;

use crate::approximate_aggregates::{prepare_bound_handle, prepare_handle};
use crate::catalogue::builtin_engine_function_catalog;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray, StructArray,
};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::output_contract::assert_aggregate;
use novarocks_functions::{aggregate_host_allocator::HostAggregateAllocator, *};
use novarocks_scalar_types::{
    AggregateStateInterpretation, AggregateStateOrderKeys, CallProofScope, CompileControlError,
    CompilePhase, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
    ExpressionEffectContext, ExpressionUseId, PureCompileControl, RelationCallId,
    RelationEffectContext, SemanticParameters,
};
use std::num::NonZeroUsize;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::{alloc::Layout, ptr::NonNull, sync::Mutex, time::Duration};
struct Compile;
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, KernelFailure)>,
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = &self.refusal {
            assert!(at <= *stop, "callback after primary refusal");
        }
        trace.push(units);
        match &self.refusal {
            Some((stop, cause)) if *stop == at => Err(cause.clone()),
            _ => Ok(()),
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("aggregate never waits")
    }
}
#[derive(Default)]
struct Ledger {
    attempts: usize,
    bytes: usize,
    live: Vec<(usize, Layout)>,
}
#[derive(Default)]
struct Host {
    ledger: Mutex<Ledger>,
    refusal: Mutex<Option<(usize, KernelFailure)>>,
}
impl AggregateStateAllocator for Host {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        assert_ne!(layout.size(), 0);
        let mut ledger = self.ledger.lock().unwrap();
        let at = ledger.attempts;
        ledger.attempts += 1;
        if let Some((stop, cause)) = &*self.refusal.lock().unwrap()
            && *stop == at
        {
            return Err(cause.clone());
        }
        let pointer = NonNull::new(unsafe { std::alloc::alloc(layout) })
            .ok_or(KernelFailure::ResourceExhausted)?;
        ledger.bytes += layout.size();
        let block = (pointer.as_ptr().addr(), layout);
        ledger.live.push(block);
        Ok(pointer)
    }
    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        let mut ledger = self.ledger.lock().unwrap();
        let at = ledger
            .live
            .iter()
            .position(|(address, actual)| *address == pointer.as_ptr().addr() && *actual == layout)
            .expect("exact block released once");
        ledger.live.swap_remove(at);
        ledger.bytes -= layout.size();
        unsafe { std::alloc::dealloc(pointer.as_ptr(), layout) };
    }
}
fn arm_refusal(host: &Host, offset: usize, cause: KernelFailure) {
    let next = host.ledger.lock().unwrap().attempts;
    *host.refusal.lock().unwrap() = Some((next + offset, cause));
}
fn causes() -> [KernelFailure; 7] {
    [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        invalid("host original"),
        internal("host original"),
        KernelFailure::Operational(KernelDiagnostic::new("host original")),
        KernelFailure::InstanceFailed,
    ]
}

fn distinct() -> PreparedAggregateHandle {
    prepare_handle("approx_distinct", &[Arc::new(Int64Array::from(vec![1]))])
}

fn percentile() -> PreparedAggregateHandle {
    let arguments =
        [DataType::Float64, DataType::Float64].map(|data_type| FunctionArgument::Value {
            value_type: FunctionValueType::new(data_type, true),
            constant: None,
        });
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    };
    let bound = builtin_engine_function_catalog()
        .resolve_bound_trusted(
            "percentile_approx",
            FunctionKind::Aggregate,
            request,
            &Compile,
        )
        .unwrap();
    prepare_bound_handle(bound, request)
}
#[derive(Debug)]
struct EmissionProbe {
    contract: Arc<AggregateCallContract>,
    published: Arc<AtomicBool>,
}
impl EmissionProbe {
    fn emit<I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = ()>,
    {
        assert_eq!(states.len(), context.state_indices().len());
        assert!(Arc::ptr_eq(&self.contract, context.contract()));
        let host = context
            .allocator()
            .ok_or_else(|| invalid("emission diagnostic requires actual host allocator"))?;
        let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
        let mut work = EvaluationCheckpoints::new(control);
        let diagnostic =
            HostDiagnostic::prepare(&allocator, &mut work, |out| out.write_str(EMISSION_MESSAGE))?;
        let data = InvocationData::prepare_emission(&allocator, context, diagnostic, &mut work)?;
        self.published.store(true, Ordering::SeqCst);
        Err(data.into())
    }
}
const EMISSION_MESSAGE: &str = concat!(
    "original emission data: ",
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz",
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz",
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz",
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz",
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz",
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"
);
impl PreparedAggregateKernel for EmissionProbe {
    type State = ();
    type PreparedUpdateBatch<'a> = ();
    type PreparedMergeBatch<'a> = ();
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::FixedZero
    }
    fn create_state(&self, _: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn has_invocation_data(&self) -> bool {
        true
    }
    fn requires_emission_context(&self) -> bool {
        true
    }
    fn prepare_update<'a>(
        &'a self,
        _: SelectedAggregateUpdateInput<'a, 'a>,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn prepare_merge<'a>(
        &'a self,
        _: SelectedAggregateMergeInput<'a, 'a>,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn update_row<'a>(
        &self,
        _: &mut (),
        _: &(),
        _: usize,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn merge_row<'a>(
        &self,
        _: &mut (),
        _: &(),
        _: usize,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn build_intermediate<'a, I>(
        &self,
        _: I,
        _: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'a ()>,
    {
        panic!("context-free intermediate builder must not run")
    }
    fn build_final<'a, I>(
        &self,
        _: I,
        _: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'a ()>,
    {
        panic!("context-free final builder must not run")
    }
    fn build_intermediate_evaluation_with_context<'a, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'a ()>,
    {
        self.emit(states.copied(), context, control)
    }
    fn build_final_evaluation_with_context<'a, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'a ()>,
    {
        self.emit(states.copied(), context, control)
    }
    fn retained_bytes(&self, _: &()) -> usize {
        0
    }
}
struct NoDataFooter<'a> {
    published: &'a AtomicBool,
    inner: Control,
}
impl KernelEvaluationControl for NoDataFooter<'_> {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(
            !self.published.load(Ordering::SeqCst),
            "callback after published invocation Data"
        );
        self.inner.checkpoint(units)
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("emission never waits")
    }
}
fn probe(
    phase: AggregateKernelPhase,
    host: Arc<Host>,
) -> (AggregateStateColumn, Arc<EmissionProbe>) {
    let mut original = distinct();
    original.prepare_local_stages(&Compile).unwrap();
    let contract = match phase {
        AggregateKernelPhase::Single => original.contract(),
        AggregateKernelPhase::Partial => original.local_stages().unwrap().partial().contract(),
        _ => unreachable!(),
    };
    let probe = Arc::new(EmissionProbe {
        contract: contract.clone(),
        published: Arc::new(AtomicBool::new(false)),
    });
    let handle = PreparedAggregateHandle::from_typed(probe.clone(), &Compile).unwrap();
    let mut column =
        AggregateStateColumn::try_new(handle, host, NonZeroUsize::new(2).unwrap()).unwrap();
    for _ in 0..3 {
        column.push(&Control::default()).unwrap();
    }
    (column, probe)
}
#[test]
fn emission_actual_column_receipt_phase_identity_order_capacity_and_last_drop() {
    for (phase, expected) in [
        (
            AggregateKernelPhase::Single,
            AggregateInvocationPhase::Final,
        ),
        (
            AggregateKernelPhase::Partial,
            AggregateInvocationPhase::Intermediate,
        ),
    ] {
        for indices in [vec![2, 0, 2], vec![]] {
            let host = Arc::new(Host::default());
            let (column, kernel) = probe(phase, host.clone());
            let control = NoDataFooter {
                published: &kernel.published,
                inner: Control::default(),
            };
            let Err(EvaluationFailure::InvocationData(data)) =
                column.emit_evaluation(&indices, 7, &control)
            else {
                panic!("full Data")
            };
            assert_eq!(data.message(), EMISSION_MESSAGE);
            assert!(data.message().len() > 512);
            assert!(std::ptr::eq(
                data.aggregate_contract(),
                column.handle().contract().as_ref()
            ));
            assert_eq!(data.aggregate_phase(), expected);
            assert_eq!(data.batch_rows(), indices.len());
            assert_eq!(data.emission_row_capacity(), Some(7));
            assert_eq!(data.input_rows(), (0..indices.len()).collect::<Vec<_>>());
            assert_eq!(data.state_indices(), indices);
            let attempts = host.ledger.lock().unwrap().attempts;
            let loan = data.clone();
            assert_eq!(host.ledger.lock().unwrap().attempts, attempts);
            drop(column);
            drop(kernel);
            drop(data);
            assert_eq!(host.ledger.lock().unwrap().bytes, loan.retained_bytes());
            drop(loan);
            assert_eq!(host.ledger.lock().unwrap().bytes, 0);
        }
    }
}
#[test]
fn emission_requires_host_context_only_for_declared_kernels() {
    let host = Arc::new(Host::default());
    let (_column, prepared) = probe(AggregateKernelPhase::Single, host);
    let state = [()];
    let result = emit_aggregate_evaluation(prepared.as_ref(), state.iter(), 1, &Control::default());
    assert_eq!(
        result.unwrap_err(),
        EvaluationFailure::Kernel(invalid(
            "aggregate emission requires its actual host context"
        ))
    );
    assert!(!prepared.published.load(Ordering::SeqCst));

    let mut column =
        AggregateStateColumn::try_new(distinct(), Arc::new(Host::default()), NonZeroUsize::MIN)
            .unwrap();
    column.push(&Control::default()).unwrap();
    let original = Control::default();
    let contextual = Control::default();
    let out = column
        .emit(&[0], 1, &original)
        .inspect(|out| assert_aggregate(column.handle().contract(), out))
        .unwrap();
    let other = column
        .emit_evaluation(&[0], 1, &contextual)
        .inspect(|out| assert_aggregate(column.handle().contract(), out))
        .unwrap();
    assert_eq!(out.to_data(), other.to_data());
    assert_eq!(
        *original.trace.lock().unwrap(),
        *contextual.trace.lock().unwrap()
    );
}
#[test]
fn emission_real_host_each_allocation_refusal_is_separate_and_rolls_back() {
    let host = Arc::new(Host::default());
    let (column, kernel) = probe(AggregateKernelPhase::Single, host.clone());
    let before = host.ledger.lock().unwrap().attempts;
    let data = column
        .emit_evaluation(&[2, 0, 2], 4, &Control::default())
        .unwrap_err();
    let count = host.ledger.lock().unwrap().attempts - before;
    assert!(count > 0);
    drop(data);
    drop(column);
    drop(kernel);
    assert_eq!(host.ledger.lock().unwrap().bytes, 0);
    for at in 0..count {
        for cause in causes() {
            let host = Arc::new(Host::default());
            let (column, kernel) = probe(AggregateKernelPhase::Single, host.clone());
            let live = host.ledger.lock().unwrap().bytes;
            arm_refusal(&host, at, cause.clone());
            assert_eq!(
                column
                    .emit_evaluation(&[2, 0, 2], 4, &Control::default())
                    .unwrap_err(),
                EvaluationFailure::Kernel(cause)
            );
            assert!(!kernel.published.load(Ordering::SeqCst));
            assert_eq!(host.ledger.lock().unwrap().bytes, live);
            drop(column);
            drop(kernel);
            assert_eq!(host.ledger.lock().unwrap().bytes, 0);
        }
    }
}
#[test]
fn emission_every_observed_checkpoint_retains_all_seven_causes_without_tail() {
    let host = Arc::new(Host::default());
    let (column, kernel) = probe(AggregateKernelPhase::Single, host);
    let control = Control::default();
    let data = column.emit_evaluation(&[2, 0, 2], 4, &control).unwrap_err();
    let count = control.trace.lock().unwrap().len();
    assert!(count > 0);
    drop(data);
    drop(column);
    drop(kernel);
    for at in 0..count {
        for cause in causes() {
            let host = Arc::new(Host::default());
            let (column, kernel) = probe(AggregateKernelPhase::Single, host.clone());
            let control = Control {
                trace: Mutex::new(vec![]),
                refusal: Some((at, cause.clone())),
            };
            assert_eq!(
                column.emit_evaluation(&[2, 0, 2], 4, &control).unwrap_err(),
                EvaluationFailure::Kernel(cause)
            );
            assert!(!kernel.published.load(Ordering::SeqCst));
            drop(column);
            drop(kernel);
            assert_eq!(host.ledger.lock().unwrap().bytes, 0);
        }
    }
}

#[test]
fn emission_missing_host_and_original_capacity_guard_precede_diagnostic_work() {
    let host = Arc::new(Host::default());
    let (column, prepared) = probe(AggregateKernelPhase::Single, host.clone());
    let attempts = host.ledger.lock().unwrap().attempts;
    assert_eq!(
        column
            .emit_evaluation(&[2, 0, 2], 2, &Control::default())
            .unwrap_err(),
        EvaluationFailure::Kernel(KernelFailure::ResourceExhausted)
    );
    assert_eq!(host.ledger.lock().unwrap().attempts, attempts);
    assert!(!prepared.published.load(Ordering::SeqCst));
    let handle = PreparedAggregateHandle::from_typed(prepared.clone(), &Compile).unwrap();
    let mut storage: [std::mem::MaybeUninit<u8>; 0] = [];
    let slot = handle
        .initialize_in(&mut storage, &Control::default())
        .unwrap();
    let slots = [slot];
    assert_eq!(
        handle
            .emit_evaluation(&slots, &[0], 1, &Control::default())
            .unwrap_err(),
        EvaluationFailure::Kernel(invalid(
            "emission diagnostic requires actual host allocator"
        ))
    );
    assert!(!prepared.published.load(Ordering::SeqCst));
    assert_eq!(host.ledger.lock().unwrap().attempts, attempts);
}

fn column(handle: &PreparedAggregateHandle, host: &Arc<Host>) -> AggregateStateColumn {
    let mut column =
        AggregateStateColumn::try_new(handle.clone(), host.clone(), NonZeroUsize::MIN).unwrap();
    column.push(&Control::default()).unwrap();
    column
}

#[test]
fn kernel_only_update_refuses_before_mutation_and_full_protocol_counts_once() {
    let host = Arc::new(Host::default());
    let mut source = percentile();
    source.prepare_local_stages(&Compile).unwrap();
    let partial = source.local_stages().unwrap().partial();
    let mut states = column(partial, &host);
    let control = Control::default();
    let values: ArrayRef = Arc::new(Float64Array::from(vec![7.0]));
    let rates: ArrayRef = Arc::new(Float64Array::from(vec![0.5]));
    let arguments = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&rates),
    ];
    let input = || {
        SelectedAggregateUpdateInput::try_new(
            partial.contract(),
            Selection::all(1),
            &arguments,
            &[],
            &control,
        )
        .unwrap()
    };
    assert!(matches!(
        states.prepare_update_batch(&[0], input(), &control),
        Err(cause) if cause == invalid("aggregate requires its invocation Data protocol")
    ));
    {
        let mut frame = states
            .prepare_update_batch_evaluation(&[0], input(), &control)
            .unwrap();
        frame.run(&control).unwrap();
        assert_eq!(frame.rows_processed(), 1);
    }
    let out = states
        .emit_evaluation(&[0], 1, &control)
        .inspect(|out| assert_aggregate(states.handle().contract(), out))
        .unwrap();
    let bytes = out.as_any().downcast_ref::<BinaryArray>().unwrap().value(0);
    assert_eq!(
        approx_percentile_core::decode_state(bytes)
            .unwrap()
            .digest
            .count(),
        1.0
    );
    drop(states);
    assert_eq!(host.ledger.lock().unwrap().bytes, 0);
}

#[test]
fn merge_first_kernel_or_invocation_failure_skips_footer_and_cannot_replay() {
    let mut source = percentile();
    source.prepare_local_stages(&Compile).unwrap();
    let final_stage = source.local_stages().unwrap().final_stage();
    // Retain the current magic and version so the merge reaches the decoder.
    let encoded = approx_percentile_core::encode_empty_state().unwrap();
    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![&[][..], &encoded[..2]]));
    let setup = Control::default();
    for cancel in [false, true] {
        let host = Arc::new(Host::default());
        let mut states = column(final_stage, &host);
        let input = SelectedAggregateMergeInput::try_new(
            final_stage.contract(),
            Selection::try_sparse(2, &[1]).unwrap(),
            EvaluatedArgument::Column(&bytes),
            &setup,
        )
        .unwrap();
        let mut frame = states
            .prepare_merge_batch_evaluation(&[0], input, &setup)
            .unwrap();
        let control = Control {
            refusal: cancel.then_some((0, KernelFailure::Cancelled)),
            ..Control::default()
        };
        let error = frame.run(&control).unwrap_err();
        let calls = control.trace.lock().unwrap().len();
        assert_eq!(
            frame.run(&control),
            Err(EvaluationFailure::Kernel(KernelFailure::InstanceFailed))
        );
        assert_eq!(calls, control.trace.lock().unwrap().len());
        let result: Result<(), EvaluationFailure> =
            testkit::finish_evaluation_lifecycle(Err(error.clone()), || {
                panic!("optional footer after originating failure")
            });
        assert_eq!(result, Err(error.clone()));
        drop(result);
        drop(frame);
        drop(states);
        if cancel {
            assert_eq!(error, EvaluationFailure::Kernel(KernelFailure::Cancelled));
        } else {
            let EvaluationFailure::InvocationData(data) = error else {
                panic!("malformed percentile payload")
            };
            assert_eq!(
                data.projected_fact(),
                novarocks_failure_types::FailureProjection::failure_fact(
                    &DataFailureReason::InvalidEncoding
                )
            );
            assert_eq!(data.input_rows(), &[1]);
            assert_eq!(data.state_indices(), &[0]);
            assert_eq!(data.aggregate_phase(), AggregateInvocationPhase::Merge);
            assert_eq!(data.aggregate_call_phase(), AggregateKernelPhase::Final);
            assert!(std::ptr::eq(
                data.aggregate_contract(),
                final_stage.contract().as_ref()
            ));
            assert!(Arc::ptr_eq(
                data.aggregate_contract().call(),
                source.contract().call()
            ));
            assert_eq!(host.ledger.lock().unwrap().bytes, data.retained_bytes());
            assert!(data.retained_bytes() > 0);
        }
        assert_eq!(host.ledger.lock().unwrap().bytes, 0);
    }
}

fn local_distinct(
    stages: &PreparedAggregateLocalStages,
    host: &Arc<Host>,
    control: &Control,
) -> Result<i64, EvaluationFailure> {
    let mut partial = column(stages.partial(), host);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 2]));
    let arguments = [EvaluatedArgument::Column(&values)];
    let input = SelectedAggregateUpdateInput::try_new(
        stages.partial().contract(),
        Selection::all(3),
        &arguments,
        &[],
        control,
    )?;
    partial
        .prepare_update_batch_evaluation(&[0, 0, 0], input, control)?
        .run(control)?;
    let bytes = partial
        .emit_evaluation(&[0], 1, control)
        .inspect(|out| assert_aggregate(partial.handle().contract(), out))?;
    drop(partial);
    let mut states = column(stages.final_stage(), host);
    let input = SelectedAggregateMergeInput::try_new(
        stages.final_stage().contract(),
        Selection::all(1),
        EvaluatedArgument::Column(&bytes),
        control,
    )?;
    states
        .prepare_merge_batch_evaluation(&[0], input, control)?
        .run(control)?;
    let out = states
        .emit_evaluation(&[0], 1, control)
        .inspect(|out| assert_aggregate(states.handle().contract(), out))?;
    Ok(out.as_any().downcast_ref::<Int64Array>().unwrap().value(0))
}

#[test]
fn local_distinct_keeps_update_merge_control_and_releases_both_stages() {
    let mut source = distinct();
    source.prepare_local_stages(&Compile).unwrap();
    let stages = source.local_stages().unwrap();
    let run = |control: &Control| {
        let host = Arc::new(Host::default());
        let result = local_distinct(stages, &host, control);
        assert_eq!(host.ledger.lock().unwrap().bytes, 0);
        result
    };
    let success = Control::default();
    assert_eq!(run(&success), Ok(2));
    let callbacks = success.trace.lock().unwrap().len();
    assert!(callbacks > 1);
    for cause in causes() {
        for stop in 0..callbacks {
            let control = Control {
                refusal: Some((stop, cause.clone())),
                ..Control::default()
            };
            assert_eq!(run(&control), Err(EvaluationFailure::Kernel(cause.clone())));
            assert_eq!(control.trace.lock().unwrap().len(), stop + 1);
        }
        for phase in [stages.partial(), stages.final_stage()] {
            let host = Arc::new(Host::default());
            let mut states =
                AggregateStateColumn::try_new(phase.clone(), host.clone(), NonZeroUsize::MIN)
                    .unwrap();
            arm_refusal(&host, 0, cause.clone());
            assert_eq!(states.push(&Control::default()), Err(cause.clone()));
            assert!(states.is_empty());
            drop(states);
            assert_eq!(host.ledger.lock().unwrap().bytes, 0);
        }
    }
}
struct PhaseCompile {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for PhaseCompile {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let ordinal = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(ordinal <= stop);
        }
        trace.push(units);
        match self.refusal.clone() {
            Some((stop, cause)) if stop == ordinal => Err(cause),
            _ => Ok(()),
        }
    }
}
#[test]
fn local_distinct_compile_refusal_never_publishes_partial_recipe() {
    let control = PhaseCompile {
        trace: Mutex::default(),
        refusal: None,
    };
    distinct().prepare_local_stages(&control).unwrap();
    let calls = control.trace.lock().unwrap().len();
    assert!(calls > 0);
    for stop in 0..calls {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = PhaseCompile {
                trace: Mutex::default(),
                refusal: Some((stop, cause.clone())),
            };
            let mut source = distinct();
            let original = source.contract().clone();
            assert_eq!(
                source.prepare_local_stages(&control).unwrap_err(),
                compile_failure(cause)
            );
            assert!(source.local_stages().is_none());
            assert!(Arc::ptr_eq(source.contract(), &original));
            assert_eq!(source.contract().phase(), AggregateKernelPhase::Single);
            assert_eq!(control.trace.lock().unwrap().len(), stop + 1);
        }
    }
}

#[test]
fn per_group_estimates_include_inline_intermediate_state() {
    let input: ArrayRef = Arc::new(Float64Array::from(vec![42.0]));
    for name in ["avg", "corr"] {
        let inputs = vec![input.clone(); if name == "avg" { 1 } else { 2 }];
        let mut handle = prepare_handle(name, &inputs);
        handle.prepare_local_stages(&Compile).unwrap();
        let partial = handle.local_stages().unwrap().partial();
        let groups = column(partial, &Arc::new(Host::default()));
        let bytes = partial.state_layout().pad_to_align().size();
        assert!(bytes > 0);
        assert_eq!(groups.group_state_bytes(0).unwrap(), bytes as u128);
        assert!(groups.group_state_bytes(1).is_err());
    }
}

#[test]
fn output_estimates_follow_each_group_in_a_shared_column() {
    use arrow_array::{ListArray, StringArray, types::Float64Type};
    let text: ArrayRef = Arc::new(StringArray::from(vec!["a".repeat(4096)]));
    let value: ArrayRef = Arc::new(Int64Array::from(vec![2]));
    let targets: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(
        vec![Some(0.5); 512],
    )]));
    let inputs = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Utf8, true),
        constant: None,
    }];
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &inputs,
        logical_argument_count: 1,
    };
    let count = builtin_engine_function_catalog()
        .resolve_distinct_aggregate("count", request, &Compile)
        .unwrap();
    let frequency = vec![value.clone(), text.clone(), value];
    let percentile = vec![Arc::new(Float64Array::from(vec![7.0])) as ArrayRef, targets];
    for (handle, values) in [
        (prepare_bound_handle(count, request), vec![text]),
        (
            prepare_handle("approx_most_frequent", &frequency),
            frequency,
        ),
        (prepare_handle("approx_percentile", &percentile), percentile),
    ] {
        let control = Control::default();
        let host = Arc::new(Host::default());
        let mut groups = column(&handle, &host);
        groups.push(&control).unwrap();
        let initial = groups.group_state_bytes(0).unwrap();
        let arguments = values
            .iter()
            .map(EvaluatedArgument::Column)
            .collect::<Vec<_>>();
        let input = SelectedAggregateUpdateInput::try_new(
            handle.contract(),
            Selection::all(1),
            &arguments,
            &[],
            &control,
        )
        .unwrap();
        groups
            .prepare_update_batch_evaluation(&[1], input, &control)
            .unwrap()
            .run(&control)
            .unwrap();
        assert_eq!(groups.group_state_bytes(0).unwrap(), initial);
        assert!(groups.group_state_bytes(1).unwrap() >= initial + 4096);
        drop(groups);
        assert_eq!(host.ledger.lock().unwrap().bytes, 0);
    }
}

#[test]
fn top_k_payloads_follow_their_backing_allocations() {
    use novarocks_functions::approx_top_k_core::{
        ApproxTopKState, evict_one_counter, merge_payload, serialize_state, update_row,
    };
    let host = Arc::new(Host::default());
    let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
    let live = || host.ledger.lock().unwrap().bytes - allocator.metadata_bytes();
    let mut top = ApproxTopKState::new(allocator.clone());
    let values: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![
        "x".repeat(4096),
        "y".repeat(7),
    ]));
    for row in [0, 1, 1] {
        update_row(&mut top, &values, row).unwrap();
        assert_eq!(top.retained_bytes(), live());
    }
    let encoded = serialize_state(&top).unwrap();
    let before = top.retained_bytes();
    evict_one_counter(&mut top).unwrap();
    assert!(top.retained_bytes() < before);
    assert_eq!(top.retained_bytes(), live());
    merge_payload(&mut top, &encoded).unwrap();
    assert_eq!(top.retained_bytes(), live());
    assert_eq!(top.entries().len(), 2);
}

#[test]
fn variant_distinct_counts_only_new_canonical_keys() {
    let inputs = [FunctionArgument::Value {
        value_type: FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Variant,
        )
        .unwrap(),
        constant: None,
    }];
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &inputs,
        logical_argument_count: 1,
    };
    let bound = builtin_engine_function_catalog()
        .resolve_distinct_aggregate("count", request, &Compile)
        .unwrap();
    let handle = prepare_bound_handle(bound, request);
    let host = Arc::new(Host::default());
    let mut groups = column(&handle, &host);
    let control = Control::default();
    let mut update = |number: u8| {
        // Five-byte Variant with an empty dictionary and one small integer.
        let bytes = [5, 0, 0, 0, 1, 0, 0, 3 << 2, number];
        let value: ArrayRef = Arc::new(arrow_array::LargeBinaryArray::from(vec![bytes.as_slice()]));
        let args = [EvaluatedArgument::Column(&value)];
        let input = SelectedAggregateUpdateInput::try_new(
            handle.contract(),
            Selection::all(1),
            &args,
            &[],
            &control,
        )
        .unwrap();
        groups
            .prepare_update_batch_evaluation(&[0], input, &control)
            .unwrap()
            .run(&control)
            .unwrap();
        groups.group_state_bytes(0).unwrap()
    };
    let first = update(1);
    assert_eq!(first, update(1));
    assert!(update(2) > first);
}

/// One call over required arguments, evaluated on one non-empty group.
struct RequiredCall {
    name: &'static str,
    types: Vec<FunctionValueType>,
    columns: Vec<ArrayRef>,
    distinct: bool,
}

fn required(name: &'static str, columns: &[&ArrayRef]) -> RequiredCall {
    RequiredCall {
        name,
        types: columns
            .iter()
            .map(|column| {
                FunctionValueType::from_legacy_declared_projection(
                    column.data_type().clone(),
                    false,
                )
            })
            .collect(),
        columns: columns
            .iter()
            .map(|column| ArrayRef::clone(column))
            .collect(),
        distinct: false,
    }
}

impl RequiredCall {
    fn prepare(&self, phase: AggregateKernelPhase) -> PreparedAggregateHandle {
        self.try_prepare(phase)
            .unwrap_or_else(|error| panic!("{} {phase:?}: {error:?}", self.name))
    }

    fn try_prepare(
        &self,
        phase: AggregateKernelPhase,
    ) -> Result<PreparedAggregateHandle, FunctionSpecializationFailure> {
        let arguments = self
            .types
            .iter()
            .map(|value_type| FunctionArgument::Value {
                value_type: value_type.clone(),
                constant: None,
            })
            .collect::<Vec<_>>();
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        let catalog = builtin_engine_function_catalog();
        let bound = catalog
            .resolve_bound_trusted(self.name, FunctionKind::Aggregate, request, &Compile)
            .unwrap_or_else(|error| panic!("{} binding: {error:?}", self.name));
        let selected = Arc::new(bound.selected);
        let context = RelationEffectContext::call(RelationCallId::new(17));
        let uses = (0..arguments.len())
            .map(|ordinal| Some(ExpressionUseId::new(ordinal as u32 + 1)))
            .collect::<Vec<_>>();
        let state_input_type = (!phase.consumes_logical_arguments()).then(|| {
            selected
                .aggregate
                .as_ref()
                .unwrap()
                .intermediate_type
                .clone()
        });
        let argument_uses = match &state_input_type {
            Some(state_input_type) => CallArgumentUses::AggregateMerge {
                phase,
                state_context: ExpressionEffectContext {
                    use_id: ExpressionUseId::new(111),
                    region: EvaluationRegionId::new(0),
                    demand: EvaluationDemand::Value,
                }
                .into(),
                state_input_type,
            },
            None => CallArgumentUses::SelectedChannels(&uses),
        };
        // ARRAY states are read only with their producer's facts.
        let state_interpretation = self.name.starts_with("array_agg").then(|| {
            Arc::new(AggregateStateInterpretation {
                distinct: self.distinct,
                order_keys: AggregateStateOrderKeys::from_pure_boxed(Box::new([])),
            })
        });
        let prepared = catalog.prepare_fresh_selected(
            CallEffectInput {
                function_id: &bound.function_id,
                kind: FunctionKind::Aggregate,
                selected: &selected,
                request,
                argument_uses,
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
                    state_interpretation,
                    phase,
                    // A merge call does not repeat the flag of its producer.
                    distinct: self.distinct && phase.consumes_logical_arguments(),
                    order_keys: Arc::from([]),
                    state_input_type: state_input_type.clone(),
                },
            },
            &Compile,
        )?;
        let PreparedPureKernel::Aggregate(handle) = prepared.prepared() else {
            panic!("selected aggregate");
        };
        Ok(handle.clone())
    }

    /// Run the phase over all rows of `columns` and check its declared output.
    fn run(&self, phase: AggregateKernelPhase, columns: &[ArrayRef]) -> ArrayRef {
        let handle = self.prepare(phase);
        let rows = (0..columns[0].len()).collect::<Vec<_>>();
        let groups = vec![0; rows.len()];
        run_batches(&handle, &[(columns, &rows, &groups)], 1)
    }
}

/// Feed each batch of arguments or states, its selected rows and their groups
/// to one state column, then check the declared output of the phase.
fn run_batches(
    handle: &PreparedAggregateHandle,
    batches: &[(&[ArrayRef], &[usize], &[usize])],
    groups: usize,
) -> ArrayRef {
    let phase = handle.contract().phase();
    let control = Control::default();
    // Digest families also reserve their opaque heap with the host.
    let host = Arc::new(testkit::CountingAllocator::new(usize::MAX));
    let mut states =
        AggregateStateColumn::try_new(handle.clone(), host, NonZeroUsize::new(groups).unwrap())
            .unwrap();
    for _ in 0..groups {
        states.push(&control).unwrap();
    }
    for &(columns, rows, row_groups) in batches {
        let selection = Selection::try_sparse(columns[0].len(), rows).unwrap();
        if phase.consumes_logical_arguments() {
            let arguments = columns
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>();
            let input = SelectedAggregateUpdateInput::try_new(
                handle.contract(),
                selection,
                &arguments,
                &[],
                &control,
            )
            .unwrap();
            states
                .prepare_update_batch_evaluation(row_groups, input, &control)
                .unwrap()
                .run(&control)
                .unwrap_or_else(|error| panic!("{phase:?}: {error:?}"));
        } else {
            let input = SelectedAggregateMergeInput::try_new(
                handle.contract(),
                selection,
                EvaluatedArgument::Column(&columns[0]),
                &control,
            )
            .unwrap();
            states
                .prepare_merge_batch_evaluation(row_groups, input, &control)
                .unwrap()
                .run(&control)
                .unwrap_or_else(|error| panic!("{phase:?}: {error:?}"));
        }
    }
    let output = (0..groups).collect::<Vec<_>>();
    states
        .emit_evaluation(&output, groups, &control)
        .inspect(|out| assert_aggregate(handle.contract(), out))
        .unwrap_or_else(|error| panic!("{phase:?}: {error:?}"))
}

#[test]
fn every_family_keeps_its_declared_nullability_over_required_arguments() {
    const NULLABLE: bool = true;
    const REQUIRED: bool = false;
    // These calls run only as one stage and never deliver a state.
    const SINGLE_ONLY: [&str; 4] = [
        "approx_percentile",
        "approx_most_frequent",
        "merge_set_digest",
        "listagg",
    ];
    let int: ArrayRef = Arc::new(Int64Array::from(vec![7, 3, 3, 9]));
    let double: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5, 4.0, 8.0]));
    let other: ArrayRef = Arc::new(Float64Array::from(vec![2.0, 1.0, 5.0, 3.0]));
    let boolean: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true, true]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "b", "c"]));
    let comma: ArrayRef = Arc::new(StringArray::from(vec![","; 4]));
    let two: ArrayRef = Arc::new(Int64Array::from(vec![2; 4]));
    let ten: ArrayRef = Arc::new(Int64Array::from(vec![10; 4]));
    let half: ArrayRef = Arc::new(Float64Array::from(vec![0.5; 4]));
    let yes: ArrayRef = Arc::new(BooleanArray::from(vec![true; 4]));
    // A required child must stay non-NULL even where the root may be NULL.
    let row: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("id", DataType::Int64, false)].into(),
        vec![int.clone()],
        None,
    ));
    let build = |name: &'static str, input: &ArrayRef, merge: &'static str| {
        let call = required(name, &[input]);
        let handle = call.prepare(AggregateKernelPhase::Single);
        RequiredCall {
            name: merge,
            types: vec![handle.contract().final_type().with_nullable(false).unwrap()],
            columns: vec![call.run(AggregateKernelPhase::Single, &call.columns)],
            distinct: false,
        }
    };

    let mut calls = vec![
        // (call, intermediate state, final value)
        (required("count", &[&int]), REQUIRED, REQUIRED),
        (required("count_if", &[&boolean]), REQUIRED, REQUIRED),
        (
            required("multi_distinct_count", &[&int]),
            REQUIRED,
            REQUIRED,
        ),
        (
            required("multi_distinct_count", &[&row]),
            REQUIRED,
            REQUIRED,
        ),
        (required("approx_distinct", &[&int]), REQUIRED, REQUIRED),
        (
            required("__json_group_representative", &[&row]),
            NULLABLE,
            REQUIRED,
        ),
        (
            required("approx_percentile", &[&int, &half]),
            REQUIRED,
            NULLABLE,
        ),
        (
            required("approx_most_frequent", &[&two, &int, &ten]),
            REQUIRED,
            NULLABLE,
        ),
        (
            required("numeric_histogram", &[&two, &double]),
            REQUIRED,
            NULLABLE,
        ),
        (required("approx_set", &[&int]), REQUIRED, NULLABLE),
        (required("make_set_digest", &[&int]), REQUIRED, NULLABLE),
        (required("tdigest_agg", &[&double]), REQUIRED, NULLABLE),
        (required("qdigest_agg", &[&int]), REQUIRED, NULLABLE),
        (build("approx_set", &int, "merge"), REQUIRED, NULLABLE),
        (build("tdigest_agg", &double, "merge"), REQUIRED, NULLABLE),
        (build("qdigest_agg", &int, "merge"), REQUIRED, NULLABLE),
        (
            build("make_set_digest", &int, "merge_set_digest"),
            REQUIRED,
            NULLABLE,
        ),
        (
            required("percentile_approx", &[&double, &half]),
            NULLABLE,
            NULLABLE,
        ),
        (
            required("percentile_approx_weighted", &[&double, &int, &half]),
            NULLABLE,
            NULLABLE,
        ),
        (
            required("approx_top_k", &[&int, &two, &ten]),
            NULLABLE,
            NULLABLE,
        ),
        (
            required("listagg", &[&text, &comma, &yes, &comma, &yes]),
            NULLABLE,
            NULLABLE,
        ),
        (required("map_agg", &[&int, &row]), NULLABLE, NULLABLE),
    ];
    for name in ["any_value", "arbitrary", "array_agg", "array_agg_distinct"] {
        calls.push((required(name, &[&int]), NULLABLE, NULLABLE));
        calls.push((required(name, &[&row]), NULLABLE, NULLABLE));
    }
    for name in ["min_by", "max_by"] {
        calls.push((required(name, &[&int, &double]), NULLABLE, NULLABLE));
        calls.push((required(name, &[&row, &double]), NULLABLE, NULLABLE));
    }
    for name in ["min", "max"] {
        calls.push((required(name, &[&int]), NULLABLE, NULLABLE));
        calls.push((required(name, &[&int, &two]), NULLABLE, NULLABLE));
    }
    for name in ["min_n", "max_n"] {
        calls.push((required(name, &[&int, &two]), NULLABLE, NULLABLE));
    }
    for name in [
        "bitwise_and_agg",
        "bitwise_or_agg",
        "bitwise_xor_agg",
        "checksum",
        "histogram",
    ] {
        calls.push((required(name, &[&int]), NULLABLE, NULLABLE));
    }
    for name in ["bool_and", "every", "bool_or", "booland_agg", "boolor_agg"] {
        calls.push((required(name, &[&boolean]), NULLABLE, NULLABLE));
    }
    for name in [
        "sum",
        "avg",
        "multi_distinct_sum",
        "multi_distinct_avg",
        "geometric_mean",
        "kurtosis",
        "skewness",
        "std",
        "stddev",
        "stddev_pop",
        "stddev_samp",
        "var_pop",
        "var_samp",
        "variance",
        "variance_pop",
        "variance_samp",
    ] {
        calls.push((required(name, &[&double]), NULLABLE, NULLABLE));
    }
    for name in [
        "corr",
        "covar_pop",
        "covar_samp",
        "regr_intercept",
        "regr_slope",
    ] {
        calls.push((required(name, &[&double, &other]), NULLABLE, NULLABLE));
    }

    for (call, state_nullable, final_nullable) in &calls {
        let single = call.prepare(AggregateKernelPhase::Single);
        let contract = single.contract();
        assert_eq!(
            (
                contract.intermediate_type().nullable(),
                contract.final_type().nullable()
            ),
            (*state_nullable, *final_nullable),
            "{} declared nullability",
            call.name
        );
        call.run(AggregateKernelPhase::Single, &call.columns);
        if SINGLE_ONLY.contains(&call.name) {
            assert!(
                call.try_prepare(AggregateKernelPhase::Partial).is_err(),
                "{} now delivers a state that must be checked",
                call.name
            );
            continue;
        }
        let partial = call.run(AggregateKernelPhase::Partial, &call.columns);
        let merged = call.run(AggregateKernelPhase::Intermediate, &[partial]);
        call.run(AggregateKernelPhase::Final, &[merged]);
    }
}

#[test]
fn a_forked_state_keeps_its_own_rows() {
    let host = Arc::new(Host::default());
    let control = Control::default();
    let values: ArrayRef = Arc::new(Int64Array::from(vec![3, 5, 7]));
    let fold = |state: &mut OwnedAggregateState, row: usize| {
        let arguments = [EvaluatedArgument::Column(&values)];
        let handle = state.handle().clone();
        let rows = [row];
        let selection = Selection::try_sparse(3, &rows).unwrap();
        let contract = handle.contract();
        let input =
            SelectedAggregateUpdateInput::try_new(contract, selection, &arguments, &[], &control);
        let mut frame = state
            .prepare_update_batch_evaluation(&[0], input.unwrap(), &control)
            .unwrap();
        frame.run(&control).unwrap();
    };
    let result = |state: &OwnedAggregateState| {
        let value = state.emit_evaluation(1, &control).unwrap();
        value
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };
    for (name, first, second) in [("sum", 8, 10), ("count", 2, 2), ("max", 5, 7)] {
        let handle = prepare_handle(name, std::slice::from_ref(&values));
        let mut state = OwnedAggregateState::try_new(handle, host.clone(), &control).unwrap();
        fold(&mut state, 0);
        let mut fork = state.try_fork(&control).unwrap().expect(name);
        fold(&mut state, 1);
        fold(&mut fork, 2);
        assert_eq!((result(&state), result(&fork)), (first, second), "{name}");
        // Either one can leave first.
        drop(state);
        assert_eq!(result(&fork), second, "{name}");
    }
    // Not every kernel copies its state.
    let handle = prepare_handle("approx_distinct", std::slice::from_ref(&values));
    let mut state = OwnedAggregateState::try_new(handle, host.clone(), &control).unwrap();
    fold(&mut state, 0);
    assert!(state.try_fork(&control).unwrap().is_none());
    assert_eq!(state.emit_evaluation(1, &control).unwrap().len(), 1);
    drop(state);
    assert_eq!(host.ledger.lock().unwrap().bytes, 0);
}
