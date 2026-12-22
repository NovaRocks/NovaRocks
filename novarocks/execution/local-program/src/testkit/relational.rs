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

//! Frozen owners, counters and writer graphs shared by call and channel tests.
//! Each caller supplies the original scalar catalogue and evaluation environment.

use crate::*;
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_functions::*;
use novarocks_scalar_types::EvaluationDemand;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, DecimalOverflowPolicy, ExpressionUseId,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    RelationCallId, RelationEffectContext, SemanticParameters,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Arc;
use std::{
    num::NonZeroUsize,
    sync::atomic::{AtomicUsize, Ordering},
};

pub struct Compile(Option<CompileControlError>);
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        assert!(work <= 256);
        self.0.clone().map_or(Ok(()), Err)
    }
}

pub const COMPILE: Compile = Compile(None);

#[derive(Clone, Copy)]
pub struct UnitInputs<'a> {
    pub catalog: &'a PureEngineFunctionCatalog,
    pub environment: novarocks_expression::EvaluationEnvironment<'a>,
}

/// Materialize the real input roots used by relation-call fixtures.
pub fn argument_unit(
    inputs: UnitInputs<'_>,
    types: &[FunctionValueType],
) -> Arc<novarocks_expression::CompiledExprSet> {
    let values: Vec<_> = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            (
                novarocks_expression_types::ValueId::new(ordinal as u32),
                ty.clone(),
            )
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(
        types
            .iter()
            .enumerate()
            .map(|(ordinal, ty)| ty.try_to_field(format!("argument_{ordinal}")).unwrap())
            .collect::<Vec<_>>(),
    ));
    let layout = crate::StaticLayout::try_new(
        schema,
        types
            .iter()
            .enumerate()
            .map(|(ordinal, _)| crate::SlotId::new(ordinal as u32))
            .collect::<Vec<_>>()
            .into(),
    )
    .unwrap();
    let roots: Vec<_> = types
        .iter()
        .enumerate()
        .map(|(ordinal, _)| (ordinal, novarocks_scalar_types::EvaluationDemand::Value))
        .collect();
    crate::testkit::read_unit(
        &layout,
        types,
        &values,
        &roots,
        inputs.catalog,
        inputs.environment,
    )
}

#[derive(Debug, Default)]
pub struct Counts {
    pub resolve: AtomicUsize,
    legacy: AtomicUsize,
    pub refine: AtomicUsize,
    pub aggregate: AtomicUsize,
    adapter: AtomicUsize,
    window: AtomicUsize,
    table: AtomicUsize,
    pub state_create: AtomicUsize,
    pub state_drop: AtomicUsize,
    update: AtomicUsize,
    merge: AtomicUsize,
    pub begin: AtomicUsize,
    pub finish: AtomicUsize,
    pub instance_drop: AtomicUsize,
}

fn value_type(data_type: DataType) -> FunctionValueType {
    FunctionValueType::new(data_type, false)
}

fn state_format() -> AggregateStateFormatIdentity {
    AggregateStateFormatIdentity::try_new("fixture/catalogue/sum-state-v1").unwrap()
}

fn base(kind: FunctionKind) -> FunctionEffectDeclaration {
    let (argument_control, instance_state, own_row_error) = match kind {
        FunctionKind::Aggregate => (
            ArgumentControl::Aggregate,
            FunctionInstanceState::AggregateInstance,
            FunctionIntrinsicRowError::NotRowEvaluated,
        ),
        FunctionKind::Window => (
            ArgumentControl::Window,
            FunctionInstanceState::WindowPartition,
            FunctionIntrinsicRowError::NotRowEvaluated,
        ),
        FunctionKind::Table => (
            ArgumentControl::Table,
            FunctionInstanceState::TableInstance,
            FunctionIntrinsicRowError::NoRowError,
        ),
        FunctionKind::Scalar => (
            ArgumentControl::Eager,
            FunctionInstanceState::None,
            FunctionIntrinsicRowError::NoRowError,
        ),
    };
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control,
        instance_state,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::default(),
    }
}

pub struct Owner {
    pub declaration: FunctionBindingDeclaration,
    pub implementations: Vec<PureImplementationDeclaration>,
    pub selections: Vec<Arc<FunctionBindingSelection>>,
    pub counts: Arc<Counts>,
}

impl Owner {
    pub fn new(kind: FunctionKind, abis: &[PureKernelAbi]) -> Self {
        let id = FunctionId::try_new(format!("fixture/catalogue/{kind:?}-v1")).unwrap();
        let mut overloads = Vec::new();
        let mut implementations = Vec::new();
        let mut selections = Vec::new();
        for (ordinal, &abi) in abis.iter().enumerate() {
            let overload = FunctionOverloadId::try_new(format!("fixture/typed-{ordinal}")).unwrap();
            let argument = value_type(DataType::Int64);
            overloads.push(FunctionOverloadDeclaration::from_effects(
                overload.clone(),
                format!("{:?}", argument.data_type()),
                "Int64",
                (kind == FunctionKind::Aggregate).then(|| AggregateBindingDeclaration {
                    state_argument_contract:
                        novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                    intermediate_pattern: "Int64".into(),
                    state_format: state_format(),
                }),
                base(kind),
            ));
            implementations.push(PureImplementationDeclaration {
                overload: overload.clone(),
                implementation: PureImplementationId::try_new(format!(
                    "fixture/catalogue/cpu-{ordinal}-v1"
                ))
                .unwrap(),
                abi,
            });
            let output = value_type(DataType::Int64);
            selections.push(Arc::new(FunctionBindingSelection {
                overload,
                argument_types: vec![FunctionArgumentType::Value(argument)].into(),
                result_type: if kind == FunctionKind::Table {
                    FunctionResultType::Relation(vec![output].into())
                } else {
                    FunctionResultType::Scalar(output)
                },
                aggregate: (kind == FunctionKind::Aggregate).then(|| AggregateBindingSelection {
                    state_argument_contract:
                        novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                    intermediate_type: value_type(DataType::Int64),
                    state_format: state_format(),
                }),
            }));
        }
        Self {
            declaration: FunctionBindingDeclaration::try_new_complete(id, kind, overloads).unwrap(),
            implementations,
            selections,
            counts: Arc::default(),
        }
    }
    pub fn frozen(&self, selected: &FunctionBindingSelection) -> CallEffects {
        let declaration = self
            .declaration
            .effect_declaration(&selected.overload)
            .unwrap();
        CallEffects {
            value_stability: declaration.value_stability,
            own_row_error: declaration.own_row_error,
            failure_behavior: declaration.failure_behavior,
            null_behavior: declaration.null_behavior.clone(),
            argument_control: declaration.argument_control,
            instance_state: declaration.instance_state,
            observable_effects: declaration.observable_effects,
            environment: Box::default(),
            proof_scope: CallProofScope::Unconditional,
        }
    }
    pub fn manifest(&self) -> Vec<InstalledPureKernel> {
        // Fixture installation inventory, independent of the sealed catalogue.
        self.implementations
            .iter()
            .map(|implementation| InstalledPureKernel {
                function: self.declaration.function_id().clone(),
                kind: self.declaration.kind(),
                implementation: implementation.clone(),
                aggregate_state_format: self
                    .selections
                    .iter()
                    .find(|selection| selection.overload == implementation.overload)
                    .and_then(|selection| selection.aggregate.as_ref())
                    .map(|aggregate| aggregate.state_format.clone()),
            })
            .collect()
    }
}

impl PureFunctionMetadataOwner for Owner {
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}

impl FunctionBindingResolver for Owner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.counts.resolve.fetch_add(1, Ordering::Relaxed);
        self.selections
            .iter()
            .find(|selected| {
                selected.argument_types.as_ref()
                    == request
                        .arguments
                        .iter()
                        .map(FunctionArgument::argument_type)
                        .collect::<Vec<_>>()
            })
            .map(|selected| selected.as_ref().clone())
            .ok_or(FunctionBindingError::NoMatchingOverload)
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if request.logical_argument_count != selected.argument_types.len()
            || !self
                .selections
                .iter()
                .any(|candidate| candidate.as_ref() == selected)
            || request.arguments.len() != selected.argument_types.len()
            || request
                .arguments
                .iter()
                .zip(selected.argument_types.iter())
                .any(|(argument, expected)| argument.argument_type() != *expected)
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        Ok(())
    }
}

impl FunctionEffectOwner for Owner {
    type Error = FunctionBindingError;
    fn declaration(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        if function != self.declaration.function_id() {
            return Err(FunctionBindingError::UnknownFunction);
        }
        self.declaration.effect_declaration(&selected.overload)
    }
    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 1)
            .map_err(FunctionEffectOwnerError::Control)?;
        self.validate_selected(input.selected, input.request, control)?;
        self.counts.refine.fetch_add(1, Ordering::Relaxed);
        Ok(CallEffects {
            proof_scope: input.proof_scope,
            ..self.frozen(input.selected)
        })
    }
}

impl AggregateSignatureResolver for Owner {
    fn resolve_aggregate(
        &self,
        arguments: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        self.counts.legacy.fetch_add(1, Ordering::Relaxed);
        let selected = self
            .selections
            .iter()
            .find(|selected| {
                selected.argument_types.len() == arguments.len()
                    && selected.argument_types.iter().zip(arguments).all(|(argument, expected)|
                        matches!(argument, FunctionArgumentType::Value(ty) if ty.data_type() == expected)
                    )
            })
            .ok_or(FunctionResolutionError::NoMatchingSignature {
                candidates: self.selections.len(),
            })?;
        let aggregate = selected.aggregate.as_ref().unwrap();
        let FunctionResultType::Scalar(output) = &selected.result_type else {
            unreachable!("aggregate fixture has one scalar result")
        };
        Ok(ResolvedAggregateSignature {
            overload: AggregateOverloadIdentity::from(&selected.overload),
            argument_types: arguments.to_vec(),
            intermediate_type: aggregate.intermediate_type.data_type().clone(),
            output_type: output.data_type().clone(),
            state_format: aggregate.state_format.clone(),
        })
    }
    fn produces_null(&self) -> bool {
        false
    }
}

pub struct Call<'owner> {
    pub owner: &'owner Owner,
    pub selected: Arc<FunctionBindingSelection>,
    arguments: Vec<FunctionArgument>,
    uses: Vec<Option<ExpressionUseId>>,
    _argument_unit: Arc<novarocks_expression::CompiledExprSet>,
    parameters: SemanticParameters,
    pub context_id: u32,
    state_input_type: FunctionValueType,
}

impl<'owner> Call<'owner> {
    pub fn new(inputs: UnitInputs<'_>, owner: &'owner Owner, ordinal: usize) -> Self {
        let selected = owner.selections[ordinal].clone();
        let arguments = selected
            .argument_types
            .iter()
            .map(|argument| match argument {
                FunctionArgumentType::Value(value_type) => FunctionArgument::Value {
                    value_type: value_type.clone(),
                    constant: None,
                },
                FunctionArgumentType::CandidateGroup { .. }
                | FunctionArgumentType::Lambda { .. } => unreachable!("typed fixture uses values"),
            })
            .collect();
        let types: Vec<_> = selected
            .argument_types
            .iter()
            .map(|ty| match ty {
                FunctionArgumentType::Value(ty) => ty.clone(),
                FunctionArgumentType::CandidateGroup { .. }
                | FunctionArgumentType::Lambda { .. } => unreachable!("typed fixture uses values"),
            })
            .collect();
        let argument_unit = argument_unit(inputs, &types);
        let uses = (0..types.len())
            .map(|ordinal| {
                Some(
                    argument_unit
                        .root(novarocks_expression_types::RootOrdinal::new(ordinal as u32))
                        .unwrap()
                        .use_id,
                )
            })
            .collect();
        Self {
            owner,
            selected,
            arguments,
            uses,
            _argument_unit: argument_unit,
            parameters: SemanticParameters::try_new([]).unwrap(),
            context_id: u32::MAX,
            state_input_type: value_type(DataType::Int64),
        }
    }
    pub fn input(&self) -> CallEffectInput<'_> {
        CallEffectInput {
            context: self.context().into(),
            argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(&self.uses),
            function_id: self.owner.declaration.function_id(),
            kind: self.owner.declaration.kind(),
            selected: &self.selected,
            request: FunctionBindingRequest {
                expected_result_type: None,
                arguments: &self.arguments,
                logical_argument_count: 1,
            },
            environment: &[],
            parameters: &self.parameters,
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            proof_scope: CallProofScope::Unconditional,
        }
    }
    pub fn input_for_phase(&self, phase: AggregateKernelPhase) -> CallEffectInput<'_> {
        let mut input = self.input();
        if !phase.consumes_logical_arguments() {
            input.argument_uses = novarocks_functions::CallArgumentUses::AggregateMerge {
                phase,
                state_context: RelationEffectContext::materialized_input(RelationCallId::new(
                    self.context_id,
                ))
                .into(),
                state_input_type: &self.state_input_type,
            };
        }
        input
    }
    fn context(&self) -> RelationEffectContext {
        RelationEffectContext::call(RelationCallId::new(self.context_id))
    }
    pub fn children(&self) -> ScopedRelationalEffects {
        ScopedRelationalEffects::pure_value(self.context())
    }
}

pub fn aggregate_options(phase: AggregateKernelPhase) -> AggregatePreparationOptions {
    AggregatePreparationOptions {
        state_interpretation: None,
        phase,
        distinct: false,
        order_keys: Arc::from([]),
        state_input_type: None,
    }
}

impl PureAggregateImplementation for Owner {
    type Kernel = Sum;
    fn prepare_aggregate(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Sum>, KernelFailure> {
        self.counts.aggregate.fetch_add(1, Ordering::Relaxed);
        assert_eq!(input.function_id, self.declaration.function_id());
        assert!(std::ptr::eq(input.selected, contract.call().selected()));
        Ok(Arc::new(Sum {
            contract,
            counts: self.counts.clone(),
        }))
    }
}

#[derive(Debug)]
pub struct Sum {
    contract: Arc<AggregateCallContract>,
    pub counts: Arc<Counts>,
}

impl Sum {
    fn binary_counts(&self) -> bool {
        // An ordered single-phase sum has no merge state.
        self.contract
            .merge_state()
            .is_some_and(|state| state.intermediate_type.data_type() == &DataType::Binary)
    }
}

pub struct SumState {
    value: i64,
    pub counts: Arc<Counts>,
}

impl Drop for SumState {
    fn drop(&mut self) {
        self.counts.state_drop.fetch_add(1, Ordering::Relaxed);
    }
}

fn number(argument: EvaluatedArgument<'_>, ordinal: usize, row: usize) -> i64 {
    let at = argument.value_row(ordinal, row);
    match argument.array().data_type() {
        DataType::Int32 => i64::from(
            argument
                .array()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(at),
        ),
        DataType::Int64 => argument
            .array()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(at),
        _ => unreachable!("exact fixture signature checked integer inputs"),
    }
}

impl PreparedAggregateKernel for Sum {
    type State = SumState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::FixedZero
    }
    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SumState, KernelFailure> {
        control.checkpoint(1)?;
        self.counts.state_create.fetch_add(1, Ordering::Relaxed);
        Ok(SumState {
            value: 0,
            counts: self.counts.clone(),
        })
    }
    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        Ok(input)
    }
    fn update_row<'a>(
        &self,
        state: &mut SumState,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        self.counts.update.fetch_add(1, Ordering::Relaxed);
        // The zero-argument and binary writer-statistics fixtures count rows.
        if input.logical_arguments().is_empty() || self.binary_counts() {
            state.value += 1;
            return Ok(());
        }
        state.value += number(
            input.logical_arguments()[0],
            ordinal,
            input.selection().row(ordinal).unwrap(),
        );
        Ok(())
    }
    fn prepare_merge<'a>(
        &'a self,
        input: SelectedAggregateMergeInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        Ok(input)
    }
    fn merge_row<'a>(
        &self,
        state: &mut SumState,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        self.counts.merge.fetch_add(1, Ordering::Relaxed);
        if self.binary_counts() {
            let argument = input.state();
            let row = argument.value_row(ordinal, input.selection().row(ordinal).unwrap());
            let bytes = argument
                .array()
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap();
            state.value += i64::from_le_bytes(bytes.value(row).try_into().unwrap());
            return Ok(());
        }
        state.value += number(
            input.state(),
            ordinal,
            input.selection().row(ordinal).unwrap(),
        );
        Ok(())
    }
    fn build_intermediate<'a, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'a SumState>,
    {
        control.checkpoint(1)?;
        if self.binary_counts() {
            return Ok(Arc::new(arrow_array::BinaryArray::from_iter_values(
                states.map(|state| state.value.to_le_bytes()),
            )));
        }
        Ok(Arc::new(Int64Array::from(
            states.map(|state| state.value).collect::<Vec<_>>(),
        )))
    }
    fn build_final<'a, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'a SumState>,
    {
        self.build_intermediate(states, control)
    }
    fn retained_bytes(&self, _: &SumState) -> usize {
        0
    }
}

impl PureAggregateWindowImplementation for Owner {
    fn prepare_aggregate_window(
        &self,
        aggregate: Arc<Sum>,
        contract: Arc<WindowCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        self.counts.adapter.fetch_add(1, Ordering::Relaxed);
        assert!(Arc::ptr_eq(&self.counts, &aggregate.counts));
        assert_eq!(aggregate.contract().phase(), AggregateKernelPhase::Single);
        assert!(Arc::ptr_eq(
            contract.aggregate().unwrap(),
            aggregate.contract()
        ));
        Ok(Arc::new(Window {
            contract,
            aggregate: Some(aggregate),
            counts: self.counts.clone(),
        }))
    }
}

impl PureWindowImplementation for Owner {
    fn prepare_window(
        &self,
        _: CallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        self.counts.window.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(Window {
            contract,
            aggregate: None,
            counts: self.counts.clone(),
        }))
    }
}

#[derive(Debug)]
struct Window {
    contract: Arc<WindowCallContract>,
    aggregate: Option<Arc<Sum>>,
    pub counts: Arc<Counts>,
}

struct Partition {
    results: Vec<i64>,
    pub counts: Arc<Counts>,
}

impl Drop for Partition {
    fn drop(&mut self) {
        self.counts.instance_drop.fetch_add(1, Ordering::Relaxed);
    }
}

impl PreparedWindowKernel for Window {
    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }
    fn partition_retained_upper_bound(&self, rows: usize) -> Result<usize, KernelFailure> {
        Ok(size_of::<Partition>() + rows * size_of::<i64>())
    }
    fn begin_partition<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        self.counts.begin.fetch_add(1, Ordering::Relaxed);
        let full = input.full_input();
        let mut results = Vec::with_capacity(full.partition_rows());
        for (row, frame) in input.frames().iter().enumerate() {
            control.checkpoint(1)?;
            if let Some(aggregate) = &self.aggregate {
                let rows = (frame.start..frame.end).collect::<Vec<_>>();
                let selected = Selection::try_sparse(full.partition_rows(), &rows).unwrap();
                let values = SelectedAggregateUpdateInput::try_new(
                    aggregate.contract(),
                    selected,
                    full.logical_arguments(),
                    full.order_arguments(),
                    control,
                )?;
                let mut state = create_aggregate_state(aggregate.as_ref(), control)?;
                let mut invocation =
                    AggregateUpdateInvocation::try_new(aggregate.as_ref(), values, control)?;
                while invocation.next_selected_ordinal().is_some() {
                    invocation.update_next(&mut state, control)?;
                }
                let output = emit_aggregate(aggregate.as_ref(), [&state].into_iter(), 1, control)?;
                results.push(
                    output
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                );
            } else {
                results.push(number(full.logical_arguments()[0], row, row));
            }
        }
        Ok(Box::new(Partition {
            results,
            counts: self.counts.clone(),
        }))
    }
}

impl WindowKernelPartition for Partition {
    fn evaluate<'a>(
        &mut self,
        selection: Selection<'a>,
        _: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        control.checkpoint(1)?;
        SelectedValues::try_new(
            selection,
            &DataType::Int64,
            Arc::new(Int64Array::from(
                selection
                    .iter()
                    .map(|row| self.results[row])
                    .collect::<Vec<_>>(),
            )),
            Box::default(),
        )
        .map_err(|_| {
            KernelFailure::Internal(KernelDiagnostic::new("fixture window output invalid"))
        })
    }
    fn finish(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        self.counts.finish.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.results.capacity() * size_of::<i64>()
    }
}

impl PureTableImplementation for Owner {
    fn prepare_table(
        &self,
        _: CallEffectInput<'_>,
        contract: Arc<TableCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedTableKernel>, KernelFailure> {
        self.counts.table.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(Table {
            contract,
            counts: self.counts.clone(),
        }))
    }
}

#[derive(Debug)]
struct Table {
    contract: Arc<TableCallContract>,
    pub counts: Arc<Counts>,
}

struct Cursor<'a> {
    input: SelectedTableInput<'a, 'a>,
    pub counts: Arc<Counts>,
    position: usize,
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.counts.instance_drop.fetch_add(1, Ordering::Relaxed);
    }
}

impl PreparedTableKernel for Table {
    fn contract(&self) -> &Arc<TableCallContract> {
        &self.contract
    }
    fn cursor_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Ok(size_of::<Cursor<'_>>())
    }
    fn begin_selected<'a>(
        self: Arc<Self>,
        input: SelectedTableInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn TableKernelCursor + 'a>, KernelFailure> {
        control.checkpoint(1)?;
        self.counts.begin.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(Cursor {
            input,
            counts: self.counts.clone(),
            position: 0,
        }))
    }
}

impl TableKernelCursor for Cursor<'_> {
    fn next(
        &mut self,
        capacity: TableStepCapacity,
        control: &dyn KernelEvaluationControl,
    ) -> Result<TableCursorStep, KernelFailure> {
        control.checkpoint(1)?;
        let selection = self.input.selection();
        if capacity.page.rows == 0 || capacity.page.completions == 0 {
            return Ok(TableCursorStep::CapacityRequired(
                TableCapacityRequirements {
                    row: capacity.page.rows == 0,
                    completion: capacity.page.completions == 0,
                    parent_error: false,
                },
            ));
        }
        let end = selection
            .len()
            .min(self.position + capacity.page.rows.min(capacity.page.completions));
        let output: ArrayRef = Arc::new(Int64Array::from(
            (self.position..end)
                .map(|ordinal| {
                    number(
                        self.input.arguments()[0],
                        ordinal,
                        selection.row(ordinal).unwrap(),
                    )
                })
                .collect::<Vec<_>>(),
        ));
        let parents: Box<[usize]> = (self.position..end).collect();
        self.position = end;
        Ok(TableCursorStep::Page(OwnedTableOutputPage {
            columns: vec![output].into(),
            parent_ordinals: parents.clone(),
            completed_parents: parents,
            parent_errors: Box::default(),
            eof: end == selection.len(),
        }))
    }
    fn finish(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        self.counts.finish.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
    }
}

pub fn seal(
    definition: FunctionDefinition,
    manifest: Vec<InstalledPureKernel>,
) -> Result<PureEngineFunctionCatalog, PureCatalogError> {
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition).unwrap();
    builder.seal_pure(manifest)
}

pub fn aggregate_catalog(owner: Arc<Owner>) -> PureEngineFunctionCatalog {
    seal(
        FunctionDefinition::try_new_pure_aggregate_window(
            "typed_sum",
            FunctionVisibility::Public,
            owner.clone(),
        )
        .unwrap(),
        owner.manifest(),
    )
    .unwrap()
}

pub fn literal_source(ty: DataType) -> ConstantValue {
    crate::testkit::integer_typed(7, FunctionValueType::new(ty, false))
}

pub fn layout(slot: u32, ty: DataType) -> StaticLayout {
    StaticLayout::try_new(
        Arc::new(Schema::new(vec![Field::new("value", ty, false)])),
        Arc::from([SlotId::new(slot)]),
    )
    .unwrap()
}

pub fn source(layout: &StaticLayout) -> ProgramNode {
    let array: ArrayRef = match layout.schema().field(0).data_type() {
        DataType::Int64 => Arc::new(Int64Array::from(vec![3, 999, 5])),
        DataType::Int32 => Arc::new(Int32Array::from(vec![3, 999, 5])),
        _ => unreachable!("fixture source integer carrier"),
    };
    let batch = RecordBatch::try_new(layout.schema().clone(), vec![array]).unwrap();
    ProgramNode::new_local(
        ProgramNodeId::new(0),
        vec![],
        ProgramNodeKind::Values {
            values: StaticValues::try_new(batch, layout.clone()).unwrap(),
        },
        layout.clone(),
    )
}

#[derive(Clone, Debug)]
pub struct Fixture {
    pub graph: LocalProgramGraph,
    pub units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
}

impl std::ops::Deref for Fixture {
    type Target = LocalProgramGraph;
    fn deref(&self) -> &Self::Target {
        &self.graph
    }
}

pub fn program(
    inputs: UnitInputs<'_>,
    nodes: Vec<ProgramNode>,
    value: ConstantValue,
    requirements: Vec<BindingRequirement>,
) -> Fixture {
    program_result(inputs, nodes, value, requirements).unwrap()
}

pub fn program_result(
    inputs: UnitInputs<'_>,
    nodes: Vec<ProgramNode>,
    value: ConstantValue,
    requirements: Vec<BindingRequirement>,
) -> Result<Fixture, LocalProgramError> {
    let mut roots = Vec::new();
    let mut next = || {
        let ordinal = roots.len();
        roots.push((0, EvaluationDemand::Value));
        crate::testkit::root(0, ordinal as u32)
    };
    let nodes = nodes
        .into_iter()
        .map(|node| {
            let mut kind = node.kind().clone();
            match &mut kind {
                ProgramNodeKind::Aggregate {
                    group_by,
                    functions,
                    ..
                }
                | ProgramNodeKind::GroupedTopN {
                    group_by,
                    functions,
                    ..
                } => {
                    for root in group_by {
                        *root = next();
                    }
                    for function in functions {
                        for root in &mut function.inputs {
                            *root = next();
                        }
                    }
                }
                ProgramNodeKind::Analytic {
                    partition_exprs,
                    order_by_exprs,
                    functions,
                    ..
                } => {
                    for root in partition_exprs.iter_mut().chain(order_by_exprs) {
                        *root = next();
                    }
                    for function in functions {
                        for root in &mut function.args {
                            *root = next();
                        }
                    }
                }
                ProgramNodeKind::TableWriter { projection, .. } => {
                    for root in &mut projection.expressions {
                        *root = next();
                    }
                }
                _ => {}
            }
            ProgramNode::new_local(
                node.local_id(),
                node.physical_sources().to_vec(),
                kind,
                node.output_layout().clone(),
            )
        })
        .collect::<Vec<_>>();
    let units = if roots.is_empty() {
        vec![]
    } else {
        vec![crate::testkit::constant_unit(
            &[value],
            &roots,
            inputs.catalog,
            inputs.environment,
        )]
    };
    let root = ProgramNodeId::new(nodes.len() - 1);
    let profile = CompileProfile::new(
        NonZeroUsize::new(1).unwrap(),
        None,
        KernelAbiVersion::CURRENT,
    );
    let graph = LocalProgramGraph::try_new(
        nodes,
        root,
        &units,
        profile,
        BindingRequirements::try_new(requirements).unwrap(),
    )?;
    Ok(Fixture { graph, units })
}

pub fn resolved_signature(owner: &Owner) -> ResolvedAggregateSignature {
    let selected = &owner.selections[0];
    ResolvedAggregateSignature {
        overload: AggregateOverloadIdentity::try_new(selected.overload.as_str()).unwrap(),
        argument_types: selected
            .argument_types
            .iter()
            .map(|arg| match arg {
                FunctionArgumentType::Value(ty) => ty.data_type().clone(),
                FunctionArgumentType::CandidateGroup { .. }
                | FunctionArgumentType::Lambda { .. } => unreachable!(),
            })
            .collect(),
        intermediate_type: DataType::Int64,
        output_type: DataType::Int64,
        state_format: state_format(),
    }
}

/// The actual fixture catalogue already owns this complete selection. Its
/// static calls retain that exact source; display aliases and raw signatures
/// are not authorities for reconstructing the selected semantics.
pub fn frozen_selection(owner: &Owner) -> Arc<FrozenAggregateSelection> {
    Arc::new(
        FrozenAggregateSelection::try_new(
            owner.declaration.function_id().clone(),
            owner.selections[0].clone(),
            1,
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    )
}

pub fn prepare_aggregate_token(
    catalog: &PureEngineFunctionCatalog,
    call: &Call<'_>,
    phase: AggregateKernelPhase,
) -> PureCallSpecialization {
    let mut options = aggregate_options(phase);
    if !phase.consumes_logical_arguments() {
        options.state_input_type = Some(call.state_input_type.clone());
    }
    catalog
        .prepare_frozen(
            call.input_for_phase(phase),
            call.selected.clone(),
            &call.owner.frozen(&call.selected),
            PureCallPreparation::Aggregate {
                arguments: call.children(),
                options,
            },
            &COMPILE,
        )
        .unwrap()
}

pub fn writer_program(
    inputs: UnitInputs<'_>,
    owner: &Owner,
    partial_input_slot: u32,
    final_input_slot: u32,
) -> Fixture {
    let data = layout(1, DataType::Int64);
    let intermediate = layout(2, DataType::Int64);
    let final_layout = layout(999, DataType::Int64);
    let value = literal_source(DataType::Int64);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let nodes = vec![
        source(&data),
        ProgramNode::new_local(
            ProgramNodeId::new(1),
            vec![],
            ProgramNodeKind::TableWriter {
                input: ProgramNodeId::new(0),
                target,
                projection: StaticWriterProjection {
                    storage_types: vec![None],
                    expressions: vec![crate::testkit::root(0, 0)],
                    layout: data,
                },
                writer_multiplex_layout: intermediate.clone(),
                partial_aggregates: vec![WriterPartialAggregateCall {
                    frozen: Some(frozen_selection(owner)),
                    input_slot_id: SlotId::new(partial_input_slot),
                    function_name: "writer_alias".into(),
                    resolved: resolved_signature(owner),
                    intermediate_slot_id: SlotId::new(2),
                }],
                partial_preparation: None,
            },
            intermediate.clone(),
        ),
        ProgramNode::new_local(
            ProgramNodeId::new(2),
            vec![],
            ProgramNodeKind::TableFinish {
                count_mode: novarocks_result_types::FinishCountMode::WriterReported,
                input_roles: novarocks_result_types::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summary_layouts: novarocks_result_types::PerKind::empty(),
                inputs: vec![ProgramNodeId::new(1)],
                expected_targets: vec![target],
                writer_multiplex_layout: intermediate.clone(),
                root_result_layout: final_layout.clone(),
                final_aggregates: WriterFinalAggregatePlan {
                    prepared: None,
                    calls: vec![WriterFinalAggregateCall {
                        frozen: Some(frozen_selection(owner)),
                        function_name: "finish_alias".into(),
                        resolved: resolved_signature(owner),
                        intermediate_input_slot_id: SlotId::new(final_input_slot),
                        final_output_slot_id: SlotId::new(999),
                    }],
                    statistics: None,
                },
            },
            final_layout.clone(),
        ),
    ];
    program(
        inputs,
        nodes,
        value,
        vec![
            BindingRequirement::TableWriter {
                node: ProgramNodeId::new(1),
                layout: intermediate,
            },
            BindingRequirement::TableFinish {
                node: ProgramNodeId::new(2),
                layout: final_layout,
            },
        ],
    )
}

pub fn partial_site() -> ProgramCallSite {
    ProgramCallSite::WriterPartial {
        node: ProgramNodeId::new(1),
        call: 0,
    }
}

pub fn final_site() -> ProgramCallSite {
    ProgramCallSite::WriterFinal {
        node: ProgramNodeId::new(2),
        call: 0,
    }
}

pub fn writer_tokens(
    inputs: UnitInputs<'_>,
    catalog: &PureEngineFunctionCatalog,
    owner: &Owner,
) -> Vec<(ProgramCallSite, PureCallSpecialization)> {
    let mut partial = Call::new(inputs, owner, 0);
    partial.context_id = u32::MAX - 1;
    let final_call = Call::new(inputs, owner, 0);
    vec![
        (
            partial_site(),
            prepare_aggregate_token(catalog, &partial, AggregateKernelPhase::Partial),
        ),
        (
            final_site(),
            prepare_aggregate_token(catalog, &final_call, AggregateKernelPhase::Final),
        ),
    ]
}
