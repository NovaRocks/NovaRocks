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

//! Aggregate, window and table observations shared by the two public-contract suites.

use arrow_array::{ArrayRef, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::*;
pub(crate) use novarocks_local_program::testkit::relational::*;
use novarocks_local_program::*;
use novarocks_scalar_types::{
    WindowBound, WindowFrame as CommonWindowFrame, WindowFrameExclusion, WindowFrameUnits,
};
use std::{mem::MaybeUninit, sync::Arc, time::Duration};

pub(crate) struct Expressions {
    catalogue: PureEngineFunctionCatalog,
    constants: novarocks_constant_types::ConstantPools,
    parameters: novarocks_scalar_types::SemanticParameters,
}

pub(crate) fn expressions() -> Expressions {
    Expressions {
        catalogue: super::actual_rng_catalogue(),
        constants: novarocks_constant_types::ConstantPools::empty(),
        parameters: novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
    }
}

impl Expressions {
    pub(crate) fn inputs(&self) -> UnitInputs<'_> {
        UnitInputs {
            catalog: &self.catalogue,
            environment: novarocks_expression::EvaluationEnvironment {
                constants: &self.constants,
                parameters: &self.parameters,
            },
        }
    }
}

pub(crate) struct Runtime;
impl KernelEvaluationControl for Runtime {
    fn checkpoint(&self, work: u32) -> Result<(), KernelFailure> {
        assert!(work <= 256);
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        Ok(())
    }
}

pub(crate) const RUNTIME: Runtime = Runtime;

pub(crate) fn window_options() -> WindowCallOptions {
    WindowCallOptions::try_new(
        Some(CommonWindowFrame {
            units: WindowFrameUnits::Rows,
            start: WindowBound::UnboundedPreceding,
            end: WindowBound::CurrentRow,
            exclusion: WindowFrameExclusion::NoOthers,
        }),
        false,
        &COMPILE,
    )
    .unwrap()
}

pub(crate) fn over_prepare(call: &Call<'_>) -> PureCallPreparation {
    PureCallPreparation::AggregateWindow {
        arguments: call.children(),
        options: AggregateWindowPreparationOptions {
            aggregate: aggregate_options(AggregateKernelPhase::Single),
            window: window_options(),
        },
    }
}

pub(crate) fn aggregate_node(
    owner: &Owner,
    intermediate: bool,
    finalize: bool,
    order: StaticAggregateOrder,
    group_roots: usize,
) -> Fixture {
    let output = layout(1, DataType::Int64);
    program(
        expressions().inputs(),
        vec![
            source(&output),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::Aggregate {
                    input: ProgramNodeId::new(0),
                    group_by: vec![crate::fixtures::root(0, 0); group_roots],
                    functions: vec![StaticAggregateCall {
                        callbacks: vec![],
                        filter_root: None,
                        frozen: Some(frozen_selection(owner)),
                        state_interpretation: None,
                        // Deliberately unrelated display text: it is never implementation authority.
                        name: "display_alias_without_catalogue_entry".into(),
                        inputs: vec![crate::fixtures::root(0, 0)],
                        input_is_intermediate: intermediate,
                        types: None,
                        order,
                        resolved: Some(resolved_signature(owner)),
                    }],
                    need_finalize: finalize,
                    input_is_intermediate: intermediate,
                    topn_filters: vec![].into(),
                    streaming_preaggregation_mode: None,
                },
                output,
            ),
        ],
        literal_source(DataType::Int64),
        vec![],
    )
}

pub(crate) fn aggregate_site() -> ProgramCallSite {
    ProgramCallSite::Aggregate {
        node: ProgramNodeId::new(1),
        call: 0,
    }
}

pub(crate) fn integers(array: &ArrayRef) -> Vec<i64> {
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[repr(C, align(64))]
struct Storage([MaybeUninit<u8>; 128]);

pub(crate) fn run_aggregate(handle: &PreparedAggregateHandle, phase: AggregateKernelPhase) {
    let mut storage = Storage([MaybeUninit::uninit(); 128]);
    let mut states = [handle.initialize_in(&mut storage.0, &RUNTIME).unwrap()];
    let array: ArrayRef = Arc::new(Int64Array::from(vec![3, 999, 5]));
    let args = [EvaluatedArgument::Column(&array)];
    let rows = [0, 2];
    let selection = Selection::try_sparse(3, &rows).unwrap();
    if phase.consumes_logical_arguments() {
        let input = SelectedAggregateUpdateInput::try_new(
            handle.contract(),
            selection,
            &args,
            &[],
            &RUNTIME,
        )
        .unwrap();
        let mut frame = handle
            .prepare_update_batch(&mut states, &[0, 0], input, &RUNTIME)
            .unwrap();
        frame.run(&RUNTIME).unwrap();
        assert_eq!(frame.rows_processed(), 2);
    } else {
        let input =
            SelectedAggregateMergeInput::try_new(handle.contract(), selection, args[0], &RUNTIME)
                .unwrap();
        let mut frame = handle
            .prepare_merge_batch(&mut states, &[0, 0], input, &RUNTIME)
            .unwrap();
        frame.run(&RUNTIME).unwrap();
        assert_eq!(frame.rows_processed(), 2);
    }
    assert_eq!(
        integers(&handle.emit(&states, &[0], 1, &RUNTIME).unwrap()),
        [8]
    );
}

pub(crate) fn window_program(
    owner: &Owner,
    aggregate: bool,
    frame: Option<WindowFrame>,
    ignore_nulls: bool,
) -> Fixture {
    let output = layout(1, DataType::Int64);
    program(
        expressions().inputs(),
        vec![
            source(&output),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::Analytic {
                    input: ProgramNodeId::new(0),
                    partition_exprs: vec![],
                    order_by_exprs: vec![],
                    functions: vec![StaticWindowFunction {
                        callbacks: vec![],
                        frozen_aggregate: aggregate.then(|| frozen_selection(owner)),
                        kind: if aggregate {
                            WindowFunctionKind::Sum
                        } else {
                            WindowFunctionKind::FirstValue
                        },
                        args: vec![crate::fixtures::root(0, 0)],
                        function_order_by: vec![],
                        state_interpretation: None,
                        return_type: DataType::Int64,
                        aggregate_binding: aggregate
                            .then(|| (Arc::from("alias"), resolved_signature(owner))),
                        frame,
                        ignore_nulls,
                    }],
                    output_columns: vec![AnalyticOutputColumn::Window(0)],
                },
                output,
            ),
        ],
        literal_source(DataType::Int64),
        vec![],
    )
}

pub(crate) fn local_frame() -> WindowFrame {
    WindowFrame {
        start: None,
        end: Some(WindowBoundary::CurrentRow),
        exclusion: novarocks_scalar_types::WindowFrameExclusion::NoOthers,
        window_type: WindowType::Rows,
    }
}

pub(crate) fn window_site() -> ProgramCallSite {
    ProgramCallSite::Window {
        node: ProgramNodeId::new(1),
        call: 0,
    }
}

pub(crate) fn run_window(kernel: Arc<dyn PreparedWindowKernel>, expected: &[i64]) {
    let array: ArrayRef = Arc::new(Int64Array::from(vec![3, 4, 5]));
    let args = [EvaluatedArgument::Column(&array)];
    let contract = kernel.contract().clone();
    let full = FullPartitionWindowInput::try_new(&contract, 3, &args, &[], &RUNTIME).unwrap();
    let peers = [WindowRowRange { start: 0, end: 3 }];
    let frames = [
        WindowRowRange { start: 0, end: 1 },
        WindowRowRange { start: 0, end: 2 },
        WindowRowRange { start: 0, end: 3 },
    ];
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &RUNTIME).unwrap();
    let mut partition = WindowEvaluationPartition::begin(kernel, input, &RUNTIME).unwrap();
    let rows = [0, 2];
    let output = partition
        .evaluate(Selection::try_sparse(3, &rows).unwrap(), 2, &RUNTIME)
        .unwrap();
    assert_eq!(integers(output.values()), expected);
    partition.finish(&RUNTIME).unwrap();
}

pub(crate) fn table_program(
    param_type: DataType,
    result_type: DataType,
    param_slot: u32,
) -> Fixture {
    let input = layout(1, DataType::Int64);
    let output = layout(2, result_type.clone());
    program(
        expressions().inputs(),
        vec![
            source(&input),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::TableFunction {
                    input: ProgramNodeId::new(0),
                    function_name: "display_table_alias".into(),
                    param_slots: vec![SlotId::new(param_slot)],
                    outer_slots: vec![],
                    fn_result_slots: vec![SlotId::new(2)],
                    fn_result_required: true,
                    is_left_join: false,
                    param_types: vec![param_type],
                    ret_types: vec![result_type],
                    output_slot_sources: vec![TableFunctionOutputSlot::Result { index: 0 }],
                },
                output,
            ),
        ],
        literal_source(DataType::Int64),
        vec![],
    )
}

pub(crate) fn table_fixture() -> (Arc<Owner>, PureEngineFunctionCatalog) {
    let owner = Arc::new(Owner::new(FunctionKind::Table, &[PureKernelAbi::TableV1]));
    let catalog = seal(
        FunctionDefinition::try_new_pure_table(
            "fixture_table",
            FunctionVisibility::Public,
            owner.clone(),
        )
        .unwrap(),
        owner.manifest(),
    )
    .unwrap();
    (owner, catalog)
}

pub(crate) fn prepare_table_token(
    catalog: &PureEngineFunctionCatalog,
    call: &Call<'_>,
) -> PureCallSpecialization {
    catalog
        .prepare_frozen(
            call.input(),
            call.selected.clone(),
            &call.owner.frozen(&call.selected),
            PureCallPreparation::Table {
                arguments: call.children(),
            },
            &COMPILE,
        )
        .unwrap()
}

pub(crate) fn table_site() -> ProgramCallSite {
    ProgramCallSite::Table {
        node: ProgramNodeId::new(1),
    }
}
