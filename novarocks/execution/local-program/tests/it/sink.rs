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

mod router;

use arrow_schema::DataType;

use novarocks_expression::CompiledExprSet;
use novarocks_local_program::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Arc;

use novarocks_scalar_types::EvaluationDemand;

fn fixture_units() -> Vec<Arc<CompiledExprSet>> {
    let layout = StaticLayout::try_new(
        Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "v",
            DataType::Int64,
            false,
        )])),
        Arc::from([SlotId::new(1)]),
    )
    .unwrap();
    vec![crate::fixtures::read_unit(
        &layout,
        &[novarocks_functions::FunctionValueType::new(
            DataType::Int64,
            false,
        )],
        &[(
            novarocks_expression_types::ValueId::new(1),
            novarocks_functions::FunctionValueType::new(DataType::Int64, false),
        )],
        &[(0, EvaluationDemand::Value)],
    )]
}

#[test]
fn exact_stream_and_split_semantics_share_one_pure_arena() {
    let units = fixture_units();
    let branch = StaticStreamBranch::try_new(
        9,
        DataStreamPartitionType::HashPartitioned,
        vec![crate::fixtures::root(0, 0)],
        vec![SlotId::new(1)],
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    )
    .unwrap();
    let split = StaticSinkProgram::try_split(
        vec![branch.clone(), branch],
        vec![crate::fixtures::root(0, 0); 2],
        &units,
        true,
    )
    .unwrap();
    assert_eq!(split.split_exprs(), &[crate::fixtures::root(0, 0); 2]);
    assert_eq!(split.branches().len(), 2);
    assert!(split.fanout());
}

#[test]
fn invalid_branch_and_split_fail_before_runtime_binding() {
    let units = fixture_units();
    let duplicate = StaticStreamBranch::try_new(
        9,
        DataStreamPartitionType::Random,
        vec![],
        vec![SlotId::new(1), SlotId::new(1)],
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    );
    assert!(matches!(
        duplicate,
        Err(StaticSinkError::DuplicateOutputColumn)
    ));
    let branch = StaticStreamBranch::try_new(
        9,
        DataStreamPartitionType::HashPartitioned,
        vec![crate::fixtures::root(0, 0)],
        vec![SlotId::new(1)],
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    )
    .unwrap();
    assert!(matches!(
        StaticSinkProgram::try_split(vec![branch.clone()], vec![], &units, false),
        Err(StaticSinkError::SplitArityMismatch)
    ));
    assert!(matches!(
        StaticSinkProgram::try_multicast(vec![], None, &units),
        Err(StaticSinkError::EmptyBranches)
    ));
    assert!(matches!(
        StaticSinkProgram::try_data_stream(
            StaticStreamBranch::try_new(
                9,
                DataStreamPartitionType::HashPartitioned,
                vec![crate::fixtures::root(0, 2)],
                vec![],
                novarocks_local_program::StaticStreamContract {
                    order: novarocks_local_program::ExchangeInputOrder::Unordered,
                    role: novarocks_local_program::ProgramOutputRole::Relational,
                    delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                    routing: novarocks_local_program::StaticStreamRouting::Ordinary
                }
            )
            .unwrap(),
            &units
        ),
        Err(StaticSinkError::InvalidExpression)
    ));
}
struct Control {
    trace: std::sync::Mutex<Vec<u32>>,
    stop: Option<(usize, novarocks_scalar_types::CompileControlError)>,
}
impl Control {
    fn new(stop: Option<(usize, CompileControlError)>) -> Self {
        Self {
            trace: std::sync::Mutex::new(Vec::new()),
            stop,
        }
    }
    fn trace(&self) -> Vec<u32> {
        self.trace.lock().unwrap().clone()
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::LowerProgram);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let index = trace.len();
        trace.push(units);
        if let Some((at, cause)) = self.stop.clone()
            && at == index
        {
            return Err(cause);
        }
        Ok(())
    }
}
fn branch(expressions: Vec<ProgramRootRef>) -> StaticStreamBranch {
    StaticStreamBranch::try_new(
        9,
        DataStreamPartitionType::HashPartitioned,
        expressions,
        Vec::new(),
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    )
    .unwrap()
}
fn all_causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}
fn assert_refusal_at_each_checkpoint(sink: &StaticSinkProgram) -> Vec<u32> {
    let baseline = Control::new(None);
    sink.validate_for_compile(&fixture_units(), &baseline)
        .unwrap();
    let trace = baseline.trace();
    for at in 0..trace.len() {
        for cause in all_causes() {
            let control = Control::new(Some((at, cause.clone())));
            assert_eq!(
                sink.validate_for_compile(&fixture_units(), &control),
                Err(SinkCompileError::Control(cause))
            );
            assert_eq!(
                control.trace(),
                trace[..=at],
                "first failure must not recheck control"
            );
        }
    }
    trace
}

#[test]
fn compile_partition_reference_walk_observes_actual_quantum_and_tail() {
    let sink = StaticSinkProgram::try_data_stream(
        branch(vec![crate::fixtures::root(0, 0); 320]),
        &fixture_units(),
    )
    .unwrap();
    let trace = assert_refusal_at_each_checkpoint(&sink);
    assert_eq!(trace, [0, 256, 64]);
    sink.validate(&fixture_units()).unwrap();
}

#[test]
fn compile_branch_and_split_walks_use_one_original_control_scope() {
    let sink = StaticSinkProgram::try_split(
        vec![branch(Vec::new()); 320],
        vec![crate::fixtures::root(0, 0); 320],
        &fixture_units(),
        true,
    )
    .unwrap();
    let trace = assert_refusal_at_each_checkpoint(&sink);
    // Two branch-count checks, 320 completed branches, one arity check,
    // and 320 actual split-reference checks, without a per-branch reset.
    assert_eq!(trace, [0, 256, 256, 131]);
    assert!(sink.fanout());
    assert!(
        sink.branches()
            .iter()
            .all(|branch| branch.output_columns().is_empty())
    );
}

#[test]
fn compile_noop_and_result_keep_empty_success_and_observe_entry_finish() {
    for sink in [StaticSinkProgram::Noop, StaticSinkProgram::Result] {
        sink.validate(&fixture_units()).unwrap();
        assert_eq!(assert_refusal_at_each_checkpoint(&sink), [0, 0]);
        assert!(sink.split_exprs().is_empty());
        assert!(sink.branches().is_empty());
    }
    let sink = StaticSinkProgram::try_data_stream(branch(Vec::new()), &fixture_units()).unwrap();
    assert_eq!(assert_refusal_at_each_checkpoint(&sink), [0, 0]);
}

#[test]
fn compile_ordinary_error_tail_keeps_exact_sink_failure_and_control_cause() {
    let cases = [
        (
            StaticSinkProgram::MultiCastDataStream {
                branches: Arc::from([]),
                retained: None,
            },
            StaticSinkError::EmptyBranches,
            1,
        ),
        (
            StaticSinkProgram::SplitDataStream {
                branches: Arc::from([branch(Vec::new())]),
                split_exprs: Arc::from([]),
                fanout: false,
            },
            StaticSinkError::SplitArityMismatch,
            4,
        ),
        (
            StaticSinkProgram::DataStream {
                branch: branch(vec![crate::fixtures::root(0, 1)]),
            },
            StaticSinkError::InvalidExpression,
            1,
        ),
    ];
    for (sink, expected, units) in cases {
        assert_eq!(sink.validate(&fixture_units()), Err(expected));
        let control = Control::new(None);
        assert_eq!(
            sink.validate_for_compile(&fixture_units(), &control),
            Err(SinkCompileError::Sink(expected))
        );
        assert_eq!(control.trace(), [0, units]);
        for cause in all_causes() {
            let control = Control::new(Some((1, cause.clone())));
            assert_eq!(
                sink.validate_for_compile(&fixture_units(), &control),
                Err(SinkCompileError::Control(cause))
            );
            assert_eq!(control.trace(), [0, units]);
        }
    }
}

#[test]
fn compile_preserves_original_branch_columns_and_shared_arena_contract() {
    let source = fixture_units();
    let branch = StaticStreamBranch::try_new(
        7,
        DataStreamPartitionType::HashPartitioned,
        vec![crate::fixtures::root(0, 0)],
        vec![SlotId::new(9), SlotId::new(3)],
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    )
    .unwrap();
    let sink = StaticSinkProgram::try_multicast(
        vec![
            multicast_branch(branch.clone(), 1),
            multicast_branch(branch, 2),
        ],
        None,
        &source,
    )
    .unwrap();
    sink.validate_for_compile(&fixture_units(), &Control::new(None))
        .unwrap();
    sink.validate(&fixture_units()).unwrap();
    assert!(
        sink.branches()
            .iter()
            .flat_map(|branch| branch.partition_exprs())
            .all(|reference| reference.unit == novarocks_local_program::ProgramUnitId::new(0))
    );
    assert_eq!(source.len(), 1);
    assert_eq!(
        sink.branches()[0].output_columns(),
        [SlotId::new(9), SlotId::new(3)]
    );
    let max = StaticSinkProgram::MultiCastDataStream {
        branches: (1..=MAX_STATIC_SINK_BRANCHES)
            .map(|edge| multicast_branch(branch_empty(), edge as u32))
            .collect(),
        retained: None,
    };
    max.validate_for_compile(&source, &Control::new(None))
        .unwrap();
    let over = StaticSinkProgram::MultiCastDataStream {
        branches: vec![branch_empty(); MAX_STATIC_SINK_BRANCHES + 1].into(),
        retained: None,
    };
    assert_eq!(
        over.validate(&source),
        Err(StaticSinkError::TooManyBranches)
    );
    assert_eq!(
        over.validate_for_compile(&source, &Control::new(None)),
        Err(SinkCompileError::Sink(StaticSinkError::TooManyBranches))
    );
}
fn multicast_branch(branch: StaticStreamBranch, edge: u32) -> StaticStreamBranch {
    branch.with_multicast(
        ExchangeEdgeId::new(edge).unwrap(),
        StaticMulticastInput::Coupled,
    )
}

fn branch_empty() -> StaticStreamBranch {
    branch(Vec::new())
}

#[test]
fn compile_error_sources_retain_typed_original_owners() {
    use std::error::Error;
    let sink = SinkCompileError::Sink(StaticSinkError::InvalidExpression);
    assert_eq!(
        sink.source().unwrap().downcast_ref::<StaticSinkError>(),
        Some(&StaticSinkError::InvalidExpression)
    );
    let control = SinkCompileError::Control(CompileControlError::DeadlineExceeded);
    assert_eq!(
        control
            .source()
            .unwrap()
            .downcast_ref::<CompileControlError>(),
        Some(&CompileControlError::DeadlineExceeded)
    );
}

fn stream(key_type: DataType, conditional: bool) -> Result<StaticSinkProgram, StaticSinkError> {
    use novarocks_expression_types::ValueId;
    use novarocks_scalar_types::{EvaluationDemand, FunctionValueType};
    let mut fields = vec![arrow_schema::Field::new("key", key_type.clone(), false)];
    let mut values = vec![(ValueId::new(1), FunctionValueType::new(key_type, false))];
    let mut roots = vec![(0, EvaluationDemand::Value)];
    let routing = if conditional {
        fields.push(arrow_schema::Field::new(
            "applies",
            DataType::Boolean,
            false,
        ));
        values.push((
            ValueId::new(2),
            FunctionValueType::new(DataType::Boolean, false),
        ));
        roots.push((1, EvaluationDemand::TruthOnly));
        StaticStreamRouting::ConditionalKeyV1 {
            applies: crate::fixtures::root(0, 1),
        }
    } else {
        StaticStreamRouting::HierarchicalHashV1
    };
    let layout = StaticLayout::try_new(
        Arc::new(arrow_schema::Schema::new(fields)),
        (1..=values.len()).map(|i| SlotId::new(i as u32)).collect(),
    )
    .unwrap();
    let ordinal_types: Vec<_> = values.iter().map(|(_, ty)| ty.clone()).collect();
    let units = vec![crate::fixtures::read_unit(
        &layout,
        &ordinal_types,
        &values,
        &roots,
    )];
    let branch = StaticStreamBranch::try_new(
        1,
        DataStreamPartitionType::HashPartitioned,
        vec![crate::fixtures::root(0, 0)],
        vec![SlotId::new(1)],
        StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing,
        },
    )
    .unwrap();
    StaticSinkProgram::try_data_stream(branch, &units)
}

#[test]
fn hierarchical_and_conditional_sender_refuse_keys_outside_their_signed_algorithm_domain() {
    for conditional in [false, true] {
        stream(DataType::Int64, conditional)
            .expect("a canonical key is valid before fault injection");
        {
            assert!(
                matches!(
                    stream(DataType::UInt64, conditional),
                    Err(StaticSinkError::InvalidExpression)
                ),
                "a same-shaped expression is insufficient evidence of supported key semantics"
            );
        }
    }
}
