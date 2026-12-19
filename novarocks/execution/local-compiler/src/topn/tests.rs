// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Exercise invalid phase, partition and component mappings that cannot be packaged.

use crate::fixtures::rng_subset as functions;
use crate::testkit::fragment::*;
use crate::testkit::ordering::*;
use crate::testkit::values::{checked_pool, compile_options, connectors};
use crate::topn::lower_topn;
use crate::{FragmentCompileError, compile_fragment};

use novarocks_local_program::{ProgramNodeId, ProgramNodeKind};
use novarocks_physical_plan::{FragmentPackage, NodeId, NodeKind, TopNPhase, TopNSequenceId};
use novarocks_scalar_types::{CompileControlError, PureCompileControl, ValueLogicalType};
use std::collections::BTreeMap;
use std::sync::Arc;

fn compile(
    package: Arc<FragmentPackage>,
    control: &dyn PureCompileControl,
) -> Result<novarocks_local_program::LocalProgram, FragmentCompileError> {
    compile_fragment(
        connectors(package),
        &functions(),
        compile_options(),
        control,
    )
}
fn component(
    package: &FragmentPackage,
    control: &dyn PureCompileControl,
    missing: bool,
) -> Result<(ProgramNodeKind, novarocks_local_program::StaticLayout), FragmentCompileError> {
    let program = compile(Arc::new(package.clone()), &Control::good()).unwrap();
    let layout = program.graph().nodes()[0].output_layout();
    let physical = &package.fragment().nodes()[&NodeId::new(0)];
    let NodeKind::TopN { order_by, .. } = &physical.kind else {
        panic!("TopN")
    };
    let ProgramNodeKind::Sort {
        order_by: local, ..
    } = program.graph().nodes()[1].kind()
    else {
        panic!("compiled TopN")
    };
    let mut ids = order_by
        .iter()
        .zip(local)
        .map(|(source, local)| (source.expr, local.expr))
        .collect::<BTreeMap<_, _>>();
    if missing {
        ids.clear();
    }
    lower_topn(
        &package.fragment().nodes()[&NodeId::new(0)],
        ProgramNodeId::new(0),
        layout,
        &ids,
        control,
    )
}
#[test]
fn topn_actual_public_and_shared_key_component_preserve_all_small_control_prefixes_and_ordinary_tail()
 {
    let package = package(&integer_pool(), 2, false, 2, 1);
    for missing in [false, true] {
        let baseline = Control::good();
        let result = component(&package, &baseline, missing);
        assert_eq!(result.is_ok(), !missing);
        let trace = baseline.trace();
        assert!(trace.last().is_some_and(|(_, units)| *units > 0));
        for at in 1..=trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Control::refusing(at, cause.clone());
                assert!(is_control(
                    &component(&package, &control, missing).unwrap_err(),
                    cause
                ));
                assert_eq!(control.trace(), trace[..at]);
            }
        }
    }
    let baseline = Control::good();
    compile(package.clone(), &baseline).unwrap();
    let trace = baseline.trace();
    for at in 1..=trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control::refusing(at, cause.clone());
            assert!(is_control(
                &compile(package.clone(), &control).unwrap_err(),
                cause
            ));
            assert_eq!(control.trace(), trace[..at]);
        }
    }
}

#[test]
fn topn_owner_refuses_a_partial_offset_and_a_grouped_state_reduction() {
    let package = package(&integer_pool(), 1, false, 2, 1);
    let program = compile(package.clone(), &Control::good()).unwrap();
    let layout = program.graph().nodes()[0].output_layout();
    let original = &package.fragment().nodes()[&NodeId::new(0)];
    let NodeKind::TopN { order_by, .. } = &original.kind else {
        panic!("actual ordinary TopN")
    };
    let ProgramNodeKind::Sort {
        order_by: local, ..
    } = program.graph().nodes()[1].kind()
    else {
        panic!("Sort")
    };
    let ids = order_by
        .iter()
        .zip(local)
        .map(|(source, local)| (source.expr, local.expr))
        .collect::<BTreeMap<_, _>>();
    let sequence = TopNSequenceId::new(3);
    // A partial offset would drop rows the final window needs.
    let mut node = original.clone();
    let NodeKind::TopN { phase, offset, .. } = &mut node.kind else {
        unreachable!()
    };
    *phase = TopNPhase::Partial { sequence };
    *offset = 1;
    assert!(matches!(
        lower_topn(&node, ProgramNodeId::new(0), layout, &ids, &Control::good()),
        Err(FragmentCompileError::Invalid(
            "partial TopN carries an offset before global completion"
        ))
    ));
    // GroupedStates has a separate lowering owner; it cannot enter row-count lowering.
    for phase in [TopNPhase::Partial { sequence }, TopNPhase::Single] {
        let mut node = original.clone();
        let NodeKind::TopN {
            phase: actual,
            offset,
            reduction,
            ..
        } = &mut node.kind
        else {
            unreachable!()
        };
        *actual = phase;
        *offset = 0;
        *reduction = novarocks_physical_plan::TopNReduction::GroupedStates {
            group_by: Box::default(),
            calls: Box::default(),
            comparator: novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
        };
        assert!(matches!(
            lower_topn(&node, ProgramNodeId::new(0), layout, &ids, &Control::good()),
            Err(FragmentCompileError::Invalid(
                "row-count TopN physical kind differs"
            ))
        ));
    }
}

#[test]
fn grouped_topn_refuses_invalid_phase_offset_and_empty_keys_before_construction() {
    let package = package(&integer_pool(), 1, false, 2, 0);
    let original = &package.fragment().nodes()[&NodeId::new(0)];
    let NodeKind::TopN { order_by, .. } = &original.kind else {
        panic!("TopN")
    };
    let expr = order_by[0].expr;
    let Some(value) = package
        .fragment()
        .root_expression(NodeId::new(0), expr)
        .unwrap()
        .kind
        .input_value()
    else {
        panic!("direct key")
    };
    let sequence = TopNSequenceId::new(3);
    for (phase, offset, empty) in [
        (TopNPhase::Single, 0, false),
        (TopNPhase::Partial { sequence }, 1, false),
        (TopNPhase::Partial { sequence }, 0, true),
    ] {
        let mut node = original.clone();
        let NodeKind::TopN {
            phase: actual,
            offset: actual_offset,
            reduction,
            ..
        } = &mut node.kind
        else {
            unreachable!()
        };
        *actual = phase;
        *actual_offset = offset;
        *reduction = novarocks_physical_plan::TopNReduction::GroupedStates {
            group_by: if empty {
                Box::default()
            } else {
                Box::from([(expr, value)])
            },
            calls: Box::default(),
            comparator: novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
        };
        assert!(matches!(
            crate::topn::admit_grouped_topn_shape(&node),
            Err(FragmentCompileError::Invalid(
                "GroupedTopN requires complete keys and a partial zero-offset input"
            ))
        ));
        let mut request = |_| -> Result<(), std::convert::Infallible> {
            panic!("reject the invalid contract before constructing values")
        };
        let mut opaque = |_| -> Result<(), std::convert::Infallible> {
            panic!("reject the invalid contract before constructing values")
        };
        let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut opaque,
        );
        let error = crate::topn::lower_grouped_topn_with_creation(
            &package,
            &node,
            ProgramNodeId::new(0),
            &BTreeMap::new(),
            &[],
            &Control::good(),
            &mut creation,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            crate::FragmentCreationError::Compile(FragmentCompileError::Invalid(
                "GroupedTopN requires complete keys and a partial zero-offset input"
            ))
        ));
    }
}

#[test]
fn grouped_topn_rejects_a_key_outside_the_partition_domain() {
    let pool = checked_pool(
        Arc::new(
            arrow_array::FixedSizeBinaryArray::try_from_iter(
                [b"12345678", b"abcdefgh", b"87654321"].into_iter(),
            )
            .unwrap(),
        ),
        false,
        ValueLogicalType::Physical,
    );
    // The original package is a valid row-count TopN. Only the private
    // grouped lowering author receives this standalone contract input.
    let package = package(&pool, 1, false, 2, 0);
    let mut node = package.fragment().nodes()[&NodeId::new(0)].clone();
    let NodeKind::TopN {
        phase,
        reduction,
        order_by,
        ..
    } = &mut node.kind
    else {
        unreachable!()
    };
    let expr = order_by[0].expr;
    let definition = package
        .fragment()
        .root_expression(NodeId::new(0), expr)
        .unwrap();
    let Some(value) = definition.kind.input_value() else {
        unreachable!()
    };
    let comparator = novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1;
    assert!(
        !novarocks_scalar_types::PartitionHashAlgorithm::ExchangeV1
            .supports_partition_value_type(&definition.ty)
    );
    assert!(!novarocks_physical_plan::grouped_state_topn_key_supported(
        comparator,
        &definition.ty
    ));
    *phase = TopNPhase::Partial {
        sequence: TopNSequenceId::new(3),
    };
    *reduction = novarocks_physical_plan::TopNReduction::GroupedStates {
        group_by: Box::from([(expr, value)]),
        calls: Box::default(),
        comparator,
    };
    let mut request =
        |_| -> Result<(), std::convert::Infallible> { panic!("reject before value construction") };
    let mut opaque =
        |_| -> Result<(), std::convert::Infallible> { panic!("reject before value construction") };
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let error = crate::topn::lower_grouped_topn_with_creation(
        &package,
        &node,
        ProgramNodeId::new(0),
        &BTreeMap::new(),
        &[novarocks_local_program::SlotId(0)],
        &Control::good(),
        &mut creation,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        crate::FragmentCreationError::Compile(FragmentCompileError::Invalid(
            "GroupedTopN key is not an exact supported direct value"
        ))
    ));
}
