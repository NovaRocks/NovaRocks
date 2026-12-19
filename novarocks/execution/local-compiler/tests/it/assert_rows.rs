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

use crate::units::{compiled_root, input_ordinal};
use arrow_schema::DataType;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression::StaticExprKind;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_compiler::testkit::assert_rows::*;
use novarocks_local_compiler::testkit::trace::Trace;
use novarocks_local_compiler::{
    FragmentCompileError, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    AssertRowsMode, LocalOperatorId, LocalOperatorOrigin, ProgramChannelLayoutRole,
    ProgramChannelSite, ProgramNodeId, ProgramNodeKind, RowAssertion, StaticSinkProgram,
};
use novarocks_physical_plan::RowCountAssertion;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::num::NonZeroUsize;
use std::sync::Arc;

fn functions() -> PureEngineFunctionCatalog {
    crate::fragment_fixture::rng_subset()
}
#[test]
fn assert_rows_complete_global_keeps_all_six_comparisons_zero_and_max_mandatory_fields() {
    let functions = functions();
    for (physical, expected) in [
        (RowCountAssertion::Eq, RowAssertion::Eq),
        (RowCountAssertion::Ne, RowAssertion::Ne),
        (RowCountAssertion::Lt, RowAssertion::Lt),
        (RowCountAssertion::Le, RowAssertion::Le),
        (RowCountAssertion::Gt, RowAssertion::Gt),
        (RowCountAssertion::Ge, RowAssertion::Ge),
    ] {
        for desired in [0, 1, u64::MAX] {
            let source = fixture(Shape::Global(physical, desired), false).unwrap();
            let result = compile(&source, &functions, &Control);
            if let Ok(desired) = usize::try_from(desired) {
                let program = result.unwrap();
                let node = &program.graph().nodes()[3];
                let ProgramNodeKind::AssertNumRows {
                    input,
                    mode:
                        AssertRowsMode::Global {
                            desired_num_rows,
                            assertion,
                            subquery_string,
                        },
                } = node.kind()
                else {
                    panic!("actual Global assertion");
                };
                assert_eq!(*input, ProgramNodeId::new(2));
                assert_eq!(*desired_num_rows, Some(desired));
                assert_eq!(*assertion, expected);
                assert_eq!(subquery_string.as_deref(), Some("actual scalar query\0λ"));
            } else {
                assert!(matches!(
                    result,
                    Err(FragmentCompileError::Invalid(
                        "assertion row count exceeds host range"
                    ))
                ));
            }
        }
    }
}

#[test]
fn assert_rows_complete_keyed_preserves_order_duplicate_occurrences_full_source_and_provenance() {
    let source = fixture(Shape::Keyed(4), false).unwrap();
    let program = compile(&source, &functions(), &Control).unwrap();
    let graph = program.graph();
    let child = &graph.nodes()[2];
    let node = &graph.nodes()[3];
    let ProgramNodeKind::AssertNumRows {
        input,
        mode:
            AssertRowsMode::PerKeyAtMostOne {
                declared_violation: None,
                applicability: novarocks_local_program::ProgramAssertionApplicability::AllRows,
                key_slots,
                key_labels,
                message_prefix,
            },
    } = node.kind()
    else {
        panic!("actual keyed assertion");
    };
    assert_eq!(*input, ProgramNodeId::new(2));
    let slots = child.output_layout().slots();
    assert_ne!(slots[0], slots[1]);
    assert_eq!(key_slots, &vec![slots[2], slots[0], slots[3], slots[0]]);
    assert_eq!(
        key_labels.iter().map(AsRef::as_ref).collect::<Vec<&str>>(),
        vec!["label_0_λ\0", "label_1_λ\0", "label_2_λ\0", "label_3_λ\0"]
    );
    assert_eq!(message_prefix.as_ref(), "actual duplicate key: λ\0");
    assert_eq!(node.output_layout().slots(), slots);
    assert!(Arc::ptr_eq(
        node.output_layout().schema(),
        child.output_layout().schema()
    ));
    let DataType::List(field) = node.output_layout().schema().field(2).data_type() else {
        panic!("original nested source");
    };
    assert_eq!(field.name(), "item");
    assert!(field.metadata().is_empty());
    let source_pool = &source.package.constants().entries()[&source.selected.pool];
    let DataType::List(source_field) = source_pool.field_ref().data_type() else {
        panic!("original source List");
    };
    assert_eq!(source_field.name(), "original-child");
    assert_eq!(source_field.metadata().get("source-key").unwrap(), "kept-λ");
    assert!(field.is_nullable());
    for ordinal in 0..4 {
        let site = ProgramChannelSite::Layout {
            node: ProgramNodeId::new(3),
            role: ProgramChannelLayoutRole::NodeOutput,
            ordinal,
        };
        let original = source.package.fragment().nodes()[&source.assertion]
            .output
            .columns[ordinal as usize];
        assert!(
            program
                .channels()
                .channel_type(site)
                .unwrap()
                .exactly_equals_observed::<FragmentCompileError>(
                    &source.package.fragment().values()[&original].ty,
                    || Control
                        .checkpoint(CompilePhase::Validate, 0)
                        .map_err(Into::into)
                )
                .unwrap()
        );
    }
    let value = program
        .units()
        .iter()
        .flat_map(|unit| unit.definitions().nodes())
        .find_map(|node| match node.kind() {
            StaticExprKind::Constant(value) if value.ordinal() == 1 => Some(value),
            _ => None,
        })
        .unwrap();
    assert!(Arc::ptr_eq(
        value.pool().field_ref(),
        source.package.constants().entries()[&source.selected.pool].field_ref()
    ));
    assert_eq!(value.ordinal(), 1);
    assert_eq!(graph.root(), ProgramNodeId::new(3));
    assert_eq!(node.physical_sources()[0].get(), 901);
    assert_eq!(graph.nodes()[0].physical_sources()[0].get(), u32::MAX);
    let provenance = program.provenance().get(LocalOperatorId::new(3)).unwrap();
    assert!(matches!(provenance.origin, LocalOperatorOrigin::Direct));
    assert_eq!(provenance.cost_owner, LocalOperatorId::new(3));
    assert_eq!(graph.profile().pipeline_dop().get(), 1);
    assert!(matches!(graph.sink(), Some(StaticSinkProgram::Result)));
    let [novarocks_local_program::BindingRequirement::ResultSink { layout }] =
        graph.requirements().entries()
    else {
        panic!("exact result requirement without a runtime input capability");
    };
    assert_eq!(layout.slots(), slots);
    assert!(Arc::ptr_eq(layout.schema(), node.output_layout().schema()));
    for ordinal in 0..4 {
        assert_eq!(
            node.output_layout().schema().field(ordinal).name(),
            &format!("selected_{ordinal}")
        );
    }
}

#[test]
fn assert_rows_downstream_value_uses_original_passthrough_occurrence_and_keeps_slots() {
    let source = fixture(Shape::Keyed(4), true).unwrap();
    let program = compile(&source, &functions(), &Control).unwrap();
    let graph = program.graph();
    let child = &graph.nodes()[2];
    let assertion = &graph.nodes()[3];
    let ProgramNodeKind::Project { exprs, .. } = graph.nodes()[4].kind() else {
        panic!("actual downstream Project");
    };
    assert_eq!(
        assertion.output_layout().slots(),
        child.output_layout().slots()
    );
    for (expression, ordinal) in exprs.iter().zip([0, 3]) {
        assert_eq!(input_ordinal(&program, *expression), ordinal as u32);
        let (unit, root) = compiled_root(&program, *expression);
        assert!(Arc::ptr_eq(
            unit.scope(root.scope).unwrap().schema(),
            assertion.output_layout().schema()
        ));
    }
}

#[test]
fn assert_rows_complete_compiler_preserves_every_small_control_prefix_and_ordinary_tail() {
    let source = fixture(Shape::Keyed(4), false).unwrap();
    let functions = functions();
    for invalid_dop in [false, true] {
        let invoke = |control: &dyn PureCompileControl| {
            if invalid_dop {
                let connectors =
                    PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control)
                        .unwrap();
                let checked =
                    validate_fragment_connectors(source.package.clone(), &connectors, &Control)
                        .unwrap();
                let mut options = novarocks_local_compiler::testkit::options();
                options.pipeline_dop = NonZeroUsize::new(2).unwrap();
                compile_fragment(checked, &functions, options, control)
            } else {
                compile(&source, &functions, control)
            }
        };
        let trace = Trace::new(None, CompileControlError::Cancelled);
        let result = invoke(&trace);
        assert_eq!(result.is_err(), invalid_dop);
        let expected = trace.events.into_inner().unwrap();
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for at in 0..expected.len() {
                let control = Trace::new(Some(at), cause.clone());
                assert!(
                    matches!(invoke(&control), Err(FragmentCompileError::Control(actual)) if actual == cause)
                );
                assert_eq!(*control.events.lock().unwrap(), expected[..=at]);
            }
        }
    }
}

#[test]
fn assert_rows_wide_real_keys_and_multibyte_label_copy_cross_quantum_without_replay() {
    let source = fixture(Shape::Keyed(320), false).unwrap();
    let functions = functions();
    let trace = Trace::new(None, CompileControlError::Cancelled);
    let program = compile(&source, &functions, &trace).unwrap();
    let graph = program.graph();
    let ProgramNodeKind::AssertNumRows {
        mode:
            AssertRowsMode::PerKeyAtMostOne {
                key_slots,
                key_labels,
                ..
            },
        ..
    } = graph.nodes()[3].kind()
    else {
        panic!("keyed");
    };
    let slots = graph.nodes()[2].output_layout().slots();
    assert_eq!(key_slots.len(), 320);
    for index in [0, 1, 255, 256, 319] {
        assert_eq!(
            key_slots[index],
            [slots[2], slots[0], slots[3], slots[0]][index % 4]
        );
        let expected_label = if index == 0 {
            format!("{}λ\0end", "a".repeat(255))
        } else {
            format!("label_{index}_λ\0")
        };
        assert_eq!(key_labels[index].as_ref(), expected_label);
    }
    let expected = trace.events.into_inner().unwrap();
    let quantum = expected
        .iter()
        .position(|(_, units)| *units == 256)
        .expect("real keys cross quantum");
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in [0, quantum, expected.len() - 1] {
            let control = Trace::new(Some(at), cause.clone());
            assert!(
                matches!(compile(&source, &functions, &control), Err(FragmentCompileError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.events.lock().unwrap(), expected[..=at]);
        }
    }
}

#[test]
fn conditional_assertion_keeps_the_exact_nullable_child_mask_at_parallel_width() {
    let source = fixture(Shape::Conditional, false).unwrap();
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let checked =
        validate_fragment_connectors(source.package.clone(), &connectors, &Control).unwrap();
    let mut selected = novarocks_local_compiler::testkit::options();
    selected.pipeline_dop = NonZeroUsize::new(4).unwrap();
    let program = compile_fragment(checked, &functions(), selected, &Control)
        .expect("keyed assertion admits the exact parallel mask");
    assert_eq!(program.graph().profile().pipeline_dop().get(), 4);
    let assertion = &program.graph().nodes()[program.graph().root().index()];
    let ProgramNodeKind::AssertNumRows {
        input,
        mode:
            AssertRowsMode::PerKeyAtMostOne {
                applicability,
                key_slots,
                ..
            },
    } = assertion.kind()
    else {
        panic!("keyed assertion")
    };
    let child = program.graph().nodes()[input.index()].output_layout();
    assert_eq!(
        *applicability,
        novarocks_local_program::ProgramAssertionApplicability::WhenTrue(child.slots()[3])
    );
    assert_eq!(child.schema().field(3).data_type(), &DataType::Boolean);
    assert!(child.schema().field(3).is_nullable());
    assert_eq!(
        key_slots,
        &vec![
            child.slots()[2],
            child.slots()[0],
            child.slots()[3],
            child.slots()[0]
        ]
    );
    for shape in [Shape::ForeignMask, Shape::WrongMaskType] {
        assert!(
            fixture(shape, false).is_err(),
            "same-shaped foreign or non-Boolean masks never become a local program"
        );
    }
}
