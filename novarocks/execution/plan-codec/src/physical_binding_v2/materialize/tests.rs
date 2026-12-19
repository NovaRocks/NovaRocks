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

use super::*;
use crate::physical_binding_v2::testkit::{
    CAUSES,
    materialize::{Control, SOURCE, limits},
};
use arrow::datatypes::DataType;
use std::alloc::Layout;

#[test]
fn composition_requests_admit_temporary_layout_work_without_inventing_retained_backing() {
    let mut model = Model::for_composition(2, 0, 1000, 1000);
    model.request::<u32>(4, 2).unwrap();
    model
        .request_layouts(Layout::array::<u64>(3).unwrap(), 1)
        .unwrap();
    model
        .request_layouts(Layout::from_size_align(64, 8).unwrap(), 3)
        .unwrap();
    model.add_work(17).unwrap();
    model.check(limits()).unwrap();
    // Independent request invoice: two 16-byte buffers, a temporary 24-byte
    // buffer and three actual 64-byte layouts. Only one final 16-byte buffer
    // is a necessary retained floor; private tree maxima are not measurements.
    assert_eq!(model.facts.allocation_requests_upper_bound, 6);
    assert_eq!(model.facts.request_bytes_upper_bound, 248);
    assert_eq!(
        model.facts.coexisting_source_and_request_bytes_upper_bound,
        1248
    );
    assert_eq!(model.retained, 16);
    assert_eq!(model.facts.cumulative_work_upper_bound, 1207);
    let exact = BindingProjectionLimits {
        max_definitions: 2,
        max_type_references: 0,
        max_request_bytes: 248,
        max_allocation_requests: 6,
        max_coexisting_source_and_request_bytes: 1248,
        max_work: 1207,
    };
    model.check(exact).unwrap();
    for cause in CAUSES {
        let c = Control::default();
        c.arm(Some((1, cause)));
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        for _ in 0..255 {
            work.step().unwrap();
        }
        let small = BindingProjectionLimits {
            max_work: 1206,
            ..exact
        };
        assert!(matches!(
            finish::<()>(work, model.check(small)),
            Err(Error::Control(CompileControlError::ResourceExhausted))
        ));
        assert_eq!(c.trace(), [0]);
    }
    // Delegated work remains cumulative across later checks, rather than
    // being overwritten by the original model's recomputed own-work invoice.
    model.add_work(1).unwrap();
    assert!(matches!(
        model.check(exact),
        Err(Error::Control(CompileControlError::ResourceExhausted))
    ));
    assert_eq!(model.retained, 16);
}

#[test]
fn composition_empty_and_overflow_requests_preserve_typed_refusal() {
    let mut model = Model::for_composition(0, 0, 1000, 1000);
    model
        .request_layouts(Layout::array::<u8>(0).unwrap(), 2)
        .unwrap();
    model
        .request_layouts(Layout::array::<()>(usize::MAX).unwrap(), 2)
        .unwrap();
    model
        .request_layouts(Layout::new::<()>(), usize::MAX)
        .unwrap();
    model.check(limits()).unwrap();
    assert_eq!(model.facts.allocation_requests_upper_bound, 0);
    assert_eq!(model.facts.request_bytes_upper_bound, 0);
    assert_eq!(model.retained, 0);
    assert!(matches!(
        model.request_layouts(Layout::new::<u64>(), usize::MAX),
        Err(Error::Control(CompileControlError::ResourceExhausted))
    ));
    model.add_work(usize::MAX).unwrap();
    assert!(matches!(
        model.add_work(1),
        Err(Error::Control(CompileControlError::ResourceExhausted))
    ));
}

fn node_limits() -> resources::NodeProjectionLimits {
    resources::NodeProjectionLimits {
        max_input_nodes: usize::MAX,
        max_value_references: usize::MAX,
        max_list_items: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_allocation_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
        properties: crate::physical_properties_v2::PhysicalPropertyProjectionLimits {
            max_value_references: usize::MAX,
            max_allocation_requests: usize::MAX,
            max_allocation_request_bytes: usize::MAX,
            max_coexisting_source_and_request_bytes: usize::MAX,
            max_work: usize::MAX,
        },
    }
}
fn composed_model() -> Model<'static> {
    let mut model = Model::for_composition(1, 0, SOURCE, 0);
    model.items = 3;
    model.request::<u64>(2, 2).unwrap();
    model
}
#[test]
fn containing_node_all_known_axes_are_checked_without_late_observation() {
    let base = resources::Model {
        inputs: 1,
        refs: 1,
        items: 2,
        requests: 1,
        requested: 8,
        delegated_work: 7,
    };
    let mut model = composed_model();
    model
        .compose_in_node(base, 1, node_limits(), limits())
        .unwrap();
    let control = Control::default();
    control.arm(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let pure = model
        .node_numerical_facts(model.facts.cumulative_work_upper_bound)
        .unwrap();
    assert_eq!(control.trace(), [0]);
    let facts = model
        .node_facts(model.facts.cumulative_work_upper_bound, &mut work)
        .unwrap();
    assert_eq!(pure, facts);
    assert_eq!(facts.input_node_count, 1);
    assert_eq!(facts.value_reference_count, 1);
    assert_eq!(facts.list_item_count, 5);
    assert_eq!(facts.allocation_requests_upper_bound, 3);
    assert_eq!(facts.allocation_request_bytes_upper_bound, 40);
    assert_eq!(
        facts.coexisting_source_and_request_bytes_upper_bound,
        SOURCE + 40
    );
    // Independent hand sum: original Node own work + original child coarse work.
    assert_eq!(
        facts.cumulative_work_upper_bound,
        256 + 32 * 6 + 34 + 4 * 40 + 7 + 128 + 32 * 4 + 4 * 32 + 2
    );
    let mut exact = node_limits();
    exact.max_input_nodes = facts.input_node_count;
    exact.max_value_references = facts.value_reference_count;
    exact.max_list_items = facts.list_item_count;
    exact.max_allocation_requests = facts.allocation_requests_upper_bound;
    exact.max_allocation_request_bytes = facts.allocation_request_bytes_upper_bound;
    exact.max_coexisting_source_and_request_bytes =
        facts.coexisting_source_and_request_bytes_upper_bound;
    exact.max_work = facts.cumulative_work_upper_bound;
    composed_model()
        .compose_in_node(base, 1, exact, limits())
        .unwrap();
    for axis in 0..7 {
        let mut l = exact;
        let maximum = match axis {
            0 => &mut l.max_input_nodes,
            1 => &mut l.max_value_references,
            2 => &mut l.max_list_items,
            3 => &mut l.max_allocation_requests,
            4 => &mut l.max_allocation_request_bytes,
            5 => &mut l.max_coexisting_source_and_request_bytes,
            6 => &mut l.max_work,
            _ => unreachable!(),
        };
        *maximum -= 1;
        for cause in CAUSES {
            control.arm(Some((1, cause)));
            let mut pending = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            for _ in 0..255 {
                pending.step().unwrap();
            }
            assert!(matches!(
                composed_model().compose_in_node(base, 1, l, limits()),
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(control.trace(), [0]);
        }
    }
    let peak = model.node_work_peak();
    let mut updated = base;
    updated.delegated_work += 17;
    model
        .compose_in_node(updated, 1, node_limits(), limits())
        .unwrap();
    assert!(model.node_work_peak() >= peak);
    control.arm(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    assert_eq!(
        model
            .node_facts(peak, &mut work)
            .unwrap()
            .cumulative_work_upper_bound,
        facts.cumulative_work_upper_bound + 17
    );
}
#[test]
fn real_signature_collections_cannot_bypass_tighter_containing_node_items() {
    let ty = FunctionValueType::new(DataType::Int64, false);
    for lambda in [false, true] {
        let args = if lambda {
            vec![FunctionArgumentType::Lambda {
                parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    vec![ty.clone(); 320].into_boxed_slice(),
                ),
                result_type: ty.clone(),
            }]
        } else {
            vec![FunctionArgumentType::Value(ty.clone()); 320]
        };
        let signature = BoundFunction::from_exact_signature(
            FunctionId::try_new("test/f").unwrap(),
            FunctionOverloadId::try_new("test/o").unwrap(),
            FunctionKind::Scalar,
            novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(args.into_boxed_slice()),
            ty.clone(),
        );
        let mut l = node_limits();
        l.max_list_items = if lambda { 320 } else { 319 };
        let mut child_limits = limits();
        child_limits.max_work = usize::MAX;
        for cause in CAUSES {
            let control = Control::default();
            control.arm(Some((1, cause)));
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            let mut model = Model::for_composition(1, 0, SOURCE, 0);
            model
                .compose_in_node(resources::Model::default(), 0, l, child_limits)
                .unwrap();
            assert!(matches!(
                crate::physical_binding_v2::preflight_scalar_signature_copy_counts(
                    &signature,
                    &mut model,
                    child_limits,
                    &mut work
                ),
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(control.trace(), [0]);
        }
    }
}
#[test]
fn known_clone_work_limit_precedes_post_delegate_control() {
    let source = FunctionValueType::new(DataType::Utf8, true);
    for parent in [false, true] {
        for cause in CAUSES {
            let control = Control::default();
            control.arm(Some((1, cause)));
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            for _ in 0..255 {
                work.step().unwrap();
            }
            let mut model = Model::for_composition(1, 0, SOURCE, 0);
            model.facts.type_reference_count = 1;
            let mut child = limits();
            let mut node = node_limits();
            // The shared clone needs no allocation, but its two handle work
            // units remain in the original child's and containing node's caps.
            if parent {
                node.max_work = 0;
            } else {
                child.max_work = 0;
            }
            let result = model
                .compose_in_node(resources::Model::default(), 0, node, child)
                .and_then(|_| model.count_owned_type_clone(&source, child, &mut work));
            assert!(matches!(
                result,
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(control.trace(), [0]);
        }
    }
}

#[test]
fn containing_node_updates_keep_original_envelope_and_monotone_base() {
    let base = resources::Model {
        inputs: 1,
        refs: 1,
        items: 2,
        requests: 1,
        requested: 8,
        delegated_work: 7,
    };
    let mut original_limits = node_limits();
    original_limits.max_input_nodes = 16;
    let mut model = composed_model();
    model
        .compose_in_node(base, 1, original_limits, limits())
        .unwrap();
    let peak = model.node_work_peak();
    for axis in 0..6 {
        let mut smaller = base;
        *match axis {
            0 => &mut smaller.inputs,
            1 => &mut smaller.refs,
            2 => &mut smaller.items,
            3 => &mut smaller.requests,
            4 => &mut smaller.requested,
            5 => &mut smaller.delegated_work,
            _ => unreachable!(),
        } -= 1;
        assert!(matches!(
            model.compose_in_node(smaller, 1, original_limits, limits()),
            Err(Error::InvalidShape(_))
        ));
        assert_eq!(model.node_work_peak(), peak);
    }
    assert!(matches!(
        model.compose_in_node(base, 2, original_limits, limits()),
        Err(Error::InvalidShape(_))
    ));
    let mut changed = original_limits;
    changed.max_input_nodes = 15;
    assert!(matches!(
        model.compose_in_node(base, 1, changed, limits()),
        Err(Error::InvalidShape(_))
    ));
    changed = original_limits;
    changed.properties.max_work -= 1;
    assert!(matches!(
        model.compose_in_node(base, 1, changed, limits()),
        Err(Error::InvalidShape(_))
    ));
    let mut grown = base;
    grown.delegated_work += 1;
    model
        .compose_in_node(grown, 1, original_limits, limits())
        .unwrap();
    assert_eq!(model.node_work_peak(), peak);
}

#[test]
fn admitted_clone_uses_original_requests_and_callbacks_without_double_charge() {
    let source = FunctionValueType::new(
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
        true,
    );
    let control = Control::default();
    let run = |admitted, control: &Control| -> Result<BindingProjectionFacts, Error> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
        let mut model = Model::for_composition(1, 0, SOURCE, 0);
        model.facts.type_reference_count = 1;
        model.compose_in_node(resources::Model::default(), 0, node_limits(), limits())?;
        if admitted {
            let mut last = 0;
            model.count_owned_type_clone_admitted(
                &source,
                limits(),
                &mut |facts| {
                    assert!(facts.allocation_requests_upper_bound >= last);
                    last = facts.allocation_requests_upper_bound;
                    Ok(())
                },
                &mut work,
            )?;
        } else {
            model.count_owned_type_clone(&source, limits(), &mut work)?;
        }
        work.finish()?;
        Ok(model.facts)
    };
    control.arm(None);
    let original = run(false, &control).unwrap();
    let trace = control.trace();
    assert_eq!(original.allocation_requests_upper_bound, 0);
    assert_eq!(original.request_bytes_upper_bound, 0);
    control.arm(None);
    let admitted = run(true, &control).unwrap();
    assert_eq!(admitted.definition_count, original.definition_count);
    assert_eq!(admitted.type_reference_count, original.type_reference_count);
    assert_eq!(
        admitted.allocation_requests_upper_bound,
        original.allocation_requests_upper_bound
    );
    assert_eq!(
        admitted.request_bytes_upper_bound,
        original.request_bytes_upper_bound
    );
    assert_eq!(
        admitted.coexisting_source_and_request_bytes_upper_bound,
        original.coexisting_source_and_request_bytes_upper_bound
    );
    assert_eq!(
        admitted.cumulative_work_upper_bound,
        original.cumulative_work_upper_bound
    );
    assert_eq!(control.trace(), trace);
    for at in 0..trace.len() {
        for cause in CAUSES {
            control.arm(Some((at, cause.clone())));
            assert!(matches!(run(true, &control), Err(Error::Control(actual)) if actual == cause));
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
}

#[test]
fn admitted_shared_clone_preserves_numeric_and_parent_first_refusal() {
    let source = FunctionValueType::new(DataType::Utf8, true);
    for numeric in [false, true] {
        for cause in CAUSES {
            let control = Control::default();
            control.arm(Some((1, cause)));
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            let mut model = Model::for_composition(1, 0, SOURCE, 0);
            model.facts.type_reference_count = 1;
            model
                .compose_in_node(resources::Model::default(), 0, node_limits(), limits())
                .unwrap();
            for _ in 0..255 {
                work.step().unwrap();
            }
            let mut child = limits();
            if numeric {
                child.max_work = 0;
            }
            let result = model.count_owned_type_clone_admitted(
                &source,
                child,
                &mut |_| Err(CompileControlError::ResourceExhausted),
                &mut work,
            );
            assert!(matches!(
                result,
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(control.trace(), [0]);
            assert_eq!(model.facts.allocation_requests_upper_bound, 0);
            assert_eq!(model.facts.request_bytes_upper_bound, 0);
        }
    }
}
