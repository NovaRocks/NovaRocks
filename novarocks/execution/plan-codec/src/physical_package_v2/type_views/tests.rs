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

//! Check how the package builds type views from its original sources.

use super::*;
use crate::physical_type_v2::{
    PackageTypeProjectionLimits, WriterTypeRootRole, encode_borrowed_type_namespaces_sources_in,
};
use arrow::datatypes::DataType;
use novarocks_connector_types as c;
use novarocks_scalar_types::CompilePhase;
use std::{collections::HashMap, sync::Mutex};

// The bounded fresh original fixture and its new view loans fit this
// conservative invoice. It is not private allocator introspection or MEM.
const SOURCE: usize = 128 * 1024 * 1024;
const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
struct Control {
    events: Mutex<Vec<u32>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Encode);
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after refusal");
        }
        events.push(units);
        if let Some((stop, cause)) = self.stop.clone()
            && at == stop
        {
            return Err(cause);
        }
        Ok(())
    }
}
fn limits() -> TypeViewLimits {
    TypeViewLimits {
        max_occurrences: 1000,
        max_value_roots: 1000,
        max_field_roots: 1000,
        max_writer_recipes: 100,
        max_allocation_requests: 1000,
        max_allocation_request_bytes: 1024 * 1024,
        max_coexisting_source_and_request_bytes: SOURCE + 1024 * 1024,
        max_work: 16 * 1024 * 1024,
    }
}
fn package() -> p::FragmentPackage {
    let selected_catalog_name = c::CatalogName::try_from_canonical("lake").unwrap();
    let catalog = c::CatalogHandle::new(
        selected_catalog_name.clone(),
        c::CatalogVersion::from_bytes([7; 32]),
    );
    let connector = c::ConnectorName::parse("iceberg").unwrap();
    let binding = c::ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let payload = c::ConnectorEncodedPayload::new(
        c::ConnectorEnvelopeHeader::new(connector, catalog, c::ConnectorCodecCategory::WriteHandle),
        vec![7u8].into(),
    );
    let recipe = c::ConnectorWriteRecipeDraft::try_new(
        binding,
        payload,
        c::ConnectorWriteInputShape::Data {
            fields: vec![
                c::ConnectorWriteFieldBinding::new(
                    c::ConnectorWriteFieldToken::from_bytes([1; 32]),
                    Field::new("v", DataType::Int64, false).with_metadata(HashMap::from([
                        ("large".into(), "雪".repeat(6826) + "ab"),
                        ("embedded".into(), "a\0b".into()),
                    ])),
                )
                .with_execution_type(novarocks_scalar_types::FunctionValueType::new(
                    DataType::Int64,
                    false,
                ))
                .expect("explicit BIGINT writer declaration"),
            ],
        },
    )
    .unwrap();
    crate::physical_type_v2::tests::sender::checked_writer_package(recipe)
}
#[test]
fn input_derived_collectors_preserve_the_original_package_and_local_requests() {
    use super::super::{
        binding_sources::collect_binding_sources_in,
        connector_sources::collect_connector_sources_in,
        definition_sources::collect_definition_sources_in,
    };

    let package = package();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut previous = TypeViewFacts::default();
    let mut admit = |next: &TypeViewFacts| {
        assert!(
            next.allocation_request_bytes_upper_bound
                >= previous.allocation_request_bytes_upper_bound
        );
        assert_eq!(
            next.coexisting_source_and_request_bytes_upper_bound,
            next.allocation_request_bytes_upper_bound
        );
        previous = *next;
        Ok(())
    };
    let mut budget = TypeViewBudget::new_input_derived_in(&package, &mut admit, &work).unwrap();
    let views = collect_package_type_views_in(&mut budget, &mut work).unwrap();
    let writer_types = views.writer_sources_in(&mut budget, &mut work).unwrap();
    let bindings =
        collect_binding_sources_in(&package, &views, None, &mut budget, &mut work).unwrap();
    let connectors = collect_connector_sources_in(
        &package,
        &views,
        &writer_types,
        None,
        &mut budget,
        &mut work,
    )
    .unwrap();
    let definitions =
        collect_definition_sources_in(&package, &views, &bindings, None, &mut budget, &mut work)
            .unwrap();
    assert_eq!(
        definitions.values().len(),
        package.fragment().values().len()
    );
    assert_eq!(
        connectors
            .prepare_inputs_in(&mut budget, &mut work)
            .unwrap()
            .writers()
            .len(),
        package.writes().len(),
    );
    assert!(
        budget.facts().allocation_request_bytes_upper_bound
            >= std::mem::size_of_val(views.occurrences())
    );
    work.finish().unwrap();
}

#[test]
fn occurrence_lookup_retains_independent_ids_and_refuses_equal_foreign_types_and_field_roots() {
    let package = package();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut admit = |_: &TypeViewFacts| Ok(());
    let mut budget = TypeViewBudget::new_input_derived_in(&package, &mut admit, &work).unwrap();
    let views = collect_package_type_views_in(&mut budget, &mut work).unwrap();
    for row in views.occurrences() {
        if let (TypeRootReference::Value(id), PackageTypeSource::Value(original)) =
            (row.root, row.source)
        {
            assert_eq!(
                views
                    .value_root_for_in(row.occurrence, original, &mut budget, &mut work)
                    .unwrap(),
                id
            );
            let equal_copy = original.clone();
            assert!(matches!(
                views.value_root_for_in(row.occurrence, &equal_copy, &mut budget, &mut work),
                Err(TypeViewError::InvalidSource(_))
            ));
        }
    }
    let first = &views.occurrences()[0];
    let PackageTypeSource::Value(original) = first.source else {
        panic!("original Value");
    };
    let field = views.occurrences().last().unwrap();
    assert!(matches!(
        views.value_root_for_in(field.occurrence, original, &mut budget, &mut work),
        Err(TypeViewError::InvalidSource(_))
    ));
    let mut missing = first.occurrence;
    missing.fragment = p::FragmentId::new(u32::MAX);
    assert!(matches!(
        views.value_root_for_in(missing, original, &mut budget, &mut work),
        Err(TypeViewError::InvalidSource(_))
    ));
    let foreign = package.clone();
    assert!(matches!(
        views.check_package_in(&foreign, &budget, &work),
        Err(TypeViewError::InvalidSource(_))
    ));
    work.finish().unwrap();
}
#[test]
fn occurrence_lookup_all_actual_callbacks_keep_primary_causes_and_known_work_precedes_pending_copy()
{
    let package = package();
    let run = |stop| {
        let control = Control {
            stop,
            ..Default::default()
        };
        let result = (|| {
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode)?;
            let mut admit = |_: &TypeViewFacts| Ok(());
            let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work)?;
            let views = collect_package_type_views_in(&mut budget, &mut work)?;
            for row in views.occurrences() {
                if let PackageTypeSource::Value(original) = row.source {
                    views.value_root_for_in(row.occurrence, original, &mut budget, &mut work)?;
                }
            }
            work.finish()?;
            Ok::<_, TypeViewError>(())
        })();
        (result, control.events.into_inner().unwrap())
    };
    let (result, trace) = run(None);
    assert!(result.is_ok());
    for at in 0..trace.len() {
        for cause in CAUSES {
            let (result, actual) = run(Some((at, cause.clone())));
            assert!(matches!(result, Err(TypeViewError::Control(actual)) if actual == cause));
            assert_eq!(actual, trace[..=at]);
        }
    }
    let prelude = |control: &Control, reject: bool| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode).unwrap();
        let mut admit = |_: &TypeViewFacts| Ok(());
        let mut budget =
            TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
        let views = collect_package_type_views_in(&mut budget, &mut work).unwrap();
        work.flush().unwrap();
        let spelling = "x".repeat(255);
        assert_eq!(
            novarocks_scalar_types::owned_resources::copy::copy_string::<CompileControlError>(
                &spelling, &mut work
            )
            .unwrap(),
            spelling
        );
        let prefix = control.events.lock().unwrap().clone();
        if reject {
            // A real lookup contributes a full known linear comparison
            // upper bound before its first completed observation.
            budget.admission.as_mut().unwrap().1.max_work =
                budget.facts().cumulative_work_upper_bound + views.occurrences().len() * 2 - 1;
            let first = &views.occurrences()[0];
            let PackageTypeSource::Value(original) = first.source else {
                panic!("original Value");
            };
            assert!(matches!(
                views.value_root_for_in(first.occurrence, original, &mut budget, &mut work),
                Err(TypeViewError::Control(
                    CompileControlError::ResourceExhausted
                ))
            ));
            assert_eq!(control.events.lock().unwrap().as_slice(), prefix);
        }
        prefix
    };
    let prefix = prelude(&Control::default(), false);
    for cause in CAUSES {
        let actual = prelude(
            &Control {
                stop: Some((prefix.len(), cause)),
                ..Default::default()
            },
            true,
        );
        assert_eq!(actual, prefix);
    }
}
#[test]
fn exact_input_batch_requires_admission_and_original_budget_control_and_geometry() {
    let package = package();
    let control = Control::default();
    let foreign_control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut admit = |_: &TypeViewFacts| Ok(());
    let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
    let mut ids: Vec<u32> = Vec::new();
    let mut names = vec![1u8, 2];
    let mut requests = [
        capture_source_input_reserve(&ids, 3).unwrap(),
        capture_source_input_reserve(&names, 5).unwrap(),
    ];
    let initial = budget.facts();
    assert!(matches!(
        budget.reserve_input_in(&mut ids, requests[0], &mut work),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(budget.facts(), initial);
    assert_eq!(ids.capacity(), 0);
    assert_eq!(control.events.lock().unwrap().as_slice(), &[0]);
    let exact_bytes = std::alloc::Layout::array::<u32>(3).unwrap().size()
        + std::alloc::Layout::array::<u8>(7).unwrap().size();
    budget.admit_input_reserves_in(&mut requests, 12).unwrap();
    assert_eq!(budget.facts().allocation_requests_upper_bound, 2);
    assert_eq!(
        budget.facts().allocation_request_bytes_upper_bound,
        exact_bytes
    );
    assert!(matches!(
        budget.admit_input_reserves_in(&mut requests, 12),
        Err(TypeViewError::InvalidSource(_))
    ));
    let mut foreign_work =
        CompileCheckpoints::try_new(&foreign_control, CompilePhase::Encode).unwrap();
    assert!(matches!(
        budget.reserve_input_in(&mut ids, requests[0], &mut foreign_work),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(foreign_control.events.lock().unwrap().as_slice(), &[0]);
    let mut reset_admit = |_: &TypeViewFacts| Ok(());
    let mut reset =
        TypeViewBudget::new_in(&package, SOURCE, limits(), &mut reset_admit, &work).unwrap();
    assert!(matches!(
        reset.reserve_input_in(&mut ids, requests[0], &mut work),
        Err(TypeViewError::InvalidSource(_))
    ));
    budget
        .reserve_input_in(&mut ids, requests[0], &mut work)
        .unwrap();
    assert!(ids.capacity() >= 3);
    // Actual next contents remain owned by the same buffer author.
    ids.extend([4, 5, 6]);
    names.push(3);
    let prefix = control.events.lock().unwrap().clone();
    assert!(matches!(
        budget.reserve_input_in(&mut names, requests[1], &mut work),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(control.events.lock().unwrap().as_slice(), prefix);
    assert_eq!(ids, [4, 5, 6]);
    let mut empty: Vec<u64> = Vec::new();
    let mut zero = [capture_source_input_reserve(&empty, 0).unwrap()];
    let before = budget.facts();
    budget.admit_input_reserves_in(&mut zero, 1).unwrap();
    budget
        .reserve_input_in(&mut empty, zero[0], &mut work)
        .unwrap();
    assert_eq!(
        budget.facts().allocation_requests_upper_bound,
        before.allocation_requests_upper_bound
    );
    assert_eq!(empty.capacity(), 0);
    work.finish().unwrap();
}
#[test]
fn future_exact_inputs_keep_one_final_request_and_refuse_changed_source_geometry() {
    let package = package();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut admit = |_: &TypeViewFacts| Ok(());
    let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
    let mut ids: Vec<u32> = Vec::new();
    let mut names = vec![1u8, 2];
    let old_bytes = Layout::array::<u8>(names.capacity()).unwrap().size();
    let mut prefix = SourceInputPrefix::new_in(
        [
            capture_source_input_reserve(&ids, 0).unwrap(),
            capture_source_input_reserve(&names, 0).unwrap(),
        ],
        &mut budget,
        &work,
    )
    .unwrap();
    assert_eq!(budget.facts().allocation_requests_upper_bound, 0);
    prefix
        .extend_in(
            [
                capture_source_input_reserve(&ids, 1).unwrap(),
                capture_source_input_reserve(&names, 1).unwrap(),
            ],
            &mut budget,
            &work,
        )
        .unwrap();
    assert_eq!(budget.facts().allocation_requests_upper_bound, 2);
    prefix
        .extend_in(
            [
                capture_source_input_reserve(&ids, 320).unwrap(),
                capture_source_input_reserve(&names, 5).unwrap(),
            ],
            &mut budget,
            &work,
        )
        .unwrap();
    let bytes = Layout::array::<u32>(320).unwrap().size() + Layout::array::<u8>(7).unwrap().size();
    let expected = TypeViewFacts {
        allocation_requests_upper_bound: 2,
        allocation_request_bytes_upper_bound: bytes,
        coexisting_source_and_request_bytes_upper_bound: SOURCE + bytes,
        cumulative_work_upper_bound: 2 * 128 + 4 * (bytes + old_bytes),
        ..Default::default()
    };
    assert_eq!(budget.facts(), expected);
    let original_trace = control.events.lock().unwrap().clone();
    assert!(matches!(
        prefix.extend_in(
            [
                capture_source_input_reserve(&ids, 319).unwrap(),
                capture_source_input_reserve(&names, 5).unwrap(),
            ],
            &mut budget,
            &work,
        ),
        Err(TypeViewError::InvalidSource(_))
    ));
    let mut reset_admit = |_: &TypeViewFacts| Ok(());
    let reset =
        TypeViewBudget::new_in(&package, SOURCE, limits(), &mut reset_admit, &work).unwrap();
    assert!(matches!(
        prefix.check(&reset, &work),
        Err(TypeViewError::InvalidSource(_))
    ));
    let foreign_control = Control::default();
    let foreign_work = CompileCheckpoints::try_new(&foreign_control, CompilePhase::Encode).unwrap();
    assert!(matches!(
        prefix.check(&budget, &foreign_work),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(control.events.lock().unwrap().as_slice(), original_trace);
    let final_requests = prefix.finish_in(&budget, &work).unwrap();
    budget
        .reserve_input_in(&mut ids, final_requests[0], &mut work)
        .unwrap();
    budget
        .reserve_input_in(&mut names, final_requests[1], &mut work)
        .unwrap();
    assert!(ids.capacity() >= 320);
    assert!(names.capacity() >= 7);
    assert_eq!(
        budget.facts(),
        expected,
        "final reserve must not bill again"
    );
    let mut changed = SourceInputPrefix::new_in(
        [capture_source_input_reserve(&names, 0).unwrap()],
        &mut budget,
        &work,
    )
    .unwrap();
    names.push(3);
    let before = control.events.lock().unwrap().clone();
    assert!(matches!(
        changed.extend_in(
            [capture_source_input_reserve(&names, 1).unwrap()],
            &mut budget,
            &work,
        ),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(budget.facts(), expected);
    assert_eq!(control.events.lock().unwrap().as_slice(), before);
    work.finish().unwrap();
}
#[test]
fn exact_batch_and_future_prefix_gate_known_growth_before_pending_copy_control() {
    let package = package();
    let run = |stop: Option<(usize, CompileControlError)>, axis: Option<usize>, future| {
        let control = Control {
            stop: stop.clone(),
            ..Default::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let request_hooks = std::cell::Cell::new(0);
        let mut admit = |facts: &TypeViewFacts| {
            if facts.allocation_requests_upper_bound > 0 {
                request_hooks.set(request_hooks.get() + 1);
                if let Some((_, cause)) = &stop {
                    return Err(cause.clone());
                }
            }
            Ok(())
        };
        let mut budget =
            TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
        let ids: Vec<u32> = Vec::new();
        let names: Vec<u8> = Vec::new();
        let mut prefix = SourceInputPrefix::new_in(
            [
                capture_source_input_reserve(&ids, 0).unwrap(),
                capture_source_input_reserve(&names, 0).unwrap(),
            ],
            &mut budget,
            &work,
        )
        .unwrap();
        let text = "x".repeat(255);
        assert_eq!(
            novarocks_scalar_types::owned_resources::copy::copy_string::<CompileControlError>(
                &text, &mut work,
            )
            .unwrap(),
            text
        );
        let trace = control.events.lock().unwrap().clone();
        if let Some(axis) = axis {
            let bytes =
                Layout::array::<u32>(3).unwrap().size() + Layout::array::<u8>(5).unwrap().size();
            match axis {
                0 => budget.admission.as_mut().unwrap().1.max_allocation_requests = 1,
                1 => {
                    budget
                        .admission
                        .as_mut()
                        .unwrap()
                        .1
                        .max_allocation_request_bytes = bytes - 1
                }
                2 => {
                    budget
                        .admission
                        .as_mut()
                        .unwrap()
                        .1
                        .max_coexisting_source_and_request_bytes = SOURCE + bytes - 1
                }
                3 => budget.admission.as_mut().unwrap().1.max_work = 2 * 128 + 4 * bytes + 11 - 1,
                _ => unreachable!(),
            }
            let mut requests = [
                capture_source_input_reserve(&ids, 3).unwrap(),
                capture_source_input_reserve(&names, 5).unwrap(),
            ];
            let result = if future {
                prefix.extend_with_work_in(requests, 11, &mut budget, &work)
            } else {
                budget.admit_input_reserves_in(&mut requests, 11)
            };
            assert!(matches!(
                result,
                Err(TypeViewError::Control(
                    CompileControlError::ResourceExhausted
                ))
            ));
            assert_eq!(ids.capacity(), 0);
            assert_eq!(names.capacity(), 0);
            assert_eq!(
                request_hooks.get(),
                0,
                "known work must precede the parent hook too"
            );
            assert_eq!(control.events.lock().unwrap().as_slice(), trace);
        }
        trace
    };
    let trace = run(None, None, false);
    for future in [false, true] {
        for axis in 0..4 {
            for cause in CAUSES {
                assert_eq!(run(Some((trace.len(), cause)), Some(axis), future), trace);
            }
        }
    }
}
#[test]
fn checked_package_views_feed_original_borrowed_type_emitter_without_rebuilding_roots() {
    let package = package();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut prefix = TypeViewFacts::default();
    let mut admit = |facts: &TypeViewFacts| {
        prefix = *facts;
        Ok(())
    };
    let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
    let views = collect_package_type_views_in(&mut budget, &mut work).unwrap();
    let writers = views.writer_sources_in(&mut budget, &mut work).unwrap();
    assert_eq!(
        (
            views.occurrences().len(),
            views.values().len(),
            views.fields().len(),
            writers.len()
        ),
        (27, 26, 0, 1)
    );
    assert_eq!(
        (
            budget.facts().occurrence_count,
            budget.facts().value_root_count,
            budget.facts().field_root_count
        ),
        (27, 26, 2)
    );
    let encoded = encode_borrowed_type_namespaces_sources_in(
        views.values(),
        views.fields(),
        views.source_fields(),
        &writers,
        SOURCE,
        PackageTypeProjectionLimits {
            max_definitions: 100_000,
            max_expanded_nodes: 1_000_000,
            max_string_bytes: 64 * 1024 * 1024,
            max_allocation_requests: 1_000_000,
            max_allocation_request_bytes: 512 * 1024 * 1024,
            max_coexisting_source_and_request_bytes: 1024 * 1024 * 1024,
            max_work: usize::MAX / 4,
        },
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    assert_eq!(
        (
            encoded.as_wire().value_types.len(),
            encoded.as_wire().fields.len()
        ),
        (26, 0)
    );
    for row in views.occurrences() {
        match (row.root, row.source) {
            (TypeRootReference::Value(id), PackageTypeSource::Value(original)) => {
                assert!(std::ptr::eq(
                    encoded.value_type_observed(id, &mut work).unwrap().unwrap(),
                    original
                ));
            }
            (TypeRootReference::SourceField(id), PackageTypeSource::SourceField(field)) => {
                let PackageTypeOwner::Constant(pool_id) = row.occurrence.owner else {
                    panic!("original constant Field owner");
                };
                assert_eq!(row.occurrence.channel, PackageTypeChannel::ConstantField);
                assert!(std::ptr::eq(
                    field,
                    package.constants().entries()[&pool_id].field_ref()
                ));
                assert!(std::ptr::eq(
                    encoded
                        .source_field_source_observed(id, &mut work)
                        .unwrap()
                        .unwrap(),
                    field.as_ref()
                ));
            }
            (
                TypeRootReference::SourceField(id),
                PackageTypeSource::WriterField { binding, .. },
            ) => {
                assert!(std::ptr::eq(
                    encoded
                        .source_field_source_observed(id, &mut work)
                        .unwrap()
                        .unwrap(),
                    binding.field()
                ));
            }
            _ => panic!("unexpected root in original Data fixture"),
        }
    }
    for (value_id, binding) in views.writer_value_ids.iter().zip(
        package
            .writes()
            .values()
            .flat_map(|recipe| recipe.input().fields_iter()),
    ) {
        assert!(std::ptr::eq(
            encoded
                .value_type_observed(*value_id, &mut work)
                .unwrap()
                .unwrap(),
            binding
                .execution_type()
                .expect("original complete writer declaration"),
        ));
    }
    let source_wire = encoded
        .as_source_wire()
        .expect("independent writer Source facts");
    assert_eq!(source_wire.field_facts.len(), 2);
    assert_eq!(source_wire.field_facts[0].field_id, Some(0));
    assert!(source_wire.field_facts[0].metadata.is_empty());
    assert_eq!(source_wire.field_facts[1].field_id, Some(1));
    assert_eq!(
        source_wire.field_facts[1].metadata[1].value.len(),
        20 * 1024
    );
    work.finish().unwrap();
    assert!(budget.facts().allocation_requests_upper_bound > 0);
}
#[test]
fn views_every_actual_callback_returns_primary_control_and_source_guard_precedes_parent() {
    let package = package();
    let run = |stop| {
        let control = Control {
            stop,
            ..Default::default()
        };
        let result = (|| {
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode)?;
            let mut admit = |_: &TypeViewFacts| Ok(());
            let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work)?;
            let views = collect_package_type_views_in(&mut budget, &mut work)?;
            let _loans = views.writer_sources_in(&mut budget, &mut work)?;
            work.finish()?;
            Ok::<_, TypeViewError>(())
        })();
        (result, control.events.into_inner().unwrap())
    };
    let (result, trace) = run(None);
    assert!(result.is_ok());
    assert!(trace.len() > 2);
    for at in 0..trace.len() {
        for cause in CAUSES {
            let (result, stopped) = run(Some((at, cause.clone())));
            assert!(matches!(result, Err(TypeViewError::Control(actual)) if actual == cause));
            assert_eq!(stopped, trace[..=at]);
        }
    }
    let owner = Control::default();
    let foreign = Control::default();
    let work = CompileCheckpoints::try_new(&owner, CompilePhase::Encode).unwrap();
    let mut seen = 0;
    let mut admit = |_: &TypeViewFacts| {
        seen += 1;
        Ok(())
    };
    let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
    let mut foreign_work = CompileCheckpoints::try_new(&foreign, CompilePhase::Encode).unwrap();
    assert!(matches!(
        collect_package_type_views_in(&mut budget, &mut foreign_work),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(foreign.events.lock().unwrap().as_slice(), &[0]);
    assert_eq!(seen, 1);
}
#[test]
fn writer_loans_refuse_a_reset_collection_contribution_before_parent_or_observation() {
    let package = package();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut original_admit = |_: &TypeViewFacts| Ok(());
    let mut original =
        TypeViewBudget::new_in(&package, SOURCE, limits(), &mut original_admit, &work).unwrap();
    let views = collect_package_type_views_in(&mut original, &mut work).unwrap();
    let trace = control.events.lock().unwrap().clone();
    let mut called = 0;
    let mut reset_admit = |_: &TypeViewFacts| {
        called += 1;
        Ok(())
    };
    let mut reset =
        TypeViewBudget::new_in(&package, SOURCE, limits(), &mut reset_admit, &work).unwrap();
    assert!(matches!(
        views.writer_sources_in(&mut reset, &mut work),
        Err(TypeViewError::InvalidSource(_))
    ));
    assert_eq!(control.events.lock().unwrap().as_slice(), trace);
    assert_eq!(reset.facts().allocation_requests_upper_bound, 0);
    assert_eq!(called, 1);
    let loans = views.writer_sources_in(&mut original, &mut work).unwrap();
    assert_eq!(loans.len(), 1);
    work.finish().unwrap();
}
#[test]
fn all_first_capture_growth_is_admitted_before_pending_copy_callback() {
    let package = package();
    let row = growth::push_growth(&Vec::<TypeOccurrenceRow<'_>>::new()).unwrap();
    let value = growth::push_growth(&Vec::<(u32, &p::ValueType)>::new()).unwrap();
    let first_bytes =
        row.requested_backing.unwrap().size() + value.requested_backing.unwrap().size();
    for cause in CAUSES {
        let control = Control {
            stop: Some((3, cause)),
            ..Default::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let spelling = "x".repeat(255);
        let copied = novarocks_scalar_types::owned_resources::copy::copy_string::<
            CompileControlError,
        >(&spelling, &mut work)
        .unwrap();
        assert_eq!(copied, spelling);
        let mut caps = limits();
        caps.max_allocation_request_bytes = first_bytes - 1;
        let mut admit = |_: &TypeViewFacts| Ok(());
        let mut budget = TypeViewBudget::new_in(&package, SOURCE, caps, &mut admit, &work).unwrap();
        assert!(matches!(
            collect_package_type_views_in(&mut budget, &mut work),
            Err(TypeViewError::Control(
                CompileControlError::ResourceExhausted
            ))
        ));
        assert_eq!(budget.facts().allocation_requests_upper_bound, 2);
        assert_eq!(
            budget.facts().allocation_request_bytes_upper_bound,
            first_bytes
        );
        assert_eq!(control.events.lock().unwrap().as_slice(), &[0, 0, 1]);
    }
}
#[test]
fn exact_view_envelopes_pass_and_each_actual_axis_one_under_refuses() {
    let package = package();
    let run = |caps| {
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let mut admit = |_: &TypeViewFacts| Ok(());
        let mut budget = TypeViewBudget::new_in(&package, SOURCE, caps, &mut admit, &work).unwrap();
        let result = collect_package_type_views_in(&mut budget, &mut work)
            .and_then(|views| views.writer_sources_in(&mut budget, &mut work).map(|_| ()));
        (result, budget.facts())
    };
    let (result, facts) = run(limits());
    assert!(result.is_ok());
    let exact = TypeViewLimits {
        max_occurrences: facts.occurrence_count,
        max_value_roots: facts.value_root_count,
        max_field_roots: facts.field_root_count,
        max_writer_recipes: facts.writer_recipe_count,
        max_allocation_requests: facts.allocation_requests_upper_bound,
        max_allocation_request_bytes: facts.allocation_request_bytes_upper_bound,
        max_coexisting_source_and_request_bytes: facts
            .coexisting_source_and_request_bytes_upper_bound,
        max_work: facts.cumulative_work_upper_bound,
    };
    let (result, repeated) = run(exact);
    assert!(result.is_ok());
    assert_eq!(repeated, facts);
    for axis in 0..8 {
        let mut caps = exact;
        match axis {
            0 => caps.max_occurrences -= 1,
            1 => caps.max_value_roots -= 1,
            2 => caps.max_field_roots -= 1,
            3 => caps.max_writer_recipes -= 1,
            4 => caps.max_allocation_requests -= 1,
            5 => caps.max_allocation_request_bytes -= 1,
            6 => caps.max_coexisting_source_and_request_bytes -= 1,
            7 => caps.max_work -= 1,
            _ => unreachable!(),
        }
        let (result, _) = run(caps);
        assert!(
            matches!(
                result,
                Err(TypeViewError::Control(
                    CompileControlError::ResourceExhausted
                ))
            ),
            "axis {axis}"
        );
    }
}
#[test]
fn storage_target_type_root_retains_its_original_author_and_independent_id() {
    let original = package();
    let recipe = original.writes().values().next().unwrap();
    let field = recipe.input().fields_iter().next().unwrap();
    let field = field
        .clone()
        .with_storage_type(field.execution_type().unwrap().clone())
        .unwrap();
    let recipe = c::ConnectorWriteRecipeDraft::try_new(
        recipe.binding().clone(),
        recipe.payload().clone(),
        c::ConnectorWriteInputShape::Data {
            fields: vec![field],
        },
    )
    .unwrap();
    let package = crate::physical_type_v2::tests::sender::checked_writer_package(recipe);
    let (node, recipe) = package.writes().iter().next().unwrap();
    let binding = recipe.input().fields_iter().next().unwrap();
    let storage = binding.storage_type().unwrap();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut admit = |_: &TypeViewFacts| Ok(());
    let mut budget = TypeViewBudget::new_in(&package, SOURCE, limits(), &mut admit, &work).unwrap();
    let views = collect_package_type_views_in(&mut budget, &mut work).unwrap();
    let occurrence = PackageTypeOccurrence {
        fragment: package.fragment().id(),
        owner: PackageTypeOwner::Recipe(*node),
        channel: PackageTypeChannel::WriterStorage {
            role: WriterTypeRootRole::Data,
            ordinal: 0,
        },
    };
    let storage_id = views
        .value_root_for_in(occurrence, storage, &mut budget, &mut work)
        .unwrap();
    assert_ne!(storage_id, views.writer_value_ids[0]);
    let actual = views
        .values()
        .iter()
        .find(|(id, _)| *id == storage_id)
        .unwrap()
        .1;
    assert!(std::ptr::eq(actual, storage));
    let foreign = storage.clone();
    assert!(
        views
            .value_root_for_in(occurrence, &foreign, &mut budget, &mut work)
            .is_err()
    );
}
