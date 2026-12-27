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

use crate::fragment_fixture::rng_subset;
use novarocks_local_compiler::testkit::trace::causes;

use crate::project_fixture::*;
use arrow_array::{Array, Float64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    FunctionKind, PureEngineFunctionCatalog, PureKernelAbi, PurePreparationSource,
    ScalarEvaluationInstance, Selection,
};
use novarocks_local_compiler::testkit::creator::*;
use novarocks_local_compiler::{
    FragmentCreationError, LocalCompileOptions, compile_fragment_with_creation,
    validate_fragment_connectors,
};
use novarocks_local_program::{LocalProgram, ProgramNodeKind};
use novarocks_physical_plan::FragmentPackage;
use novarocks_scalar_types::FunctionValueType;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, ValueSchemaCreation, ValueSchemaCreationFactory,
    ValueSchemaCreationScope,
};
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::Ordering;

fn assert_rand(
    expected: &PureEngineFunctionCatalog,
    prepared: &novarocks_functions::PureCallSpecialization,
) {
    assert_eq!(prepared.source(), PurePreparationSource::Frozen);
    assert_eq!(prepared.implementation().abi, PureKernelAbi::ScalarV1);

    let contract = prepared.call_contract();
    let installed = expected
        .installed_overload_observed(
            contract.function_id(),
            FunctionKind::Scalar,
            &contract.selected().overload,
            &FixtureControl,
        )
        .unwrap();
    assert_eq!(prepared.implementation(), installed.implementation());
    let novarocks_functions::PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
        panic!("actual RAND scalar")
    };
    assert_eq!(
        kernel.contract().result_type(),
        &FunctionValueType::new(DataType::Float64, false)
    );
    let mut instance = ScalarEvaluationInstance::instantiate(kernel.clone()).unwrap();
    let result = instance
        .evaluate(Selection::all(3), &[], &EvaluationControl)
        .unwrap();
    assert!(result.errors().is_empty());
    let values = result
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(values.len(), 3);
    assert!(
        values
            .values()
            .iter()
            .all(|value| (0.0..1.0).contains(value))
    );
}

fn compile_created(
    source: Arc<FragmentPackage>,
    functions: &PureEngineFunctionCatalog,
    factory: &Factory,
) -> Result<LocalProgram, FragmentCreationError<FirstH>> {
    compile_created_validated(connectors(source), functions, factory, options(1))
}

fn compile_created_validated(
    source: novarocks_local_compiler::ConnectorValidatedFragment,
    functions: &PureEngineFunctionCatalog,
    factory: &Factory,
    compile_options: LocalCompileOptions,
) -> Result<LocalProgram, FragmentCreationError<FirstH>> {
    let main = RefCell::new(
        factory
            .begin_scope()
            .map_err(FragmentCreationError::Creator)?,
    );
    let mut temporary = factory
        .begin_scope()
        .map_err(FragmentCreationError::Creator)?;
    let storage = main.borrow().storage_lifetime();
    // These are short exclusive reborrows of the actual caller scope, not H
    // capture/recovery channels. No borrow is held across another callback.
    let mut request = |layout| main.borrow_mut().request_layout(layout);
    let mut opaque = |bytes| main.borrow_mut().observe_opaque_upper_bound(bytes);
    let mut creation = ValueSchemaCreation::new(storage, &mut request, &mut opaque);
    compile_fragment_with_creation(
        source,
        functions,
        compile_options,
        &mut creation,
        &mut temporary,
        factory,
        factory.observations.as_ref(),
    )
}
#[test]
fn actual_public_compiler_functions_keep_primary_h_and_real_bounded_scope_exit() {
    let functions = rng_subset();
    let source = package(&functions, 2);
    let good = Factory::new();
    let program = compile_created(source.clone(), &functions, &good).unwrap();
    let trace = good.observations.events();
    let mut phase = None;
    let mut first = None;
    for (at, event) in trace.iter().enumerate() {
        match event {
            Event::Control(current, _) => phase = Some(*current),
            Event::Exact(..) | Event::Opaque(..)
                if phase == Some(CompilePhase::FunctionSpecialization) =>
            {
                first = Some(at);
                break;
            }
            _ => {}
        }
    }
    let first = first.expect("actual compiler reaches the full function signature constructor");
    assert_eq!(
        program
            .units()
            .iter()
            .map(|unit| unit.calls().len())
            .sum::<usize>(),
        2
    );
    for call in program
        .units()
        .iter()
        .flat_map(|unit| unit.calls().values())
    {
        assert_rand(&rng_subset(), call);
    }
    drop(program);
    assert_eq!(good.observations.held.load(Ordering::SeqCst), 0);
    assert_eq!(
        good.observations.scope_exits.load(Ordering::SeqCst),
        good.observations.next_scope.load(Ordering::SeqCst)
    );
    let function_control = trace
        .iter()
        .enumerate()
        .find_map(|(at, event)| {
            matches!(event,Event::Control(CompilePhase::FunctionSpecialization,units) if *units>0)
                .then_some(at)
        })
        .expect("actual selected validation has a bounded positive checkpoint");
    for cause in causes() {
        let stopped = Factory::new();
        *stopped.observations.control_stop.lock().unwrap() =
            Some((function_control, cause.clone()));
        assert!(
            matches!(compile_created(source.clone(),&functions,&stopped),
            Err(FragmentCreationError::Control(actual)) if actual==cause)
        );
        assert_eq!(stopped.observations.events(), trace[..=function_control]);
        assert_eq!(stopped.observations.held.load(Ordering::SeqCst), 0);
    }
    let bad = Factory::new();
    *bad.observations.request_stop.lock().unwrap() = Some(first);
    let result = compile_created(source, &functions, &bad);
    let Err(FragmentCreationError::Creator(FirstH(token))) = result else {
        panic!("public compiler preserves function constructor H")
    };
    assert!(Arc::ptr_eq(&token, &bad.token));
    assert_eq!(bad.observations.events(), trace[..=first]);
    assert_eq!(bad.observations.held.load(Ordering::SeqCst), 0);
    assert_eq!(
        bad.observations.scope_exits.load(Ordering::SeqCst),
        bad.observations.next_scope.load(Ordering::SeqCst)
    );
}

#[test]
fn actual_runtime_filter_canonical_keeps_complete_type_creator_and_first_h() {
    use novarocks_local_compiler::testkit::runtime_filter::{Rf, broadcast};
    use novarocks_local_program::{ProgramNodeKind, StaticFilterContract};

    // Reuse this module's actual finite factory and the original RF source;
    // connector validation remains the original pure connector author.
    fn compile_rf(
        source: Arc<FragmentPackage>,
        functions: &PureEngineFunctionCatalog,
        factory: &Factory,
        stop: Option<usize>,
    ) -> Result<LocalProgram, FragmentCreationError<FirstH>> {
        let validated = validate_fragment_connectors(
            source,
            &novarocks_local_compiler::testkit::scan::connectors(),
            &FixtureControl,
        )
        .unwrap();
        let main = RefCell::new(
            factory
                .begin_scope()
                .map_err(FragmentCreationError::Creator)?,
        );
        let mut temporary = factory
            .begin_scope()
            .map_err(FragmentCreationError::Creator)?;
        let mut request = |layout| main.borrow_mut().request_layout(layout);
        let mut opaque = |bytes| main.borrow_mut().observe_opaque_upper_bound(bytes);
        let mut creation =
            ValueSchemaCreation::new(main.borrow().storage_lifetime(), &mut request, &mut opaque);
        factory.observations.start();
        *factory.observations.request_stop.lock().unwrap() = stop;
        compile_fragment_with_creation(
            validated,
            functions,
            novarocks_local_compiler::testkit::scan::options(None),
            &mut creation,
            &mut temporary,
            factory,
            factory.observations.as_ref(),
        )
    }

    let source = broadcast(Rf::blocking());
    let novarocks_physical_plan::RuntimeFilterDomain::Membership {
        ty: original_type,
        null_semantics: original_null,
    } = &source.cuts().runtime_filters[0].domain
    else {
        panic!("the original source is a membership filter")
    };
    let original_type = original_type.clone();
    assert_eq!(
        *original_null,
        novarocks_physical_plan::RuntimeFilterNullSemantics::NeverMatches,
    );
    let functions = crate::catalogue::scan_functions();
    let factory = Factory::new();
    let observations = factory.observations.clone();
    let program = compile_rf(source.clone(), &functions, &factory, None).unwrap();
    let trace = observations.events();
    let canonical_scope = trace
        .iter()
        .find_map(|event| match event {
            // Main and temporary holders were created before trace start;
            // the first new entity is the original membership canonical.
            Event::Holder(scope, _) => Some(*scope),
            _ => None,
        })
        .expect("actual canonical construction opens its independent scope");
    let first_canonical_request = trace
        .iter()
        .position(|event| matches!(event, Event::Exact(scope, _, _) if *scope == canonical_scope))
        .expect("actual canonical construction has a before-allocation quote");
    let canonical = program
        .graph()
        .nodes()
        .iter()
        .find_map(|node| match node.kind() {
            ProgramNodeKind::Join {
                runtime_filters, ..
            } => {
                let [producer] = runtime_filters.as_slice() else {
                    panic!("the original join has one membership producer")
                };
                let StaticFilterContract::Membership {
                    canonical,
                    value_type,
                } = producer.producer.contract()
                else {
                    panic!("the producer retains its original membership contract")
                };
                assert_eq!(value_type, &original_type);
                assert_eq!(
                    canonical.null_semantics(),
                    novarocks_local_program::FilterNullSemantics::NeverMatches,
                );
                Some(canonical.clone())
            }
            _ => None,
        })
        .unwrap();
    let expected = novarocks_local_program::FilterMembershipSchema::try_new(
        original_type.data_type(),
        novarocks_local_program::FilterNullSemantics::NeverMatches,
    )
    .unwrap();
    assert_eq!(
        canonical, expected,
        "the original canonical bytes and digest survive"
    );
    let peak = observations.held.load(Ordering::SeqCst);
    assert!(peak > 0);
    drop(program);
    drop(source);
    drop(functions);
    drop(factory);
    assert_eq!(observations.factory_exits.load(Ordering::SeqCst), 1);
    let remaining = observations.held.load(Ordering::SeqCst);
    assert!(
        remaining > 0 && remaining < peak,
        "only the finite canonical entity survives"
    );
    assert_eq!(canonical, expected);
    drop(canonical);
    assert_eq!(observations.held.load(Ordering::SeqCst), 0);

    let rejected = Factory::new();
    let failed_observations = rejected.observations.clone();
    let token = rejected.token.clone();
    let result = compile_rf(
        broadcast(Rf::blocking()),
        &crate::catalogue::scan_functions(),
        &rejected,
        Some(first_canonical_request),
    );
    match result {
        Err(FragmentCreationError::Creator(FirstH(actual))) => {
            assert!(Arc::ptr_eq(&actual, &token));
        }
        Err(other) => panic!("the original canonical request must keep its H: {other:?}"),
        Ok(_) => panic!("the actual canonical request must refuse"),
    }
    assert_eq!(
        failed_observations.events(),
        trace[..=first_canonical_request],
        "neither a later control callback nor a footer follows the primary H",
    );
    drop(rejected);
    assert_eq!(failed_observations.held.load(Ordering::SeqCst), 0);
}

#[test]
fn ordered_topn_compiler_actual_creator_keeps_both_site_collections_after_program_exit() {
    let (source, functions) = crate::runtime_filter::ordered_scan_package(
        true,
        novarocks_physical_plan::SortDirection::Descending,
        novarocks_physical_plan::NullOrdering::First,
    );
    let validated = validate_fragment_connectors(
        source.clone(),
        &novarocks_local_compiler::testkit::scan::connectors(),
        &novarocks_local_compiler::testkit::scan::FixtureControl,
    )
    .unwrap();
    let factory = Factory::new();
    let observations = factory.observations.clone();
    let program = compile_created_validated(
        validated,
        &functions,
        &factory,
        novarocks_local_compiler::testkit::scan::options(None),
    )
    .unwrap();
    let mut aggregate = None;
    let mut scan = None;
    for node in program.graph().nodes() {
        match node.kind() {
            novarocks_local_program::ProgramNodeKind::Aggregate { topn_filters, .. }
                if !topn_filters.is_empty() =>
            {
                aggregate = Some(topn_filters.clone())
            }
            novarocks_local_program::ProgramNodeKind::Scan {
                runtime_filters, ..
            } => scan = Some(runtime_filters.clone()),
            _ => {}
        }
    }
    let aggregate = aggregate.unwrap();
    let scan = scan.unwrap();
    assert_eq!(aggregate.len(), 1);
    assert_eq!(scan.len(), 1);
    assert_eq!(
        aggregate[0].producer.contract(),
        scan[0].consumer.contract()
    );
    let peak = observations.held.load(Ordering::SeqCst);
    assert!(peak > 0);
    drop(program);
    drop(source);
    drop(functions);
    drop(factory);
    assert_eq!(observations.factory_exits.load(Ordering::SeqCst), 1);
    let both = observations.held.load(Ordering::SeqCst);
    assert!(both > 0 && both < peak);
    drop(aggregate);
    let scan_only = observations.held.load(Ordering::SeqCst);
    assert!(scan_only > 0 && scan_only < both);
    #[expect(
        clippy::disallowed_methods,
        reason = "Release the last scan alias on a separate thread and join it before checking the creator balance."
    )]
    std::thread::spawn(move || drop(scan)).join().unwrap();
    assert_eq!(observations.held.load(Ordering::SeqCst), 0);
}

#[test]
fn ordered_topn_compiler_actual_creator_preserves_every_refusal_prefix() {
    let (source, functions) = crate::runtime_filter::ordered_scan_package(
        false,
        novarocks_physical_plan::SortDirection::Ascending,
        novarocks_physical_plan::NullOrdering::Last,
    );
    let run = |factory: &Factory| {
        let validated = validate_fragment_connectors(
            source.clone(),
            &novarocks_local_compiler::testkit::scan::connectors(),
            &novarocks_local_compiler::testkit::scan::FixtureControl,
        )
        .unwrap();
        compile_created_validated(
            validated,
            &functions,
            factory,
            novarocks_local_compiler::testkit::scan::options(None),
        )
    };
    let baseline = Factory::new();
    drop(run(&baseline).unwrap());
    let trace = baseline.observations.events();
    assert_eq!(baseline.observations.held.load(Ordering::SeqCst), 0);
    assert!(
        trace
            .iter()
            .any(|event| matches!(event, Event::Opaque(1, _)))
    );
    for (at, event) in trace.iter().enumerate() {
        match event {
            Event::Holder(..) | Event::Exact(..) | Event::Opaque(..) => {
                let factory = Factory::new();
                *factory.observations.request_stop.lock().unwrap() = Some(at);
                match run(&factory) {
                    Err(FragmentCreationError::Creator(FirstH(actual))) => {
                        assert!(Arc::ptr_eq(&actual, &factory.token))
                    }
                    Err(other) => panic!("original ordered creation H: {other:?}"),
                    Ok(_) => panic!("ordered request must refuse"),
                }
                assert_eq!(factory.observations.events(), trace[..=at]);
                assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
            }
            Event::Control(..) => {
                for cause in [
                    CompileControlError::Cancelled,
                    CompileControlError::DeadlineExceeded,
                    CompileControlError::ResourceExhausted,
                ] {
                    let factory = Factory::new();
                    *factory.observations.control_stop.lock().unwrap() = Some((at, cause.clone()));
                    assert!(
                        matches!(run(&factory), Err(FragmentCreationError::Control(actual)) if actual == cause)
                    );
                    assert_eq!(factory.observations.events(), trace[..=at]);
                    assert_eq!(factory.observations.held.load(Ordering::SeqCst), 0);
                }
            }
        }
    }
}

#[test]
fn synthesized_reads_keep_actual_source_quotes_first_refusal_and_independent_flow_storage() {
    let source = crate::union::fixture_width(3).package;
    let functions = crate::union::functions();
    // This fixture retains four units and both original/synthetic source tables.
    // Its explicit test budget accommodates their cumulative actual requests.
    const SCOPE_LIMIT: usize = 256 * 1024;
    let good = Factory::with_scope_limit(SCOPE_LIMIT);
    let program = compile_created(source.clone(), &functions, &good).unwrap_or_else(|_| {
        let events = good.observations.events();
        panic!(
            "actual scoped Union read source refused: events={}, last={:?}, held={}",
            events.len(),
            events.last(),
            good.observations.held.load(Ordering::SeqCst)
        )
    });
    let normalizers = program
        .graph()
        .nodes()
        .iter()
        .filter_map(|node| match node.kind() {
            ProgramNodeKind::Project {
                exprs,
                is_subordinate: true,
                ..
            } => Some(exprs),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(normalizers.len(), 2);
    assert_eq!(program.units().len(), 4);
    let first = normalizers[0][0];
    drop(normalizers);
    let last_unit = program.unit(first.unit).unwrap().clone();
    let flow = last_unit.control_flow().clone();
    assert_eq!(last_unit.roots().len(), 3);
    assert_eq!(flow.use_reference_count(), 3);
    let trace = good.observations.events();
    assert!(trace.iter().any(|event| matches!(event, Event::Exact(..))));
    assert!(trace.iter().any(|event| matches!(event, Event::Opaque(..))));
    drop(program);
    assert!(good.observations.held.load(Ordering::SeqCst) > 0);
    drop(last_unit);
    assert!(
        good.observations.held.load(Ordering::SeqCst) > 0,
        "the independently cloned compiled flow retains its actual allocation owner"
    );
    drop(flow);
    assert_eq!(good.observations.held.load(Ordering::SeqCst), 0);
    assert_eq!(
        good.observations.scope_exits.load(Ordering::SeqCst),
        good.observations.next_scope.load(Ordering::SeqCst)
    );

    // Exercise each actual source, temporary, retained and holder request, not
    // a guessed list of private builder allocations or a successful no-op port.
    for (at, event) in trace.iter().enumerate() {
        if matches!(event, Event::Control(..)) {
            continue;
        }
        let refused = Factory::with_scope_limit(SCOPE_LIMIT);
        *refused.observations.request_stop.lock().unwrap() = Some(at);
        match compile_created(source.clone(), &functions, &refused) {
            Err(FragmentCreationError::Creator(FirstH(token))) => {
                assert!(Arc::ptr_eq(&token, &refused.token));
            }
            _ => panic!("the original synthesized read constructor must return its first H"),
        }
        assert_eq!(refused.observations.events(), trace[..=at]);
        assert_eq!(refused.observations.held.load(Ordering::SeqCst), 0);
    }
}

mod frozen;
