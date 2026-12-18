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

use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_compiler::testkit::creator::*;
use novarocks_local_compiler::testkit::project::*;
use novarocks_local_compiler::{
    FragmentCreationError, LocalCompileOptions, compile_fragment_with_creation,
};
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::FragmentPackage;
use novarocks_scalar_types::{
    CompilePhase, ValueSchemaCreation, ValueSchemaCreationFactory, ValueSchemaCreationScope,
};
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::Ordering;

fn compile_created(
    source: Arc<FragmentPackage>,
    functions: &PureEngineFunctionCatalog,
    factory: &Factory,
) -> Result<LocalProgram, FragmentCreationError<FirstH>> {
    compile_created_validated(providers(source), functions, factory, options(1))
}

fn compile_created_validated(
    source: novarocks_local_compiler::ProviderValidatedFragment,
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
