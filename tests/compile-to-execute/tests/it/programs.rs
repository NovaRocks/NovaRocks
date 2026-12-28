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
//! SQL-authored package extraction and LocalCompiler inputs.
//! This fixture does not execute a connector or claim a host memory grant.
use crate::compiler_results::compile_options;
use arrow::{array::ArrayRef, record_batch::RecordBatch};
use novarocks_functions::*;
use novarocks_local_compiler::{
    compile_fragment, compile_fragment_with_creation, validate_fragment_connectors,
};
use novarocks_local_program::{LocalProgram, ProgramNodeKind, ProgramRootRef};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    ValueSchemaCreation, ValueSchemaCreationFactory, ValueSchemaCreationScope,
    ValueSchemaScopeBeginFailure, ValueTypeStorageHold, ValueTypeStorageLifetime,
};
use novarocks_sql::compiler::SqlAuthoredPhysicalPlan;
use novarocks_sql_testkit::packages::{
    Control, connectors, fixture_package_admission, single_column_packages,
};
use std::{alloc::Layout, cell::RefCell, collections::BTreeMap, sync::Arc};

pub(super) fn programs_with_catalogue(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    programs_with_original_frozen_reads(source, functions, false, false, 1)
}
pub(super) fn programs_with_catalogue_and_original_scan_residuals(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    programs_with_original_frozen_reads(source, functions, true, false, 1)
}
pub(super) fn programs_with_catalogue_and_original_inlist_source(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    programs_with_original_frozen_reads(source, functions, true, true, 1)
}
pub(super) fn programs_with_catalogue_and_nullable_source(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    programs_with_original_frozen_reads(source, functions, false, true, 1)
}

pub(super) fn programs_at_dop(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
    requested: u32,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    programs_with_original_frozen_reads(source, functions, false, false, requested)
}

fn programs_with_original_frozen_reads(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
    admit_original_scan_residuals: bool,
    admit_extended_source_shape: bool,
    requested: u32,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    let connectors = connectors();
    single_column_packages(
        source,
        admit_original_scan_residuals,
        admit_extended_source_shape,
    )
    .into_iter()
    .map(|(id, package)| {
        let width = package.fragment().dop_domain().select(requested).unwrap();
        let mut options = compile_options();
        options.pipeline_dop = std::num::NonZeroUsize::new(width as usize).unwrap();
        let compiled = compile_fragment(
            validate_fragment_connectors(Arc::new(package), &connectors, &Control).unwrap(),
            functions,
            options,
            &Control,
        )
        .unwrap();
        (id, Arc::new(compiled))
    })
    .collect()
}
struct FixtureCreationFactory;

struct FixtureCreationHold;
impl ValueTypeStorageHold for FixtureCreationHold {}

struct FixtureCreationScope {
    storage: ValueTypeStorageLifetime,
    remaining: usize,
}

impl ValueSchemaCreationScope<&'static str> for FixtureCreationScope {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.storage.clone()
    }

    fn request_layout(&mut self, layout: Layout) -> Result<(), &'static str> {
        self.observe_opaque_upper_bound(layout.size())
    }

    fn observe_opaque_upper_bound(&mut self, bytes: usize) -> Result<(), &'static str> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or("fragment compilation exceeded its fixture creation scope")?;
        Ok(())
    }
}

impl ValueSchemaCreationFactory<&'static str> for FixtureCreationFactory {
    type Scope<'a> = FixtureCreationScope;

    fn begin_scope(&self) -> Result<FixtureCreationScope, &'static str> {
        Ok(FixtureCreationScope {
            storage: ValueTypeStorageLifetime::held(Arc::new(FixtureCreationHold)),
            remaining: fixture_package_admission().source_retained_bytes,
        })
    }

    fn begin_scope_observed<O>(
        &self,
        observe: &mut dyn FnMut(Layout) -> Result<(), O>,
    ) -> Result<FixtureCreationScope, ValueSchemaScopeBeginFailure<O, &'static str>> {
        let layout = novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<
            FixtureCreationHold,
        >())
        .map_err(|_| ValueSchemaScopeBeginFailure::Creator("invalid fixture lifetime layout"))?;
        observe(layout).map_err(ValueSchemaScopeBeginFailure::Observer)?;
        self.begin_scope()
            .map_err(ValueSchemaScopeBeginFailure::Creator)
    }
}

/// Exercise checked call preparation with fixture-owned construction scopes.
pub(super) fn programs_with_checked_catalogue(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Arc<LocalProgram>> {
    let connectors = connectors();
    let factory = FixtureCreationFactory;
    single_column_packages(source, false, false)
        .into_iter()
        .map(|(id, package)| {
            let main = RefCell::new(factory.begin_scope().unwrap());
            let mut temporary = factory.begin_scope().unwrap();
            let storage = main.borrow().storage_lifetime();
            let mut request = |layout| main.borrow_mut().request_layout(layout);
            let mut opaque = |bytes| main.borrow_mut().observe_opaque_upper_bound(bytes);
            let mut creation = ValueSchemaCreation::new(storage, &mut request, &mut opaque);
            let validated =
                validate_fragment_connectors(Arc::new(package), &connectors, &Control).unwrap();
            let program = compile_fragment_with_creation(
                validated,
                functions,
                compile_options(),
                &mut creation,
                &mut temporary,
                &factory,
                &Control,
            )
            .unwrap();
            (id, Arc::new(program))
        })
        .collect()
}

pub(super) fn producer_root(
    programs: &BTreeMap<FragmentId, Arc<LocalProgram>>,
) -> (Arc<LocalProgram>, ProgramRootRef) {
    let mut found = None;
    for program in programs.values() {
        for node in program.graph().nodes() {
            if let ProgramNodeKind::Project { exprs, .. } = node.kind() {
                for &root in exprs {
                    let unit = program.unit(root.unit).expect("actual Project unit exists");
                    let compiled = unit.root(root.root).expect("actual Project root exists");
                    let novarocks_scalar_types::FunctionArgumentType::Value(_) =
                        &unit.types()[compiled.definition.index()]
                    else {
                        panic!("actual producer Project root has a complete scalar type")
                    };
                    assert!(
                        found.is_none(),
                        "this closed source must retain one producer project root"
                    );
                    found = Some((program.clone(), root));
                }
            }
        }
    }
    found.expect("actual SQL source retains its producer projection")
}
pub(super) fn batch(program: &LocalProgram, root: ProgramRootRef, input: ArrayRef) -> RecordBatch {
    let mut parents = program
        .graph()
        .nodes()
        .iter()
        .filter_map(|node| match node.kind() {
            ProgramNodeKind::Project { input, exprs, .. } if exprs.contains(&root) => Some(*input),
            _ => None,
        });
    let parent = parents
        .next()
        .expect("actual root belongs to its producer Project");
    assert!(
        parents.next().is_none(),
        "this closed root has one producer Project"
    );
    RecordBatch::try_new(
        program.graph().nodes()[parent.index()]
            .output_layout()
            .schema()
            .clone(),
        vec![input],
    )
    .unwrap()
}

/// Enumerate actual retained roots without a fragment-global expression bank.
pub(super) fn compiled_roots(
    program: &novarocks_local_program::LocalProgram,
) -> impl Iterator<
    Item = (
        novarocks_local_program::ProgramRootRef,
        &std::sync::Arc<novarocks_expression::CompiledExprSet>,
        &novarocks_expression::CompiledRoot,
    ),
> {
    program
        .units()
        .iter()
        .enumerate()
        .flat_map(|(index, unit)| {
            unit.roots().iter().enumerate().map(move |(ordinal, root)| {
                (
                    novarocks_local_program::ProgramRootRef::new(
                        novarocks_local_program::ProgramUnitId::new(index),
                        novarocks_expression_types::RootOrdinal::new(
                            u32::try_from(ordinal).unwrap(),
                        ),
                    ),
                    unit,
                    root,
                )
            })
        })
}

/// A positive IN call can stand alone or be the exact operand of the selected NOT.
pub(super) fn membership_use(
    unit: &novarocks_expression::CompiledExprSet,
    root: novarocks_scalar_types::ExpressionUseId,
) -> Option<novarocks_scalar_types::ExpressionUseId> {
    use novarocks_functions::PreparedPureKernel;
    use novarocks_scalar_types::OperatorFunction;
    let call = unit.calls().get(&root)?;
    if matches!(call.prepared(), PreparedPureKernel::Membership(_)) {
        return Some(root);
    }
    if call.call_contract().function_id().as_str()
        != OperatorFunction::BooleanNot.function_id_text()
    {
        return None;
    }
    let [operand] = unit.control_flow().uses()[&root].arguments.as_ref() else {
        return None;
    };
    matches!(
        unit.calls().get(operand)?.prepared(),
        PreparedPureKernel::Membership(_)
    )
    .then_some(*operand)
}

/// Find the original signed membership root in the checked compiler output.
pub(super) fn compiled_signed_inlist_root(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> (Arc<LocalProgram>, ProgramRootRef) {
    let programs = programs_with_catalogue_and_original_inlist_source(source, functions);
    let mut found = None;
    for program in programs.values() {
        for (site, unit, root) in compiled_roots(program) {
            if membership_use(unit, root.use_id).is_some() {
                assert!(found.is_none(), "one actual IN root");
                found = Some((program.clone(), site));
            }
        }
    }
    found.expect("actual SQL IN root survived original lowering")
}

/// Resolve a real Input use through its root's actual Project input layout.
pub(super) fn project_input_slot_for_use(
    program: &novarocks_local_program::LocalProgram,
    site: novarocks_local_program::ProgramRootRef,
    use_id: novarocks_scalar_types::ExpressionUseId,
) -> novarocks_local_program::SlotId {
    let unit = program.unit(site.unit).unwrap();
    let root = unit.root(site.root).unwrap();
    let binding = unit.input(use_id).expect("actual compiled Input use");
    assert_eq!(binding.scope, root.scope);
    let input = program
        .graph()
        .nodes()
        .iter()
        .find_map(|node| match node.kind() {
            novarocks_local_program::ProgramNodeKind::Project { input, exprs, .. }
                if exprs.contains(&site) =>
            {
                Some(*input)
            }
            _ => None,
        })
        .expect("actual root belongs to its producer Project");
    program.graph().nodes()[input.index()]
        .output_layout()
        .slots()[binding.ordinal as usize]
}

#[test]
fn approx_distinct_final_local_compiler_refuses_a_nonconstant_frozen_accuracy() {
    use arrow::datatypes::DataType;
    use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
    use novarocks_sql_testkit::sql_source_in;
    use std::error::Error;

    let functions = shared_installed_builtin_owner_catalogue();
    let source = sql_source_in(
        functions.clone(),
        "SELECT approx_distinct(k, 2.3E-2) FROM fixture.source",
        DataType::Int64,
    );
    let (package, site) = single_column_packages(&source, false, false)
        .into_values()
        .find_map(|package| {
            let site = package.fragment().nodes().values().find_map(|node| {
                let NodeKind::Aggregate { calls, .. } = &node.kind else {
                    return None;
                };
                let [call] = calls.as_ref() else {
                    return None;
                };
                matches!(call.binding.phase, AggregatePhase::Final).then_some(
                    PhysicalCallSite::Aggregate {
                        node: node.id,
                        call: 0,
                    },
                )
            })?;
            Some((package, site))
        })
        .expect("fixed DOUBLE selection yields a Final package");
    let connectors = connectors();
    let compile = |package| {
        compile_fragment(
            validate_fragment_connectors(Arc::new(package), &connectors, &Control).unwrap(),
            &functions,
            compile_options(),
            &Control,
        )
    };
    compile(package.clone()).expect("the genuine Final package prepares");

    let mut input = package.into_input();
    let mut requests = input
        .fragment
        .call_requests()
        .entries()
        .iter()
        .map(|(&site, request)| (site, request.clone()))
        .collect::<Vec<_>>();
    let request = &mut requests
        .iter_mut()
        .find(|(actual, _)| *actual == site)
        .expect("exact Final original request")
        .1;
    let [
        _,
        StaticFunctionArgument::Value {
            value_type,
            constant,
        },
    ] = request.arguments.as_mut()
    else {
        panic!("the Final request retains both original logical arguments");
    };
    assert_eq!(value_type.data_type(), &DataType::Float64);
    assert!(
        constant.take().is_some(),
        "positive fixture had a proven constant"
    );
    assert_eq!(
        input.constants.entries().len(),
        1,
        "accuracy is the Final package's only constant"
    );
    input.constants = ConstantPools::empty();
    input.fragment = input
        .fragment
        .with_call_requests_observed(requests, &Control)
        .unwrap();
    let package = FragmentPackage::try_new(input, fixture_package_admission(), &Control)
        .expect("the neutral package retains the genuine Final state input and signature");
    let error = compile(package).expect_err("LocalCompiler cannot prepare this Final");
    let cause: &(dyn Error + 'static) = &error;
    let owner_failure = std::iter::successors(Some(cause), |&cause| cause.source())
        .find_map(|cause| cause.downcast_ref::<FunctionSpecializationFailure>());
    let Some(FunctionSpecializationFailure::Binding(FunctionBindingError::InvalidBinding(detail))) =
        owner_failure
    else {
        panic!("expected a typed phase-qualification failure, got {error:?}");
    };
    assert_eq!(
        detail.as_ref(),
        "approx_distinct stages require fixed legal accuracy"
    );
}
