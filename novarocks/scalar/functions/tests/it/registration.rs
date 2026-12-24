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

use std::{alloc::Layout, cell::Cell, sync::Arc};

use arrow_array::{ArrayRef, Float64Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    CallArgumentUses, CallEffectInput, CheckedCallPreparationFailure, CheckedPureInstallation,
    EngineFunctionCatalog, EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument,
    FunctionArgumentType, FunctionBindingCreationFailure, FunctionBindingError,
    FunctionBindingRequest, FunctionCatalogError, FunctionFailureBehavior, FunctionId,
    FunctionIntrinsicRowError, FunctionKind, FunctionOverloadId, FunctionResultType,
    FunctionSpecializationFailure, FunctionValueType, FunctionVisibility, FunctionVolatility,
    KernelEvaluationControl, KernelFailure, PreparedPureKernel, PureCatalogError,
    PureEngineFunctionCatalog, PureImplementationId, ScalarCallContract, ScalarCallInput,
    SelectedValues,
    authoring::{
        ArgumentControl, CharacterWidth, ComparisonDomain, DecimalResult,
        FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, IntervalPattern,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        render_value_type,
        row::{Double, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
    testkit::{
        CallBinding, CallCase, PreparedCallPair,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    CallEffects, CharacterKind, CharacterType, CompileCheckpoints, CompilePhase, ExpressionUseId,
    TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueSchemaCreation, ValueTypeRef,
    ValueTypeStorageLifetime,
};

use super::scalar_rows::Control;

const NAME: &str = "scalar_author_sample";
const FUNCTION: &str = "builtin.scalar/scalar_author_sample/v1";
const DESCRIPTION: &str = "A sample authored scalar";

struct Sum;

impl RowFunction for Sum {
    type Inputs = (Double, Double);
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        original: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        assert_eq!(original.logical_argument_count, 2);
        assert_eq!(original.arguments.len(), 2);
        assert_eq!(contract.selected().argument_types.len(), 2);
        assert_eq!(contract.result_type().data_type(), &DataType::Float64);
        prepare_checkpoint(control)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (a, b): (Option<f64>, Option<f64>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        Ok(match a.zip(b) {
            Some((a, b)) => RowResult::Value(a + b),
            None => RowResult::Null,
        })
    }
}

fn prepare_checkpoint(control: &dyn PureCompileControl) -> Result<(), KernelFailure> {
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 1)
        .map_err(KernelFailure::CompileControl)
}

struct Batch;
impl novarocks_functions::authoring::BatchAlgorithm for Batch {
    type State = ();
    fn initialize(
        &self,
        _: Option<Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let selection = input.selection();
        control.checkpoint(selection.len() as u32)?;
        let values = Arc::new(Int64Array::from_value(42, selection.len()));
        SelectedValues::try_new(selection, &DataType::Int64, values, Box::new([]))
            .map_err(KernelFailure::from)
    }
}

fn batch() -> ScalarImplementation {
    novarocks_functions::authoring::batch(|_, _, _, control| {
        prepare_checkpoint(control)?;
        Ok(Batch)
    })
}

fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::MayRaise,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::Strict,
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}

fn part(overloads: Vec<ScalarOverload>) -> ScalarPartialDefinition {
    ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name: NAME,
            visibility: FunctionVisibility::Public,
            description: DESCRIPTION,
        },
        overloads,
    }
}

fn overload(signature: Signature, implementation: ScalarImplementation) -> ScalarOverload {
    let implementation_id = match &implementation {
        ScalarImplementation::Row(_) => "test/scalar-author/row/v1",
        ScalarImplementation::Batch(_) => "test/scalar-author/batch/v1",
    };
    ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature,
        effects: effects(),
        implementation,
        implementation_id: PureImplementationId::try_new(implementation_id).unwrap(),
        result_type: None,
        static_row_error: None,
        preimage: None,
        refine_effects: None,
    }
}

fn batch_overload(signature: Signature) -> ScalarOverload {
    overload(signature, batch())
}

fn fixed(input: TypeSpec, result: TypeSpec) -> Signature {
    Signature::new(vec![input], result)
}

fn identity(signature: &Signature) -> FunctionOverloadId {
    FunctionOverloadId::try_new(format!("builtin.scalar/{NAME}/{}", signature.canonical())).unwrap()
}

fn bound(
    parts: impl IntoIterator<Item = (&'static str, ScalarPartialDefinition)>,
) -> EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    for (bundle, part) in parts {
        builder.register_partial_scalar(bundle, part).unwrap();
    }
    builder.seal_bound().unwrap()
}

fn copy_definitions(metadata: &EngineFunctionCatalog) -> EngineFunctionCatalogBuilder {
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        builder.register(definition.clone()).unwrap();
    }
    builder
}

fn installed(metadata: &EngineFunctionCatalog) -> PureEngineFunctionCatalog {
    copy_definitions(metadata)
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap()
}

fn argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

fn result(bound: &novarocks_functions::testkit::BoundCall) -> &FunctionValueType {
    let FunctionResultType::Scalar(value_type) = &bound.selected.result_type else {
        panic!("expected a scalar result");
    };
    value_type
}

fn certify_pair(case: &CallCase<'_>, expected: &FunctionOverloadId) -> PreparedCallPair {
    let bound = case.bind(&Control).unwrap();
    assert_eq!(bound.function_id.as_str(), FUNCTION);
    assert_eq!(&bound.selected.overload, expected);
    let fresh = case.prepare_fresh(&bound, &Control).unwrap();
    let frozen = case
        .prepare_frozen(&bound, fresh.call_contract().effects(), &Control)
        .unwrap();
    PreparedCallPair::try_new(bound, fresh, frozen).unwrap()
}

#[test]
fn preimage_is_bound_to_one_installed_overload_and_its_selected_types() {
    use novarocks_functions::preimage::{Exactness, Projection, Range, Ranges, Value};
    use std::ops::Bound::Unbounded;

    let mut supported = batch_overload(fixed(TypeSpec::Int64, TypeSpec::Int64));
    supported.preimage = Some(|binding| {
        let input = binding.input.clone();
        // This batch author returns 42. Only implement preimages of single
        // points, with a conservative answer for the matching point.
        Ok(Some(binding.bind(false, move |ranges, work| {
            let [point] = ranges.ranges() else {
                return Ok(None);
            };
            let Some(value) = point.single_value() else {
                return Ok(None);
            };
            let (intervals, exactness) = if value == Value::BigInt(42) {
                (
                    vec![Range {
                        low: Unbounded,
                        high: Unbounded,
                    }],
                    Exactness::Conservative,
                )
            } else {
                (vec![], Exactness::Exact)
            };
            Ok(Some(Projection {
                ranges: Ranges::new(input.clone(), intervals, work)?,
                exactness,
            }))
        })))
    });
    let unsupported = batch_overload(fixed(TypeSpec::Date, TypeSpec::Int64));
    let metadata = bound([("test", part(vec![supported, unsupported]))]);
    let catalog = installed(&metadata);
    let lookup = |ty| {
        let args = [argument(FunctionValueType::new(ty, true))];
        let selected = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args)
            .bind(&Control)
            .unwrap();
        let declaration = catalog
            .installed_overload_observed(
                &selected.function_id,
                FunctionKind::Scalar,
                &selected.selected.overload,
                &Control,
            )
            .unwrap();
        (declaration, selected)
    };
    let mut work =
        CompileCheckpoints::try_new(&Control, CompilePhase::FunctionSpecialization).unwrap();
    let (registered, bigint) = lookup(DataType::Int64);
    let (unregistered, date) = lookup(DataType::Date32);
    assert!(
        unregistered
            .bind_preimage(&date.selected, 0, &[], &mut work)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        registered.bind_preimage(&date.selected, 0, &[], &mut work),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
    assert!(matches!(
        registered.bind_preimage(&bigint.selected, 1, &[], &mut work),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
    let bound = registered
        .bind_preimage(&bigint.selected, 0, &[], &mut work)
        .unwrap()
        .unwrap();
    assert!(!bound.total());
    for n in [41, 42] {
        let ranges = Ranges::new(
            result(&bigint).clone(),
            vec![Range::point(Value::BigInt(n))],
            &mut work,
        )
        .unwrap();
        let projection = bound.project(&ranges, &mut work).unwrap().unwrap();
        if n == 41 {
            assert!(projection.ranges.is_empty());
            assert_eq!(projection.exactness, Exactness::Exact);
        } else {
            assert_eq!(
                projection.ranges.ranges(),
                &[Range {
                    low: Unbounded,
                    high: Unbounded
                }]
            );
            assert_eq!(projection.exactness, Exactness::Conservative);
        }
    }
    let unsupported = Ranges::new(result(&bigint).clone(), vec![], &mut work).unwrap();
    assert!(bound.project(&unsupported, &mut work).unwrap().is_none());
    let wrong_type = Ranges::new(
        FunctionValueType::new(DataType::Date32, true),
        vec![],
        &mut work,
    )
    .unwrap();
    assert!(matches!(
        bound.project(&wrong_type, &mut work),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
    work.finish().unwrap();
}

fn without_row_error(
    _: CallEffectInput<'_>,
    mut base: CallEffects,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CallEffects, FunctionBindingError> {
    work.step()?;
    base.own_row_error = FunctionIntrinsicRowError::NoRowError;
    Ok(base)
}

#[test]
fn merged_scalar_runs_row_and_batch_implementations_via_fresh_and_frozen_calls() {
    let row_signature = Signature::new(
        vec![TypeSpec::Float64, TypeSpec::Float64],
        TypeSpec::Float64,
    );
    let batch_signature = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let mut row = overload(
        row_signature.clone(),
        ScalarImplementation::Row(RowKernelFactory::new(Sum)),
    );
    row.refine_effects = Some(without_row_error);
    let mut batch_part = part(vec![batch_overload(batch_signature.clone())]);
    batch_part.overloads[0].may_raise_invocation_data = true;
    batch_part.facts.description = "A whole-batch sample";
    let metadata = bound([
        ("row_bundle", part(vec![row])),
        ("batch_bundle", batch_part),
    ]);
    let catalog = installed(&metadata);
    let [definition] = catalog.metadata().definitions() else {
        panic!("expected one merged definition");
    };
    let declaration = definition.binding_declaration().unwrap();
    assert_eq!(declaration.function_id().as_str(), FUNCTION);
    assert_eq!(declaration.overloads().len(), 2);
    let row_id = identity(&row_signature);
    let batch_id = identity(&batch_signature);
    let public = catalog.public_function_overloads().collect::<Vec<_>>();
    assert_eq!(public.len(), 2);
    for (id, arguments, result_type, description) in [
        (&row_id, "double, double", "double", DESCRIPTION),
        (&batch_id, "bigint", "bigint", "A whole-batch sample"),
    ] {
        let row = public.iter().find(|row| row.overload_id == id).unwrap();
        assert_eq!(row.function_id, declaration.function_id());
        assert_eq!(row.name, NAME);
        assert_eq!(row.argument_types, arguments);
        assert_eq!(row.return_type, result_type);
        assert_eq!(row.description, description);
        assert!(row.deterministic);
    }

    let row_arguments = [
        argument(FunctionValueType::new(DataType::Float64, true)),
        argument(FunctionValueType::new(DataType::Float64, true)),
    ];
    let row_case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &row_arguments);
    let row_pair = certify_pair(&row_case, &row_id);
    assert_eq!(
        row_pair.call_effects().own_row_error,
        FunctionIntrinsicRowError::NoRowError
    );
    let mut stale = row_pair.call_effects().clone();
    stale.own_row_error = FunctionIntrinsicRowError::MayRaise;
    assert!(
        row_case
            .prepare_frozen(row_pair.bound(), &stale, &Control)
            .is_err()
    );
    assert_prepared_capabilities(&catalog, &row_pair, "test/scalar-author/row/v1", true);

    let a: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(1.0),
        None,
        Some(4.5),
        Some(-3.0),
    ]));
    let b: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(2.0),
        Some(3.0),
        Some(1.5),
        Some(2.0),
    ]));
    let sums: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(3.0),
        None,
        Some(6.0),
        Some(-1.0),
    ]));
    let row_runtime = [EvaluatedArgument::Column(&a), EvaluatedArgument::Column(&b)];
    let row_outcomes = [
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
        ExpectedRow::Value,
    ];
    check_scalar(&ScalarCase::new(
        row_case,
        4,
        &row_runtime,
        result(row_pair.bound()),
        Some(&sums),
        &row_outcomes,
    ))
    .unwrap();

    let batch_arguments = [argument(FunctionValueType::new(DataType::Int64, true))];
    let function = FunctionId::try_new(FUNCTION).unwrap();
    let batch_case = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Exact {
            function: &function,
            overload: &batch_id,
        },
        &batch_arguments,
    );
    let batch_pair = certify_pair(&batch_case, &batch_id);
    assert_prepared_capabilities(&catalog, &batch_pair, "test/scalar-author/batch/v1", false);
    // A row-only parent retains the whole-call failure of its child.
    let mut parent = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &row_arguments);
    let novarocks_functions::PureCallPreparation::Scalar { arguments } = &mut parent.preparation
    else {
        unreachable!()
    };
    *arguments = novarocks_functions::ScopedExpressionEffects::primitive(
        arguments.context(),
        batch_pair
            .fresh()
            .effects()
            .for_use(arguments.context())
            .unwrap(),
    );
    let parent_pair = certify_pair(&parent, &row_id);
    for call in [parent_pair.fresh(), parent_pair.frozen()] {
        let effects = call.effects();
        assert!(
            effects
                .for_use(effects.context())
                .unwrap()
                .may_raise_invocation_data
        );
    }
    let input: ArrayRef = Arc::new(Int64Array::from(vec![7, 8, 9, 10]));
    let expected: ArrayRef = Arc::new(Int64Array::from_value(42, 4));
    let batch_runtime = [EvaluatedArgument::Column(&input)];
    let batch_outcomes = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::Value,
    ];
    check_scalar(&ScalarCase::new(
        batch_case,
        4,
        &batch_runtime,
        result(batch_pair.bound()),
        Some(&expected),
        &batch_outcomes,
    ))
    .unwrap();
}

fn assert_prepared_capabilities(
    catalog: &PureEngineFunctionCatalog,
    pair: &PreparedCallPair,
    implementation_id: &str,
    row: bool,
) {
    let bound = pair.bound();
    let overload = catalog
        .installed_overload_observed(
            &bound.function_id,
            bound.kind,
            &bound.selected.overload,
            &Control,
        )
        .unwrap();
    let installation = overload.checked_installation().unwrap();
    assert_eq!(
        installation.support(),
        novarocks_functions::InstallationSupport::RegisteredScalar
    );
    let installed = installation.identity();
    let declared = overload
        .static_scalar_effects_observed(&bound.function_id, &bound.selected, &Control)
        .unwrap();
    assert_eq!(declared.own_effects.may_raise_invocation_data, !row);
    for prepared in [pair.fresh(), pair.frozen()] {
        let effects = prepared.effects();
        assert_eq!(
            effects
                .for_use(effects.context())
                .unwrap()
                .may_raise_invocation_data,
            !row
        );
    }
    assert_eq!(
        installed.implementation.implementation.as_str(),
        implementation_id
    );
    for specialized in [pair.fresh(), pair.frozen()] {
        let PreparedPureKernel::Scalar(prepared) = specialized.prepared() else {
            panic!("expected scalar preparation");
        };
        assert_eq!(prepared.permits_selected_row_reuse(), row);
        assert_eq!(prepared.supports_scalar_broadcast(0), row);
    }
}

fn typed_value(kind: ValueKind, carrier: DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(kind, true, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&carrier, storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}

#[test]
fn authored_candidates_bind_type_and_timestamp_precision_variables() {
    let generic = fixed(TypeSpec::Any("T"), TypeSpec::Any("T"));
    let precision = fixed(TypeSpec::Timestamp("p"), TypeSpec::Timestamp("p"));
    let metadata = bound([(
        "type_bundle",
        part(vec![
            batch_overload(generic.clone()),
            batch_overload(precision.clone()),
        ]),
    )]);
    let catalog = installed(&metadata);
    let argument_types = [argument(FunctionValueType::new(DataType::Int16, true))];
    let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &argument_types);
    let resolved = case.bind(&Control).unwrap();
    assert_eq!(resolved.selected.overload, identity(&generic));
    assert_eq!(result(&resolved).data_type(), &DataType::Int16);

    let function = FunctionId::try_new(FUNCTION).unwrap();
    let precision = identity(&precision);
    for p in [TemporalPrecision::DEFAULT, TemporalPrecision::PICOSECONDS] {
        let timestamp = TemporalType::Timestamp(p);
        let expected = typed_value(ValueKind::Temporal(timestamp), timestamp.carrier());
        let argument_types = [argument(expected.clone())];
        let case = CallCase::scalar(
            NAME,
            &catalog,
            CallBinding::Exact {
                function: &function,
                overload: &precision,
            },
            &argument_types,
        );
        let pair = certify_pair(&case, &precision);
        assert_eq!(result(pair.bound()), &expected);
        let mut stale = (*pair.bound().selected).clone();
        stale.result_type =
            FunctionResultType::Scalar(FunctionValueType::new(DataType::Int64, true));
        let stale = novarocks_functions::testkit::BoundCall {
            function_id: function.clone(),
            kind: FunctionKind::Scalar,
            selected: Arc::new(stale),
        };
        assert!(case.prepare_fresh(&stale, &Control).is_err());
        assert!(
            case.prepare_frozen(&stale, pair.call_effects(), &Control)
                .is_err()
        );
    }
}

fn varchar_signatures() -> (Signature, Signature) {
    (
        fixed(TypeSpec::Utf8, TypeSpec::Int64),
        fixed(
            TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("x")),
            TypeSpec::Int32,
        ),
    )
}

fn char_argument() -> [FunctionArgument; 1] {
    [argument(typed_value(
        ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, 3).unwrap()),
        DataType::Utf8,
    ))]
}

#[test]
fn authored_candidate_order_is_bundle_order_then_author_order() {
    let (unbounded, bounded) = varchar_signatures();
    let actual = char_argument();
    for (first, second) in [(&unbounded, &bounded), (&bounded, &unbounded)] {
        let from_two = bound([
            ("first", part(vec![batch_overload(first.clone())])),
            ("second", part(vec![batch_overload(second.clone())])),
        ]);
        let from_one = bound([(
            "one",
            part(vec![
                batch_overload(first.clone()),
                batch_overload(second.clone()),
            ]),
        )]);
        for metadata in [from_two, from_one] {
            let catalog = installed(&metadata);
            let selected = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &actual)
                .bind(&Control)
                .unwrap();
            assert_eq!(selected.selected.overload, identity(second));
        }
    }
}

#[test]
fn hidden_scalar_installs_without_public_forms_and_requires_trusted_access() {
    let mut hidden = part(vec![batch_overload(fixed(
        TypeSpec::Int64,
        TypeSpec::Int64,
    ))]);
    hidden.facts.visibility = FunctionVisibility::Hidden;
    let metadata = bound([("private", hidden)]);
    let catalog = installed(&metadata);
    assert!(catalog.public_function_overloads().next().is_none());

    let args = [argument(FunctionValueType::new(DataType::Int64, false))];
    let public = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args);
    assert!(matches!(
        public.bind(&Control),
        Err(FunctionBindingError::HiddenFunction)
    ));
    let declaration = metadata.definitions()[0].binding_declaration().unwrap();
    let trusted = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Trusted(declaration.function_id()),
        &args,
    );
    certify_pair(&trusted, &declaration.overloads()[0].identity);
}

#[test]
fn partial_registration_reports_conflicting_bundles_and_complete_definitions() {
    let mut builder = EngineFunctionCatalogBuilder::new();
    let bigint = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let double = fixed(TypeSpec::Float64, TypeSpec::Float64);
    builder
        .register_partial_scalar("first", part(vec![batch_overload(bigint.clone())]))
        .unwrap();

    let mut different = part(vec![batch_overload(double.clone())]);
    different.facts.visibility = FunctionVisibility::Hidden;
    assert!(matches!(
        builder.register_partial_scalar("second", different),
        Err(FunctionCatalogError::ConflictingScalarPart {
            name, first_bundle: "first", second_bundle: "second",
        }) if name.as_ref() == NAME
    ));
    let mut duplicate = batch_overload(bigint.clone());
    duplicate.effects.value_stability = FunctionVolatility::Volatile;
    duplicate.effects.own_row_error = FunctionIntrinsicRowError::NoRowError;
    assert!(matches!(
        builder.register_partial_scalar(
            "second",
            part(vec![batch_overload(double.clone()), duplicate]),
        ),
        Err(FunctionCatalogError::DuplicateScalarPartSignature {
            name, signature, first_bundle: "first", second_bundle: "second",
        }) if name.as_ref() == NAME && signature.as_ref() == bigint.canonical()
    ));
    builder
        .register_partial_scalar("second", part(vec![batch_overload(double.clone())]))
        .unwrap();
    let complete = bound([("complete", part(vec![batch_overload(double)]))]);
    builder.register(complete.definitions()[0].clone()).unwrap();
    let error = FunctionCatalogError::DuplicateDefinition {
        name: NAME.into(),
        kind: FunctionKind::Scalar,
    };
    assert_eq!(builder.finish_partial_scalars(), Err(error.clone()));
    assert_eq!(builder.seal_bound().unwrap_err(), error);
}

fn refusing_result(
    args: &[FunctionValueType],
    _: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    assert_eq!(args[0].data_type(), &DataType::Utf8View);
    Err(FunctionBindingError::InvalidBinding(
        "authored result rejected".into(),
    ))
}

#[test]
fn result_hook_failure_on_an_applicable_candidate_aborts_binding() {
    let (unbounded, bounded) = varchar_signatures();
    let mut refused = batch_overload(unbounded);
    refused.result_type = Some(refusing_result);
    let metadata = bound([
        ("refusing", part(vec![refused])),
        ("later", part(vec![batch_overload(bounded)])),
    ]);
    let catalog = installed(&metadata);
    assert!(matches!(
        CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &char_argument()).bind(&Control),
        Err(FunctionBindingError::InvalidBinding(reason)) if reason.as_ref() == "authored result rejected"
    ));
}

fn invalid_refinement(
    _: CallEffectInput<'_>,
    mut base: CallEffects,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CallEffects, FunctionBindingError> {
    work.step()?;
    base.null_behavior = FunctionNullBehavior::CalledOnNull;
    Ok(base)
}

#[test]
fn checked_preparation_rejects_a_control_changing_refinement() {
    let mut declared = batch_overload(fixed(TypeSpec::Int64, TypeSpec::Int64));
    declared.refine_effects = Some(invalid_refinement);
    let catalog = installed(&bound([("bad_refinement", part(vec![declared]))]));
    let actual = [argument(FunctionValueType::new(DataType::Int64, true))];
    let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &actual);
    let bound = case.bind(&Control).unwrap();
    let error = case.prepare_fresh(&bound, &Control).unwrap_err();
    assert!(matches!(
        error,
        FunctionSpecializationFailure::Binding(FunctionBindingError::InvalidBinding(reason))
            if reason.as_ref() == "invalid effect contract: ControlMismatch"
    ));
}

fn expect_installation_error(
    metadata: &EngineFunctionCatalog,
    entries: impl IntoIterator<Item = CheckedPureInstallation>,
    signature: &Signature,
    expected: &str,
) {
    let error = copy_definitions(metadata)
        .seal_checked_pure(entries)
        .unwrap_err();
    assert!(
        matches!(
            &error,
            PureCatalogError::CheckedInstallationMismatch {
                function, kind: FunctionKind::Scalar, overload, reason,
            } if function.as_str() == FUNCTION && overload == &identity(signature) && *reason == expected
        ),
        "{error:?}"
    );
}

#[test]
fn checked_installations_reject_duplicate_missing_or_inconsistent_overloads() {
    let signature = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let metadata = bound([("normal", part(vec![batch_overload(signature.clone())]))]);
    expect_installation_error(
        &metadata,
        metadata
            .checked_pure_installations()
            .chain(metadata.checked_pure_installations()),
        &signature,
        "duplicate checked installation",
    );
    expect_installation_error(&metadata, [], &signature, "missing checked installation");

    let mut replacement = batch_overload(signature.clone());
    replacement.implementation_id =
        PureImplementationId::try_new("test/scalar-author/different/v1").unwrap();
    let foreign = bound([("different", part(vec![replacement]))]);
    expect_installation_error(
        &metadata,
        foreign.checked_pure_installations(),
        &signature,
        "checked implementation identity, ABI or state format differs from the declaration",
    );
}

fn non_null_result(
    arguments: &[FunctionValueType],
    declared: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    assert!(declared.nullable());
    Ok(ScalarResultType::Declared {
        nullable: arguments[0].nullable(),
    })
}

#[test]
fn frozen_preparation_uses_the_original_schema_creator() {
    let signature = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let mut overload = batch_overload(signature.clone());
    overload.result_type = Some(non_null_result);
    let catalog = installed(&bound([("batch", part(vec![overload]))]));
    let actual = [argument(FunctionValueType::new(DataType::Int64, false))];
    check_schema_creator(&catalog, &signature, &actual);

    let signature = Signature::array_constructor();
    let mut overload = batch_overload(signature.clone());
    overload.effects.null_behavior = FunctionNullBehavior::CalledOnNull;
    let catalog = installed(&bound([("arrays", part(vec![overload]))]));
    check_schema_creator(&catalog, &signature, &actual);
}

fn check_schema_creator(
    catalog: &PureEngineFunctionCatalog,
    signature: &Signature,
    actual: &[FunctionArgument],
) {
    let case = CallCase::scalar(NAME, catalog, CallBinding::User(NAME), actual);
    let pair = certify_pair(&case, &identity(signature));
    let bound = pair.bound();
    assert!(!result(bound).nullable());
    let argument_uses = [Some(ExpressionUseId::new(2))];
    let input = CallEffectInput {
        context: case.context,
        argument_uses: CallArgumentUses::SelectedChannels(&argument_uses),
        function_id: &bound.function_id,
        kind: bound.kind,
        selected: &bound.selected,
        request: case.request,
        environment: case.environment,
        parameters: &case.parameters,
        decimal_overflow_policy: case.decimal_overflow_policy,
        proof_scope: case.proof_scope,
    };
    let prepare = |creation: &mut ValueSchemaCreation<'_, &'static str>| {
        catalog.prepare_frozen_with_creator_in(
            input,
            Arc::clone(&bound.selected),
            pair.call_effects(),
            case.preparation.clone(),
            creation,
            &Control,
        )
    };

    let requests = Cell::new(0);
    let mut request_layout = |layout: Layout| {
        assert!(layout.size() > 0);
        requests.set(requests.get() + 1);
        Ok(())
    };
    let mut observe_opaque = |_| Ok(());
    let mut creation = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut request_layout,
        &mut observe_opaque,
    );
    let prepared = prepare(&mut creation).unwrap();
    assert!(requests.get() > 0);
    assert_eq!(prepared.call_contract(), pair.frozen().call_contract());
    assert_eq!(prepared.implementation(), pair.frozen().implementation());
    assert!(Arc::ptr_eq(
        prepared.call_contract().selected_owner(),
        &bound.selected
    ));

    for failure_at in 1..=requests.get() {
        let mut consumed = 0;
        let mut refuse_layout = |_: Layout| {
            consumed += 1;
            if consumed == failure_at {
                Err("original creator refused")
            } else {
                Ok(())
            }
        };
        let mut creation = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut refuse_layout,
            &mut observe_opaque,
        );
        assert!(matches!(
            prepare(&mut creation),
            Err(CheckedCallPreparationFailure::Binding(
                FunctionBindingCreationFailure::Creator("original creator refused")
            ))
        ));
        assert_eq!(consumed, failure_at);
    }
}

#[test]
fn merged_effects_are_selected_before_type_and_call_refinement() {
    use novarocks_functions::FunctionArgumentEvaluation;
    for split in [true, false] {
        let int = fixed(TypeSpec::Int64, TypeSpec::Int64);
        let double = fixed(TypeSpec::Float64, TypeSpec::Float64);
        let mut integer = batch_overload(int.clone());
        integer.static_row_error = Some(|selected, work| {
            work.step()?;
            assert_eq!(selected.argument_types.len(), 1);
            Ok(FunctionIntrinsicRowError::NoRowError)
        });
        let mut floating = batch_overload(double.clone());
        floating.effects.value_stability = FunctionVolatility::Volatile;
        floating.effects.own_row_error = FunctionIntrinsicRowError::NoRowError;
        floating.effects.argument_control = ArgumentControl::Eager;
        floating.effects.null_behavior = FunctionNullBehavior::CalledOnNull;
        floating.effects.failure_behavior = FunctionFailureBehavior::ReturnsNull;
        let metadata = if split {
            bound([
                ("integer", part(vec![integer])),
                ("double", part(vec![floating])),
            ])
        } else {
            bound([("both", part(vec![integer, floating]))])
        };
        let declaration = metadata.definitions()[0].binding_declaration().unwrap();
        assert_eq!(declaration.volatility(), FunctionVolatility::Volatile);
        let catalog = installed(&metadata);
        for (signature, ty, volatility, error) in [
            (
                int,
                DataType::Int64,
                FunctionVolatility::Immutable,
                FunctionIntrinsicRowError::MayRaise,
            ),
            (
                double,
                DataType::Float64,
                FunctionVolatility::Volatile,
                FunctionIntrinsicRowError::NoRowError,
            ),
        ] {
            let id = identity(&signature);
            let entry = declaration
                .overloads()
                .iter()
                .find(|entry| entry.identity == id)
                .unwrap();
            assert_eq!(entry.semantics.volatility, volatility);
            assert_eq!(entry.semantics.intrinsic_row_error, error);
            let (evaluation, control, nulls, failure) = match ty {
                DataType::Float64 => (
                    FunctionArgumentEvaluation::Eager,
                    ArgumentControl::Eager,
                    FunctionNullBehavior::CalledOnNull,
                    FunctionFailureBehavior::ReturnsNull,
                ),
                _ => (
                    FunctionArgumentEvaluation::ShortCircuit,
                    ArgumentControl::OrderedNull,
                    FunctionNullBehavior::Strict,
                    FunctionFailureBehavior::Propagate,
                ),
            };
            assert_eq!(entry.semantics.argument_evaluation, evaluation);
            assert_eq!(entry.semantics.failure_behavior, failure);
            let args = [argument(FunctionValueType::new(ty, false))];
            let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args);
            let pair = certify_pair(&case, &id);
            let bound = pair.bound();
            let effects = catalog
                .installed_overload_observed(&bound.function_id, bound.kind, &id, &Control)
                .unwrap()
                .static_scalar_effects_observed(&bound.function_id, &bound.selected, &Control)
                .unwrap();
            assert_eq!(effects.own_effects.value_stability, volatility);
            assert!(!effects.own_effects.may_raise_row_error);
            assert_eq!(
                pair.call_effects().own_row_error,
                FunctionIntrinsicRowError::NoRowError
            );
            assert_eq!(pair.call_effects().value_stability, volatility);
            assert_eq!(pair.call_effects().argument_control, control);
            assert_eq!(pair.call_effects().null_behavior, nulls);
            assert_eq!(pair.call_effects().failure_behavior, failure);
        }
    }
}

#[test]
fn neither_types_nor_call_evidence_may_widen_a_row_error_bound() {
    for widen_at_call in [false, true] {
        let mut declared = batch_overload(fixed(TypeSpec::Int64, TypeSpec::Int64));
        if widen_at_call {
            declared.static_row_error = Some(|_, _| Ok(FunctionIntrinsicRowError::NoRowError));
            declared.refine_effects = Some(|_, mut effects, _| {
                effects.own_row_error = FunctionIntrinsicRowError::MayRaise;
                Ok(effects)
            });
        } else {
            declared.effects.own_row_error = FunctionIntrinsicRowError::NoRowError;
            declared.static_row_error = Some(|_, _| Ok(FunctionIntrinsicRowError::MayRaise));
        }
        let catalog = installed(&bound([("invalid", part(vec![declared]))]));
        let args = [argument(FunctionValueType::new(DataType::Int64, true))];
        let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args);
        let bound = case.bind(&Control).unwrap();
        assert!(matches!(
            case.prepare_fresh(&bound, &Control),
            Err(FunctionSpecializationFailure::Binding(
                FunctionBindingError::InvalidBinding(_)
            ))
        ));
    }
}

fn bind_types(
    catalog: &PureEngineFunctionCatalog,
    values: &[FunctionValueType],
) -> Result<novarocks_functions::testkit::BoundCall, FunctionBindingError> {
    let arguments: Vec<_> = values.iter().cloned().map(argument).collect();
    CallCase::scalar(NAME, catalog, CallBinding::User(NAME), &arguments).bind(&Control)
}

fn formal(bound: &novarocks_functions::testkit::BoundCall, index: usize) -> &FunctionValueType {
    let FunctionArgumentType::Value(value) = &bound.selected.argument_types[index] else {
        panic!("expected a scalar argument");
    };
    value
}

fn refuse_operation(
    _: &[FunctionValueType],
    _: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    work.step()?;
    Err(FunctionBindingError::InvalidBinding(
        "operation unavailable".into(),
    ))
}

#[test]
fn operation_availability_is_checked_only_for_the_winner_or_exact_replay() {
    let bigint = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let double = fixed(TypeSpec::Float64, TypeSpec::Float64);
    let inputs = [argument(FunctionValueType::new(DataType::Int32, false))];
    let function = FunctionId::try_new(FUNCTION).unwrap();
    for missing_bigint in [false, true] {
        let require = |s: &Signature, missing| {
            batch_overload(if missing {
                s.clone().with_requirement(refuse_operation)
            } else {
                s.clone()
            })
        };
        let catalog = installed(&bound([
            ("first", part(vec![require(&bigint, missing_bigint)])),
            ("second", part(vec![require(&double, !missing_bigint)])),
        ]));
        let ordinary =
            CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &inputs).bind(&Control);
        if missing_bigint {
            assert!(
                matches!(ordinary, Err(FunctionBindingError::InvalidBinding(message)) if message.as_ref() == "operation unavailable")
            );
        } else {
            assert_eq!(ordinary.unwrap().selected.overload, identity(&bigint));
        }
        for (signature, missing, target) in [
            (&bigint, missing_bigint, DataType::Int64),
            (&double, !missing_bigint, DataType::Float64),
        ] {
            let overload = identity(signature);
            let inputs = [argument(FunctionValueType::new(target, false))];
            let exact = CallCase::scalar(
                NAME,
                &catalog,
                CallBinding::Exact {
                    function: &function,
                    overload: &overload,
                },
                &inputs,
            )
            .bind(&Control);
            if missing {
                assert!(
                    matches!(exact, Err(FunctionBindingError::InvalidBinding(message)) if message.as_ref() == "operation unavailable")
                );
            } else {
                assert_eq!(exact.unwrap().selected.overload, overload);
            }
        }
    }
}

#[test]
fn decimal_arguments_bind_independently_and_publish_a_derived_result() {
    fn derive(
        operands: &[FunctionValueType],
        _: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<ScalarResultType, FunctionBindingError> {
        work.step()?;
        assert_eq!(operands[0].data_type(), &DataType::Decimal128(10, 0));
        assert_eq!(operands[1].data_type(), &DataType::Decimal128(3, 2));
        Ok(ScalarResultType::Decimal128 {
            precision: 13,
            scale: 2,
            nullable: true,
        })
    }
    let signature = Signature::new(
        vec![TypeSpec::Decimal128Of("a"), TypeSpec::Decimal128Of("b")],
        TypeSpec::DecimalResult(DecimalResult::Arithmetic),
    );
    let mut definition = batch_overload(signature.clone());
    definition.result_type = Some(derive);
    let catalog = installed(&bound([("decimal", part(vec![definition]))]));
    let public = catalog.public_function_overloads().next().unwrap();
    assert_eq!(public.argument_types, "decimal(p1,s1), decimal(p2,s2)");
    assert_eq!(public.return_type, "decimal(result_precision,result_scale)");
    let right = FunctionValueType::new(DataType::Decimal128(3, 2), true);
    let selection = bind_types(
        &catalog,
        &[
            FunctionValueType::new(DataType::Int32, false),
            right.clone(),
        ],
    )
    .unwrap();
    assert_eq!(result(&selection).data_type(), &DataType::Decimal128(13, 2));
    assert!(!formal(&selection, 0).nullable());
    let inputs = [argument(formal(&selection, 0).clone()), argument(right)];
    let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &inputs);
    let replay = certify_pair(&case, &identity(&signature));
    assert_eq!(result(replay.bound()), result(&selection));
}

#[test]
fn explicit_logical_identity_is_required_for_wide_integer_operands() {
    use novarocks_scalar_types::ValueLogicalType;
    let wide = fixed(TypeSpec::LargeInt, TypeSpec::LargeInt);
    let catalog = installed(&bound([("wide", part(vec![batch_overload(wide.clone())]))]));
    let bytes = DataType::FixedSizeBinary(16);
    let nominal =
        |domain| FunctionValueType::try_with_logical_type(bytes.clone(), true, domain).unwrap();
    let int = nominal(ValueLogicalType::LargeInt);
    assert_eq!(
        bind_types(&catalog, std::slice::from_ref(&int))
            .unwrap()
            .selected
            .overload,
        identity(&wide)
    );
    for refused in [
        FunctionValueType::new(DataType::Null, true),
        FunctionValueType::new(DataType::Int64, false),
        nominal(ValueLogicalType::Uuid),
        FunctionValueType::new(bytes, true),
    ] {
        assert!(matches!(
            bind_types(&catalog, &[refused]),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn equality_preserves_signed_array_layouts_and_does_not_grant_ordering() {
    use arrow_schema::Field;
    let array = |name: &str, ty, nullable| {
        FunctionValueType::new(
            DataType::List(Arc::new(Field::new(name, ty, true))),
            nullable,
        )
    };
    let inputs = [
        array("narrow", DataType::Int8, false),
        array("wide", DataType::Int64, true),
    ];
    for domain in [
        ComparisonDomain::Equality,
        ComparisonDomain::Ordering,
        ComparisonDomain::Identity,
        ComparisonDomain::FloatEquality,
    ] {
        let signature =
            Signature::comparison(domain).with_requirement(|_, _, work| Ok(work.step()?));
        let catalog = installed(&bound([(
            "comparison",
            part(vec![batch_overload(signature)]),
        )]));
        let selected = bind_types(&catalog, &inputs);
        match domain {
            ComparisonDomain::Equality => {
                let selected = selected.unwrap();
                assert_eq!(formal(&selected, 0), &inputs[0]);
                assert_eq!(formal(&selected, 1), &inputs[1]);
            }
            ComparisonDomain::Identity => {
                let selected = selected.unwrap();
                assert_eq!(
                    formal(&selected, 0).data_type(),
                    formal(&selected, 1).data_type()
                );
                assert!(!formal(&selected, 0).nullable());
                assert!(formal(&selected, 1).nullable());
            }
            _ => assert!(matches!(
                selected,
                Err(FunctionBindingError::NoMatchingOverload)
            )),
        }
    }
    let signature = Signature::variadic(vec![TypeSpec::Extrema("E")], TypeSpec::Any("E"));
    let catalog = installed(&bound([("extrema", part(vec![batch_overload(signature)]))]));
    assert!(matches!(
        bind_types(&catalog, &[]),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
    assert!(bind_types(&catalog, &inputs).is_ok());
    let single = bind_types(&catalog, &inputs[..1]).unwrap();
    assert_eq!(result(&single), &inputs[0]);
    let unknown = FunctionValueType::new(DataType::Null, true);
    let nulls = bind_types(&catalog, &[unknown.clone(), unknown.clone()]).unwrap();
    assert_eq!(result(&nulls), &unknown);
    let mixed = bind_types(
        &catalog,
        &[
            unknown,
            FunctionValueType::new(DataType::Int16, true),
            FunctionValueType::new(DataType::Int64, false),
        ],
    )
    .unwrap();
    assert_eq!(result(&mixed).data_type(), &DataType::Int64);
    assert!(formal(&mixed, 0).nullable());
    assert!(!formal(&mixed, 2).nullable());
}

#[test]
fn interval_shift_and_scale_use_distinct_formals_on_replay() {
    use novarocks_scalar_types::{IntervalField::*, IntervalQualifier, TemporalPrecision as P};
    let delta = TypeSpec::Interval(IntervalPattern::DayTime, "i");
    let scale = Signature::new(vec![delta.clone(), TypeSpec::Float64], delta);
    let shift = Signature::new(
        vec![
            TypeSpec::Date,
            TypeSpec::Interval(IntervalPattern::DayToSecond, "i"),
        ],
        TypeSpec::Date,
    );
    let catalog = installed(&bound([(
        "time",
        part(vec![
            batch_overload(scale.clone()),
            batch_overload(shift.clone()),
        ]),
    )]));
    let day =
        TemporalType::Interval(IntervalQualifier::new(Day, Day, 4, P::WHOLE_SECONDS).unwrap());
    let day = typed_value(ValueKind::Temporal(day), day.carrier());
    for factor in [DataType::Null, DataType::Int32, DataType::Decimal128(2, 1)] {
        let selected = bind_types(
            &catalog,
            &[day.clone(), FunctionValueType::new(factor, true)],
        )
        .unwrap();
        assert_eq!(formal(&selected, 0), &day);
        assert_eq!(formal(&selected, 1).data_type(), &DataType::Float64);
        assert_eq!(result(&selected), &day);
        let inputs = [
            argument(day.clone()),
            argument(formal(&selected, 1).clone()),
        ];
        certify_pair(
            &CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &inputs),
            &identity(&scale),
        );
    }
    let date = FunctionValueType::new(DataType::Date32, false);
    let selected = bind_types(&catalog, &[date.clone(), day]).unwrap();
    assert_eq!(
        render_value_type(formal(&selected, 1)),
        "interval day(4) to second(0)"
    );
    let inputs = [argument(date), argument(formal(&selected, 1).clone())];
    certify_pair(
        &CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &inputs),
        &identity(&shift),
    );
}

#[test]
fn decimal_variable_specificity_and_null_instantiation_are_independent_of_order() {
    use TypeSpec::{Decimal128Of, Float32, Float64, Int8, Int32};
    let decimal = Decimal128Of("D");
    let null = FunctionValueType::new(DataType::Null, true);
    for include_integer in [false, true] {
        for reverse in [false, true] {
            let mut forms = vec![
                batch_overload(fixed(Float32, Float32)),
                batch_overload(fixed(Float64, Float64)),
            ];
            if include_integer {
                forms.push(batch_overload(fixed(Int8, Int8)));
            }
            let mut integral = batch_overload(fixed(
                decimal.clone(),
                TypeSpec::DecimalResult(DecimalResult::Integral),
            ));
            integral.result_type = Some(|_, _, _| {
                Ok(ScalarResultType::Decimal128 {
                    precision: 1,
                    scale: 0,
                    nullable: true,
                })
            });
            let mut rescaled = batch_overload(Signature::new(
                vec![decimal.clone(), Int32],
                TypeSpec::DecimalResult(DecimalResult::Rescaled),
            ));
            rescaled.result_type = Some(|_, _, _| {
                Ok(ScalarResultType::Decimal128 {
                    precision: 4,
                    scale: 2,
                    nullable: true,
                })
            });
            forms.extend([integral, rescaled]);
            if reverse {
                forms.reverse();
            }
            let catalog = installed(&bound([("numeric", part(forms))]));
            let selected = bind_types(&catalog, std::slice::from_ref(&null)).unwrap();
            assert_eq!(
                formal(&selected, 0).data_type(),
                &if include_integer {
                    DataType::Int8
                } else {
                    DataType::Decimal128(1, 0)
                }
            );
            for (source, precision) in [
                (DataType::Int16, 5),
                (DataType::Int32, 10),
                (DataType::Int64, 19),
            ] {
                let selected =
                    bind_types(&catalog, &[FunctionValueType::new(source, false)]).unwrap();
                assert_eq!(
                    formal(&selected, 0).data_type(),
                    &DataType::Decimal128(precision, 0)
                );
            }
            let value = FunctionValueType::new(DataType::Decimal128(3, 2), false);
            let selected = bind_types(
                &catalog,
                &[value.clone(), FunctionValueType::new(DataType::Int16, true)],
            )
            .unwrap();
            assert_eq!(formal(&selected, 1).data_type(), &DataType::Int32);
            assert_eq!(result(&selected).data_type(), &DataType::Decimal128(4, 2));
            assert!(matches!(
                bind_types(
                    &catalog,
                    &[value, FunctionValueType::new(DataType::Int64, true)]
                ),
                Err(FunctionBindingError::NoMatchingOverload)
            ));
            assert!(matches!(
                bind_types(
                    &catalog,
                    &[FunctionValueType::new(DataType::Decimal128(3, -1), false)]
                ),
                Err(FunctionBindingError::NoMatchingOverload)
            ));
            for (args, ret) in [
                ("decimal(p,s)", "decimal(rp,0)"),
                ("decimal(p,s), integer", "decimal(rp,s)"),
            ] {
                assert!(
                    catalog
                        .public_function_overloads()
                        .any(|row| row.argument_types == args && row.return_type == ret)
                );
            }
        }
    }
}

#[test]
fn unknown_tie_compares_the_realized_temporal_results_and_full_precision() {
    use novarocks_scalar_types::TemporalPrecision as P;
    let day = TypeSpec::Interval(IntervalPattern::DayToSecond, "i");
    let year = TypeSpec::Interval(IntervalPattern::YearToMonth, "i");
    let stamp = TypeSpec::Timestamp("p");
    let mut shift = batch_overload(Signature::new(vec![stamp.clone(), day], stamp.clone()));
    shift.result_type = Some(|args, _, work| {
        work.step()?;
        let precision = args[0]
            .value_type()
            .temporal()
            .unwrap()
            .precision()
            .max(args[1].value_type().temporal().unwrap().precision());
        Ok(ScalarResultType::Temporal {
            ty: TemporalType::Timestamp(precision),
            nullable: true,
        })
    });
    let year_shift = batch_overload(Signature::new(vec![stamp.clone(), year], stamp));
    let catalog = installed(&bound([("shifts", part(vec![shift, year_shift]))]));
    let bind = |p| {
        let ty = TemporalType::Timestamp(p);
        bind_types(
            &catalog,
            &[
                typed_value(ValueKind::Temporal(ty), ty.carrier()),
                FunctionValueType::new(DataType::Null, true),
            ],
        )
    };
    let FunctionBindingError::AmbiguousOverload {
        arguments,
        candidates,
    } = bind(P::DEFAULT).unwrap_err()
    else {
        panic!("the two result precisions must not tie")
    };
    assert_eq!(&*arguments, &["timestamp(3)", "unknown"]);
    assert_eq!(
        &*candidates,
        &[
            "(timestamp(3), interval day(9) to second(6)) -> timestamp(6)",
            "(timestamp(3), interval year(9) to month) -> timestamp(3)",
        ]
    );
    assert_eq!(
        render_value_type(result(&bind(P::MICROSECONDS).unwrap())),
        "timestamp(6)"
    );
}

#[test]
fn complete_type_names_preserve_nested_fields_and_observe_cancellation() {
    use arrow_schema::Field;
    use novarocks_functions::authoring::write_type_name;
    let ty = FunctionValueType::new(
        DataType::Struct(vec![Field::new("a\"b", DataType::Int64, true)].into()),
        true,
    );
    let mut name = String::new();
    let mut remaining = 2;
    let status = write_type_name(ty.value_type(), &mut name, || {
        if remaining == 0 {
            return Err("cancelled");
        }
        remaining -= 1;
        Ok(())
    });
    assert_eq!(status, Err("cancelled"));
    assert_eq!(render_value_type(&ty), r#"row("a""b" bigint)"#);
}

#[test]
fn temporal_difference_uses_the_selected_precision_without_an_interval_argument() {
    use novarocks_scalar_types::TemporalPrecision as P;
    let signature = Signature::new(
        vec![TypeSpec::Timestamp("p"); 2],
        TypeSpec::IntervalDifference("p"),
    );
    let catalog = installed(&bound([(
        "difference",
        part(vec![batch_overload(signature.clone())]),
    )]));
    for (precision, expected) in [
        (P::DEFAULT, "interval day(9) to second(6)"),
        (P::PICOSECONDS, "interval day(9) to second(12)"),
    ] {
        let input = |p| {
            let ty = TemporalType::Timestamp(p);
            typed_value(ValueKind::Temporal(ty), ty.carrier())
        };
        let selected = bind_types(&catalog, &[input(P::DEFAULT), input(precision)]).unwrap();
        assert_eq!(formal(&selected, 0), formal(&selected, 1));
        assert_eq!(render_value_type(result(&selected)), expected);
        let inputs = [
            argument(formal(&selected, 0).clone()),
            argument(formal(&selected, 1).clone()),
        ];
        certify_pair(
            &CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &inputs),
            &identity(&signature),
        );
    }
    let invalid = Signature::new(
        vec![TypeSpec::Time("p"); 2],
        TypeSpec::IntervalDifference("q"),
    );
    assert!(
        EngineFunctionCatalogBuilder::new()
            .register_partial_scalar("invalid", part(vec![batch_overload(invalid)]),)
            .is_err()
    );
}

#[test]
fn authored_lists_choose_the_complete_common_item_before_restoring_required_roots() {
    use arrow_schema::Field;
    let list = |ty, required: bool, large: bool| {
        let item = Arc::new(Field::new("coord", ty, !required));
        if large {
            DataType::LargeList(item)
        } else {
            DataType::List(item)
        }
    };
    let array = |ty| FunctionValueType::new(ty, false);
    let variable = TypeSpec::List(Box::new(TypeSpec::Any("T")));
    let text = TypeSpec::List(Box::new(TypeSpec::Utf8));
    for spec in [text, variable.clone()] {
        let catalog = installed(&bound([(
            "unary",
            part(vec![batch_overload(fixed(spec.clone(), spec))]),
        )]));
        let source = array(list(DataType::Utf8, true, false));
        let selected = bind_types(&catalog, &[source]).unwrap();
        let target = array(list(DataType::Utf8View, false, false));
        assert_eq!(formal(&selected, 0), &target);
        assert_eq!(result(&selected).data_type(), target.data_type());
        let DataType::List(field) = formal(&selected, 0).data_type() else {
            unreachable!()
        };
        assert_eq!(field.name(), "item");
    }
    let signature = Signature::new(vec![variable.clone(); 2], variable);
    let catalog = installed(&bound([("pair", part(vec![batch_overload(signature)]))]));
    for (leaves, view) in [
        (
            [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View],
            DataType::Utf8View,
        ),
        (
            [
                DataType::Binary,
                DataType::LargeBinary,
                DataType::BinaryView,
            ],
            DataType::BinaryView,
        ),
    ] {
        for left in &leaves {
            for right in &leaves {
                for (l, r) in [(true, true), (true, false), (false, true), (false, false)] {
                    let a = array(list(left.clone(), false, l));
                    let b = array(list(right.clone(), false, r));
                    let check = |a: &FunctionValueType, b: &FunctionValueType| {
                        let selected = bind_types(&catalog, &[a.clone(), b.clone()]).unwrap();
                        let expected = array(list(view.clone(), false, l || r));
                        assert_eq!(formal(&selected, 0), &expected);
                        assert_eq!(formal(&selected, 1), &expected);
                        assert_eq!(result(&selected).data_type(), expected.data_type());
                    };
                    check(&a, &b);
                    if left == right && l == r {
                        check(&a, &a);
                    }
                }
            }
        }
    }
    let nested = |required| array(list(list(DataType::Int32, required, false), false, false));
    for args in [[nested(true), nested(false)], [nested(false), nested(true)]] {
        let selected = bind_types(&catalog, &args).unwrap();
        for index in 0..2 {
            assert_eq!(formal(&selected, index), &nested(false));
        }
    }
    let named = |ty| {
        array(list(
            DataType::Struct(vec![Field::new("city", ty, false)].into()),
            false,
            false,
        ))
    };
    let selected = bind_types(
        &catalog,
        &[named(DataType::Utf8), named(DataType::Utf8View)],
    )
    .unwrap();
    assert_eq!(formal(&selected, 0), &named(DataType::Utf8View));
}

#[test]
fn array_overloads_preserve_only_the_copyable_formals() {
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    fn check(
        template: TypeSpec,
        sources: &[FunctionValueType],
        targets: &[FunctionValueType],
        output: DataType,
    ) {
        let signature = Signature::new(vec![template.clone(); sources.len()], template);
        let catalog = installed(&bound([(
            "arrays",
            part(vec![batch_overload(signature.clone())]),
        )]));
        let raw = sources.iter().cloned().map(argument).collect::<Vec<_>>();
        let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &raw);
        let chosen = case.bind(&Control).unwrap();
        assert_eq!(chosen.selected.overload, identity(&signature));
        assert_eq!(result(&chosen), &FunctionValueType::new(output, true));
        assert_eq!(
            &*chosen.selected.argument_types,
            targets
                .iter()
                .cloned()
                .map(FunctionArgumentType::Value)
                .collect::<Vec<_>>()
        );
        let exact = CallBinding::Exact {
            function: &chosen.function_id,
            overload: &chosen.selected.overload,
        };
        let converted = targets.iter().cloned().map(argument).collect::<Vec<_>>();
        let selected = CallCase::scalar(NAME, &catalog, exact, &converted);
        let pair = certify_pair(&selected, &identity(&signature));
        assert_eq!(pair.bound().selected, chosen.selected);
    }
    let list = |ty, n| DataType::List(Arc::new(arrow_schema::Field::new_list_field(ty, n)));
    let ty = |dt| FunctionValueType::new(dt, false);
    let shared = TypeSpec::List(Box::new(TypeSpec::Any("T")));
    let doubles = list(DataType::Float64, true);
    let required = ty(list(DataType::Float64, false));
    check(
        shared.clone(),
        std::slice::from_ref(&required),
        std::slice::from_ref(&required),
        doubles.clone(),
    );
    for dt in [DataType::Float64, DataType::Float32, DataType::Int32] {
        check(
            TypeSpec::List(Box::new(TypeSpec::Float64)),
            &[ty(list(dt, false))],
            &[ty(doubles.clone())],
            doubles.clone(),
        );
    }
    let binary = ty(list(list(DataType::Binary, true), true));
    let view = FunctionValueType::try_from_typed_binding(
        binary
            .typed_binding()
            .with_ordinary_execution_layout(ValueTypeStorageLifetime::pure())
            .unwrap(),
    )
    .unwrap();
    let independent = ty(list(list(DataType::BinaryView, true), true));
    assert!(view.value_type().shares_storage(binary.value_type()));
    assert!(!independent.value_type().shares_storage(binary.value_type()));
    for (a, b) in [
        (
            ty(list(list(DataType::Int32, false), true)),
            ty(list(list(DataType::Int32, true), true)),
        ),
        (
            ty(list(DataType::Utf8, true)),
            ty(list(DataType::Utf8View, true)),
        ),
        (binary.clone(), view),
        (binary, independent),
    ] {
        for raw in [[a.clone(), b.clone()], [b.clone(), a]] {
            check(
                shared.clone(),
                &raw,
                &[b.clone(), b.clone()],
                b.data_type().clone(),
            );
        }
    }
}

fn exact_metadata(
    patterns: &[novarocks_functions::authoring::ExactPattern],
) -> EngineFunctionCatalog {
    exact_metadata_with(patterns, batch)
}

fn exact_metadata_with(
    patterns: &[novarocks_functions::authoring::ExactPattern],
    implementation: impl Fn() -> ScalarImplementation,
) -> EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    let facts = ScalarFunctionFacts {
        name: patterns[0].name(),
        visibility: FunctionVisibility::Hidden,
        description: DESCRIPTION,
    };
    let overloads = patterns
        .iter()
        .copied()
        .map(|signature| {
            let mut effects = effects();
            effects.environment_dependencies = signature.dependencies().into();
            effects.argument_control = ArgumentControl::Eager;
            ScalarOverload {
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                signature,
                effects,
                implementation: implementation(),
                implementation_id: PureImplementationId::try_new("test/exact-batch/v1").unwrap(),
                result_type: None,
                static_row_error: None,
                preimage: None,
                refine_effects: None,
            }
        })
        .collect();
    builder
        .register_partial_scalar("exact", ScalarPartialDefinition { facts, overloads })
        .unwrap();
    builder.seal_bound().unwrap()
}

#[test]
fn exact_conversion_keeps_the_requested_purpose_target_and_control_prefix() {
    use novarocks_functions::{
        authoring::ExactPattern,
        testkit::{CompileRecorder, Injection},
        value_conversion::Conversion,
    };
    use novarocks_scalar_types::CompileControlError;
    let ordinary = ExactPattern::Conversion(Conversion::Temporal);
    let safe = ExactPattern::Conversion(Conversion::TryTemporal);
    let metadata = exact_metadata(&[safe, ordinary]);
    let catalogue = installed(&metadata);
    let function = metadata.definitions()[0]
        .binding_declaration()
        .unwrap()
        .function_id();
    let args = [argument(FunctionValueType::new(DataType::Date32, false))];
    let ty = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
    let target = typed_value(ValueKind::Temporal(ty), ty.carrier());
    let mut case = CallCase::scalar(
        ordinary.name(),
        &catalogue,
        CallBinding::Trusted(function),
        &args,
    );
    assert!(case.bind(&Control).is_err());
    case.request.expected_result_type = Some(&target);
    assert_eq!(
        case.bind(&Control).unwrap().selected.overload,
        ordinary.identity().unwrap()
    );
    assert_ne!(ordinary.identity().unwrap(), safe.identity().unwrap());
    for pattern in [ordinary, safe] {
        let id = pattern.identity().unwrap();
        let selected = pattern.resolve(&metadata, case.request, &Control).unwrap();
        assert_eq!(selected.selected.overload, id);
        let mut exact = CallCase::scalar(
            pattern.name(),
            &catalogue,
            CallBinding::Exact {
                function,
                overload: &id,
            },
            &args,
        );
        exact.request = case.request;
        let bound = exact.bind(&Control).unwrap();
        assert_eq!(result(&bound), &target);
        let fresh = exact.prepare_fresh(&bound, &Control).unwrap();
        exact
            .prepare_frozen(&bound, fresh.call_contract().effects(), &Control)
            .unwrap();
        let baseline = CompileRecorder::new(None);
        let mut request_layout = |_: std::alloc::Layout| Ok::<_, &'static str>(());
        let mut observe = |_| Ok(());
        let mut creator = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut request_layout,
            &mut observe,
        );
        metadata
            .validate_frozen_selection_with_creator_in(
                function,
                FunctionKind::Scalar,
                &bound.selected,
                exact.request,
                &mut creator,
                &baseline,
            )
            .unwrap();
        let trace = baseline.snapshot();
        assert!(trace.violation.is_none() && !trace.events.is_empty());
        for position in trace.injectable_positions() {
            let refusal = CompileRecorder::new(Some(Injection {
                position,
                cause: CompileControlError::ResourceExhausted,
            }));
            assert!(matches!(
                metadata.validate_frozen_selection_with_creator_in(
                    function,
                    FunctionKind::Scalar,
                    &bound.selected,
                    exact.request,
                    &mut creator,
                    &refusal
                ),
                Err(FunctionBindingCreationFailure::Binding(
                    FunctionBindingError::Control(CompileControlError::ResourceExhausted)
                ))
            ));
            assert_eq!(refusal.snapshot().events, trace.events[..position]);
        }
        exact.request.logical_argument_count = 0;
        assert!(exact.bind(&Control).is_err());
        exact.request.logical_argument_count = 1;
        let wrong = FunctionValueType::new(DataType::Boolean, true);
        exact.request.expected_result_type = Some(&wrong);
        assert!(exact.bind(&Control).is_err());
        assert!(
            metadata
                .validate_frozen_selection(
                    function,
                    FunctionKind::Scalar,
                    &bound.selected,
                    exact.request,
                    &Control
                )
                .is_err()
        );
    }
    let only_safe = exact_metadata(&[safe]);
    assert!(
        only_safe
            .resolve_bound_trusted(safe.name(), FunctionKind::Scalar, case.request, &Control)
            .is_err()
    );
}

#[test]
fn clock_calls_check_the_selected_result_and_the_original_frozen_references() {
    use novarocks_functions::authoring::{ExactPattern, TemporalSyntax};
    use novarocks_scalar_types::{
        SemanticParameterId, SemanticParameterRef as Ref, SemanticParameterValue as Value,
        SemanticParameters, StatementStartUtc, TimeZoneKey,
    };
    let date = ExactPattern::Syntax(TemporalSyntax::CurrentDate);
    let stamp = ExactPattern::Syntax(TemporalSyntax::CurrentTimestamp);
    let metadata = exact_metadata(&[date, stamp]);
    let catalogue = installed(&metadata);
    let function = metadata.definitions()[0]
        .binding_declaration()
        .unwrap()
        .function_id();
    let start = Ref::STATEMENT_START;
    let zone = Ref::STATEMENT_TIME_ZONE;
    let extra = SemanticParameterId::new(123);
    let parameters = SemanticParameters::try_new([
        (
            start.id,
            Value::StatementStartUtc(StatementStartUtc::try_new(1000, 1).unwrap()),
        ),
        (zone.id, Value::TimeZone(TimeZoneKey::UTC)),
        (extra, Value::TimeZone(TimeZoneKey::UTC)),
    ])
    .unwrap();
    let id = date.identity().unwrap();
    let mut case = CallCase::scalar(
        date.name(),
        &catalogue,
        CallBinding::Exact {
            function,
            overload: &id,
        },
        &[],
    );
    let target = FunctionValueType::new(DataType::Date32, false);
    case.request.expected_result_type = Some(&target);
    assert!(stamp.resolve(&metadata, case.request, &Control).is_err());
    let ty = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let other = typed_value(ValueKind::Temporal(ty), ty.carrier())
        .with_nullable(false)
        .unwrap();
    let other_request = FunctionBindingRequest {
        expected_result_type: Some(&other),
        ..case.request
    };
    assert!(date.resolve(&metadata, other_request, &Control).is_err());
    assert_eq!(
        stamp
            .resolve(&metadata, other_request, &Control)
            .unwrap()
            .selected
            .overload,
        stamp.identity().unwrap()
    );
    let bound = case.bind(&Control).unwrap();
    case.parameters = std::borrow::Cow::Borrowed(&parameters);
    let valid = [start, zone];
    case.environment = &valid;
    let fresh = case.prepare_fresh(&bound, &Control).unwrap();
    let effects = fresh.call_contract().effects();
    assert_eq!(effects.environment.as_ref(), &valid);
    case.prepare_frozen(&bound, effects, &Control).unwrap();
    let invalid = [
        vec![],
        vec![zone],
        vec![start, start],
        vec![start, zone, zone],
        vec![
            Ref {
                id: zone.id,
                ..start
            },
            zone,
        ],
        vec![
            start,
            Ref {
                id: SemanticParameterId::new(876),
                ..zone
            },
        ],
    ];
    for environment in &invalid {
        case.environment = environment;
        assert!(case.prepare_fresh(&bound, &Control).is_err());
        assert!(case.prepare_frozen(&bound, effects, &Control).is_err());
    }
}

mod ordinary;

#[test]
fn exact_replay_checks_the_logical_domain_even_when_both_carriers_match() {
    use novarocks_functions::{
        FunctionBindingSelection, ValueLogicalType, authoring::ExactPattern::Conversion as Pattern,
        value_conversion::Conversion::*,
    };
    use novarocks_scalar_types::{
        FunctionArgumentTypes, IntervalField::*, IntervalQualifier, ValueField,
    };
    let metadata = exact_metadata(&[
        Pattern(SignedLargeInt),
        Pattern(LargeIntSigned),
        Pattern(OpaqueBinary),
    ]);
    let function = metadata.definitions()[0]
        .binding_declaration()
        .unwrap()
        .function_id();
    let check = |op, source: &FunctionValueType, target: &FunctionValueType, valid: bool| {
        let arguments = [argument(source.clone())];
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: 1,
            expected_result_type: Some(target),
        };
        let pattern = Pattern(op);
        let selected = FunctionBindingSelection {
            overload: pattern.identity().unwrap(),
            argument_types: FunctionArgumentTypes::from_pure_boxed(Box::new([
                FunctionArgumentType::Value(source.clone()),
            ])),
            result_type: FunctionResultType::Scalar(target.clone()),
            aggregate: None,
        };
        let automatic =
            metadata.resolve_bound_trusted(pattern.name(), FunctionKind::Scalar, request, &Control);
        let explicit = pattern.resolve(&metadata, request, &Control);
        let replay = metadata.validate_frozen_selection(
            function,
            FunctionKind::Scalar,
            &selected,
            request,
            &Control,
        );
        if valid {
            assert_eq!(automatic.unwrap().selected, selected);
            assert_eq!(explicit.unwrap().selected, selected);
            replay.unwrap();
        } else {
            assert!(matches!(
                automatic,
                Err(FunctionBindingError::NoMatchingOverload)
            ));
            assert!(explicit.is_err());
            assert!(matches!(
                replay,
                Err(FunctionBindingError::InvalidBinding(_))
            ));
        }
    };
    let large = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let whole = TemporalPrecision::WHOLE_SECONDS;
    for ty in [
        TemporalType::Time(whole),
        TemporalType::Interval(IntervalQualifier::new(Year, Month, 2, whole).unwrap()),
        TemporalType::Interval(
            IntervalQualifier::new(Day, Second, 2, TemporalPrecision::MICROSECONDS).unwrap(),
        ),
    ] {
        let integer = FunctionValueType::new(ty.carrier(), true);
        let temporal = typed_value(ValueKind::Temporal(ty), ty.carrier());
        for (port, valid) in [(&integer, true), (&temporal, false)] {
            check(SignedLargeInt, port, &large, valid);
            check(LargeIntSigned, &large, port, valid);
        }
    }
    let row = |first, second| {
        let storage = ValueTypeStorageLifetime::pure();
        let field = |name, kind| {
            ValueField::new(
                name,
                ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
                storage.clone(),
            )
        };
        typed_value(
            ValueKind::Struct(Box::new([field("x", first), field("t", second)])),
            DataType::Struct(
                vec![
                    arrow_schema::Field::new("x", DataType::Binary, true),
                    arrow_schema::Field::new("t", DataType::Int64, true),
                ]
                .into(),
            ),
        )
    };
    let integer = ValueKind::Scalar(DataType::Int64);
    let source = row(
        ValueKind::Nominal(ValueLogicalType::Percentile),
        integer.clone(),
    );
    check(
        OpaqueBinary,
        &source,
        &row(ValueKind::Binary, integer),
        true,
    );
    check(
        OpaqueBinary,
        &source,
        &row(
            ValueKind::Binary,
            ValueKind::Temporal(TemporalType::Time(whole)),
        ),
        false,
    );
}

mod collections {
    use super::*;
    use arrow_schema::Field;
    use novarocks_functions::authoring::{NestedOperation as Op, TypePath, TypeStep::*};
    use novarocks_scalar_types::{IntervalField::*, IntervalQualifier, ValueLogicalType};

    fn catalogue(signatures: &[Signature]) -> PureEngineFunctionCatalog {
        installed(&bound([(
            "collections",
            part(signatures.iter().cloned().map(batch_overload).collect()),
        )]))
    }

    // The exact and preparation interfaces consume the expressions after the
    // selected conversions, including each original argument's root nullability.
    fn replay(
        catalog: &PureEngineFunctionCatalog,
        chosen: &novarocks_functions::testkit::BoundCall,
    ) {
        let converted: Vec<_> = (0..chosen.selected.argument_types.len())
            .map(|i| argument(formal(chosen, i).clone()))
            .collect();
        let exact = CallBinding::Exact {
            function: &chosen.function_id,
            overload: &chosen.selected.overload,
        };
        let mut case = CallCase::scalar(NAME, catalog, exact, &converted);
        case.request.expected_result_type = Some(result(chosen));
        let pair = certify_pair(&case, &chosen.selected.overload);
        assert_eq!(pair.bound().selected, chosen.selected);
    }

    fn list(item: &FunctionValueType, nullable: bool) -> FunctionValueType {
        typed_value(
            ValueKind::List(item.value_type().clone()),
            DataType::List(Arc::new(Field::new(
                "item",
                item.data_type().clone(),
                item.nullable(),
            ))),
        )
        .with_nullable(nullable)
        .unwrap()
    }

    fn nominal(domain: ValueLogicalType) -> FunctionValueType {
        FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, domain).unwrap()
    }

    fn unknown() -> FunctionValueType {
        FunctionValueType::new(DataType::Null, true)
    }

    #[test]
    fn array_constructor_preserves_original_row_names_and_root_nullability() {
        let signature = Signature::array_constructor();
        let mut overload = batch_overload(signature.clone());
        overload.effects.null_behavior = FunctionNullBehavior::CalledOnNull;
        let catalog = installed(&bound([("arrays", part(vec![overload]))]));
        let public = catalog.public_function_overloads().next().unwrap();
        assert_eq!(public.argument_types, "T...");
        assert_eq!(public.return_type, "array(T)");
        let outer = FunctionValueType::new(DataType::Utf8, false);
        let mut empty = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &[]);
        empty.request.expected_result_type = Some(&outer);
        let empty = empty.bind(&Control).unwrap();
        assert_eq!(result(&empty), &list(&unknown(), false));
        replay(&catalog, &empty);
        let row = |name: &str, nullable| {
            FunctionValueType::new(
                DataType::Struct(vec![Field::new(name, DataType::Int32, false)].into()),
                nullable,
            )
        };
        let inputs = [row("QuotedField", false), row("QuotedField", true)];
        let selected = bind_types(&catalog, &inputs).unwrap();
        assert_eq!(formal(&selected, 0), &inputs[0]);
        assert_eq!(formal(&selected, 1), &inputs[1]);
        assert_eq!(result(&selected), &list(&inputs[1], false));
        replay(&catalog, &selected);
        let bad = [argument(inputs[0].clone()), argument(row("other", true))];
        for binding in [
            CallBinding::User(NAME),
            CallBinding::Exact {
                function: &selected.function_id,
                overload: &selected.selected.overload,
            },
        ] {
            let case = CallCase::scalar(NAME, &catalog, binding, &bad);
            assert!(
                matches!(case.bind(&Control), Err(FunctionBindingError::UnavailableImplementation(id)) if id == identity(&signature))
            );
        }
        assert!(matches!(
            bind_types(&catalog, &[FunctionValueType::new(DataType::Null, false)]),
            Err(FunctionBindingError::InvalidBinding(_))
        ));
        assert!(matches!(
            bind_types(
                &catalog,
                &[
                    nominal(ValueLogicalType::Json),
                    nominal(ValueLogicalType::Variant)
                ]
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
        let number = list(&nominal(ValueLogicalType::Number), false);
        let integer = list(&FunctionValueType::new(DataType::Int32, true), true);
        let selected = bind_types(&catalog, &[number.clone(), integer]).unwrap();
        assert_eq!(formal(&selected, 0), &number);
        let number = number.with_nullable(true).unwrap();
        assert_eq!(formal(&selected, 1), &number);
        assert_eq!(result(&selected), &list(&number, false));
        replay(&catalog, &selected);
    }

    #[test]
    fn array_ranges_keep_qualifiers_and_infer_precision_from_both_endpoints() {
        let step = |pattern| Some(TypeSpec::Interval(pattern, "q"));
        let day = step(IntervalPattern::DayTimeStep);
        let year = step(IntervalPattern::YearMonthStep);
        let signatures = [
            Signature::array_range(TypeSpec::Int64, None),
            Signature::array_range(TypeSpec::Int64, Some(TypeSpec::Int64)),
            Signature::array_range(TypeSpec::Date, None),
            Signature::array_range(TypeSpec::Date, day.clone()),
            Signature::array_range(TypeSpec::Date, year.clone()),
            Signature::array_range(TypeSpec::Timestamp("p"), day),
            Signature::array_range(TypeSpec::Timestamp("p"), year),
        ];
        let catalog = catalogue(&signatures);
        let public = catalog.public_function_overloads().collect::<Vec<_>>();
        assert_eq!(public.len(), 7);
        for (sig, args, ret) in [
            (3, "date, date, interval day(q) to second(r)", "array(date)"),
            (4, "date, date, interval year(q) to month", "array(date)"),
            (
                5,
                "timestamp(p), timestamp(p), interval day(q) to second(r)",
                "array(timestamp(max(p,r)))",
            ),
            (
                6,
                "timestamp(p), timestamp(p), interval year(q) to month",
                "array(timestamp(p))",
            ),
        ] {
            let row = public
                .iter()
                .find(|row| row.overload_id == &identity(&signatures[sig]))
                .unwrap();
            assert_eq!(row.argument_types, args);
            assert_eq!(row.return_type, ret);
        }
        let temporal = |ty: TemporalType, nullable| {
            typed_value(ValueKind::Temporal(ty), ty.carrier())
                .with_nullable(nullable)
                .unwrap()
        };
        let stamp = |p| {
            temporal(
                TemporalType::Timestamp(TemporalPrecision::new(p).unwrap()),
                false,
            )
        };
        let interval = |a, b, digits, nullable| {
            temporal(
                TemporalType::Interval(
                    IntervalQualifier::new(a, b, 4, TemporalPrecision::new(digits).unwrap())
                        .unwrap(),
                ),
                nullable,
            )
        };
        let date = FunctionValueType::new(DataType::Date32, false);
        let month = interval(Month, Month, 0, false);
        for (base, endpoint) in [(3, date.clone()), (5, stamp(2))] {
            for (i, step) in [
                (0, interval(Day, Day, 0, false)),
                (1, month.clone()),
                (0, interval(Day, Second, 6, true)),
                (1, interval(Year, Month, 0, true)),
            ] {
                let selected = bind_types(
                    &catalog,
                    &[endpoint.clone(), endpoint.clone(), step.clone()],
                )
                .unwrap();
                assert_eq!(selected.selected.overload, identity(&signatures[base + i]));
                assert_eq!(formal(&selected, 2), &step);
                let item = if base == 5 && i == 0 && step.nullable() {
                    stamp(6)
                } else {
                    endpoint.clone()
                };
                assert_eq!(result(&selected), &list(&item, step.nullable()));
                replay(&catalog, &selected);
            }
        }
        for p in 0..=2 {
            for other in [unknown(), date.clone()] {
                for (i, j) in [(0, 1), (1, 0)] {
                    let mut inputs = [stamp(p), stamp(p), month.clone()];
                    inputs[i] = other.clone();
                    let selected = bind_types(&catalog, &inputs).unwrap();
                    assert_eq!(
                        formal(&selected, i),
                        &stamp(p).with_nullable(other.nullable()).unwrap()
                    );
                    assert_eq!(formal(&selected, j), &stamp(p));
                    assert_eq!(result(&selected), &list(&stamp(p), other.nullable()));
                    replay(&catalog, &selected);
                }
            }
        }
        for p in [3, 5] {
            assert!(
                matches!(bind_types(&catalog, &[stamp(p),stamp(p),unknown()]),
                Err(FunctionBindingError::AmbiguousOverload{candidates,..}) if candidates.len() == 2)
            );
        }
        for (p, q) in [(5, 6), (6, 6), (7, 7), (9, 9), (12, 12)] {
            let selected = bind_types(&catalog, &[stamp(p), stamp(q), unknown()]).unwrap();
            assert_eq!(result(&selected), &list(&stamp(q), true));
            replay(&catalog, &selected);
        }
        let selected = bind_types(&catalog, &[date.clone(), date.clone(), unknown()]).unwrap();
        assert_eq!(result(&selected), &list(&date, true));
        replay(&catalog, &selected);
        for args in [vec![unknown(); 2], vec![unknown(); 3]] {
            assert!(matches!(
                bind_types(&catalog, &args),
                Err(FunctionBindingError::AmbiguousOverload { .. })
            ));
        }
    }

    fn map_spec() -> TypeSpec {
        TypeSpec::Map(Box::new(TypeSpec::Any("K")), Box::new(TypeSpec::Any("V")))
    }

    fn map(key: DataType, value: DataType, sorted: bool, nullable: bool) -> FunctionValueType {
        let entries = DataType::Struct(
            vec![Field::new("k", key, false), Field::new("v", value, true)].into(),
        );
        FunctionValueType::new(
            DataType::Map(Arc::new(Field::new("pairs", entries, false)), sorted),
            nullable,
        )
    }

    #[test]
    fn projection_copies_only_the_selected_child_and_defers_key_order() {
        let source = map(DataType::LargeUtf8, DataType::Int32, true, true);
        for (step, variable, expected) in [
            (Key, "K", DataType::Utf8View),
            (Value, "V", DataType::Int32),
        ] {
            let sig = fixed(
                map_spec(),
                TypeSpec::List(Box::new(TypeSpec::Any(variable))),
            )
            .with_map_projection(step);
            let catalog = catalogue(&[sig]);
            let selected = bind_types(&catalog, std::slice::from_ref(&source)).unwrap();
            let formal = formal(&selected, 0);
            if step == Value {
                assert_eq!(formal, &source);
            } else {
                assert!(matches!(formal.data_type(), DataType::Map(_, true)));
                assert_eq!(formal.child_at(0).unwrap().data_type(), &DataType::Utf8View);
            }
            assert_eq!(
                result(&selected),
                &list(&FunctionValueType::new(expected, true), true)
            );
            replay(&catalog, &selected);
        }
    }

    #[test]
    fn common_maps_freshen_fields_and_empty_maps_keep_an_independent_probe() {
        let key = TypePath::new(0, &[Key]);
        let sig = Signature::common_maps()
            .with_operation(key, Op::MapHash)
            .with_operation(key, Op::MapIdentical);
        let catalog = catalogue(&[sig]);
        let sources = [
            map(DataType::Utf8, DataType::Int16, true, false),
            map(DataType::LargeUtf8, DataType::Int64, true, true),
        ];
        let selected = bind_types(&catalog, &sources).unwrap();
        let result_map = result(&selected);
        let DataType::Map(entries, false) = result_map.data_type() else {
            panic!("expected an unordered MAP")
        };
        assert_eq!(entries.name(), "entries");
        assert_eq!(
            result_map.child_at(0).unwrap().data_type(),
            &DataType::Utf8View
        );
        assert_eq!(
            result_map.child_at(1).unwrap().data_type(),
            &DataType::Int64
        );
        for (index, source) in sources.iter().enumerate() {
            assert_eq!(
                formal(&selected, index),
                &result_map.with_nullable(source.nullable()).unwrap()
            );
        }
        replay(&catalog, &selected);
        assert!(matches!(
            bind_types(&catalog, &sources[..1]),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
        let nulls = bind_types(&catalog, &[unknown(), unknown()]).unwrap();
        assert_eq!(
            result(&nulls).child_at(0).unwrap().data_type(),
            &DataType::Null
        );
        replay(&catalog, &nulls);

        let empty_sig = Signature::new(
            vec![
                TypeSpec::MapWithUninhabitedKey {
                    map: "M",
                    value: "V",
                },
                TypeSpec::AnyType,
            ],
            TypeSpec::Any("V"),
        );
        let ordinary = Signature::new(vec![map_spec(), TypeSpec::Any("K")], TypeSpec::Any("V"))
            .with_operation(key, Op::MapEqual);
        let catalog = catalogue(&[ordinary, empty_sig.clone()]);
        let probe = nominal(ValueLogicalType::Json);
        let selected = bind_types(&catalog, &[result(&nulls).clone(), probe.clone()]).unwrap();
        assert_eq!(selected.selected.overload, identity(&empty_sig));
        assert_eq!(formal(&selected, 1), &probe);
        replay(&catalog, &selected);
    }

    #[test]
    fn entry_signatures_preserve_named_fields_and_bind_each_position_independently() {
        let entry = TypeSpec::Row(vec![TypeSpec::Any("K"), TypeSpec::Any("V")]);
        let sig = fixed(TypeSpec::List(Box::new(entry)), map_spec())
            .with_direct_array_input(0)
            .with_operation(
                TypePath::new(
                    0,
                    &[Element, novarocks_functions::authoring::TypeStep::Field(0)],
                ),
                Op::CollectionIndex,
            );
        let catalog = catalogue(&[sig]);
        let row = |fields: Vec<Field>| {
            list(
                &FunctionValueType::new(DataType::Struct(fields.into()), true),
                true,
            )
        };
        for names in [["key_name", "payload"], ["", ""]] {
            let input = row(vec![
                Field::new(names[0], DataType::Int32, false),
                Field::new(names[1], DataType::Int64, true),
            ]);
            let selected = bind_types(&catalog, std::slice::from_ref(&input)).unwrap();
            assert_eq!(formal(&selected, 0), &input);
            assert_eq!(
                result(&selected).child_at(0).unwrap().data_type(),
                &DataType::Int32
            );
            assert_eq!(
                result(&selected).child_at(1).unwrap().data_type(),
                &DataType::Int64
            );
            replay(&catalog, &selected);
        }
        for width in [1, 3] {
            let input = row(vec![Field::new("", DataType::Int32, true); width]);
            assert!(matches!(
                bind_types(&catalog, &[input]),
                Err(FunctionBindingError::NoMatchingOverload)
            ));
        }
        for input in [unknown(), list(&unknown(), true)] {
            let selected = bind_types(&catalog, &[input]).unwrap();
            for i in 0..2 {
                assert_eq!(
                    result(&selected).child_at(i).unwrap().data_type(),
                    &DataType::Null
                );
            }
            replay(&catalog, &selected);
        }
    }

    #[test]
    fn anonymous_rows_keep_order_and_only_the_fields_are_nullable() {
        let signature = Signature::array_of_rows(&["T1", "T2"]);
        let catalog = catalogue(&[signature]);
        let public = catalog.public_function_overloads().next().unwrap();
        assert_eq!(public.argument_types, "array(T1), array(T2)");
        assert_eq!(public.return_type, "array(row(T1,T2))");
        let left = list(&FunctionValueType::new(DataType::Int32, false), false);
        let right = list(&FunctionValueType::new(DataType::LargeBinary, false), true);
        let selected = bind_types(&catalog, &[left, right]).unwrap();
        let row = FunctionValueType::new(
            DataType::Struct(
                vec![
                    Field::new("", DataType::Int32, true),
                    Field::new("", DataType::BinaryView, true),
                ]
                .into(),
            ),
            false,
        );
        assert_eq!(result(&selected), &list(&row, true));
        replay(&catalog, &selected);
    }

    #[test]
    fn selected_operations_reject_only_the_winner_and_keep_cast_errors_distinct() {
        let element = TypePath::new(0, &[Element]);
        let array = TypeSpec::List(Box::new(TypeSpec::Any("E")));
        let json = list(&nominal(ValueLogicalType::Json), false);
        let variant = list(&nominal(ValueLogicalType::Variant), false);
        let equal = fixed(array.clone(), TypeSpec::Boolean).with_operation(element, Op::Equal);
        let catalog = catalogue(std::slice::from_ref(&equal));
        let chosen = bind_types(&catalog, std::slice::from_ref(&json)).unwrap();
        replay(&catalog, &chosen);
        assert!(
            matches!(bind_types(&catalog,std::slice::from_ref(&variant)),
            Err(FunctionBindingError::UnavailableImplementation(id)) if id == identity(&equal))
        );

        let order =
            fixed(array.clone(), TypeSpec::Boolean).with_operation(element, Op::NaturalOrder);
        let catalog = catalogue(&[order]);
        assert!(matches!(
            bind_types(&catalog, std::slice::from_ref(&json)),
            Err(FunctionBindingError::NoMatchingOverload)
        ));

        let cast = fixed(array.clone(), TypeSpec::Utf8).with_operation(element, Op::CastToVarchar);
        let catalog = catalogue(&[cast]);
        for input in [json.clone(), variant.clone()] {
            let selected = bind_types(&catalog, &[input]).unwrap();
            replay(&catalog, &selected);
        }
        assert!(matches!(
            bind_types(&catalog, &[list(&json, false)]),
            Err(FunctionBindingError::OperatorNotFound)
        ));

        // Both candidates require coercion. The second parameter selects BIGINT.
        for missing_in_winner in [true, false] {
            let candidate = |second, missing| {
                let sig = Signature::new(vec![array.clone(), second], TypeSpec::Boolean);
                if missing {
                    sig.with_operation(element, Op::Equal)
                } else {
                    sig
                }
            };
            let specific = candidate(TypeSpec::Int64, missing_in_winner);
            let broad = candidate(TypeSpec::Float64, !missing_in_winner);
            let catalog = catalogue(&[broad, specific.clone()]);
            let selected = bind_types(
                &catalog,
                &[
                    variant.clone(),
                    FunctionValueType::new(DataType::Int32, false),
                ],
            );
            if missing_in_winner {
                assert!(
                    matches!(selected,Err(FunctionBindingError::UnavailableImplementation(id)) if id == identity(&specific))
                );
            } else {
                let selected = selected.unwrap();
                assert_eq!(selected.selected.overload, identity(&specific));
                replay(&catalog, &selected);
            }
        }
    }

    #[test]
    fn exact_result_paths_keep_field_nullability_and_normalize_byte_layouts() {
        let array = |ty| TypeSpec::List(Box::new(ty));
        let variable = TypeSpec::Any("E");
        let template = array(array(variable.clone()));
        let mut flatten =
            batch_overload(fixed(template, array(variable)).with_direct_array_input(0));
        flatten.result_type = Some(|_, _, _| {
            Ok(ScalarResultType::Array {
                element: TypePath::new(0, &[Element, Element]),
                nullable: true,
            })
        });
        let catalog = installed(&bound([("flatten", part(vec![flatten]))]));
        let raw = list(
            &list(&FunctionValueType::new(DataType::LargeUtf8, false), true),
            false,
        );
        let selected = bind_types(&catalog, std::slice::from_ref(&raw)).unwrap();
        assert_eq!(formal(&selected, 0), &raw);
        assert_eq!(
            result(&selected),
            &list(&FunctionValueType::new(DataType::Utf8View, false), true)
        );
        replay(&catalog, &selected);

        let mut field = batch_overload(fixed(TypeSpec::Any("T"), TypeSpec::Utf8));
        field.result_type = Some(|_, _, _| {
            Ok(ScalarResultType::Child {
                path: TypePath::new(0, &[novarocks_functions::authoring::TypeStep::Field(0)]),
                nullable: false,
            })
        });
        let catalog = installed(&bound([("field", part(vec![field]))]));
        let row = FunctionValueType::new(
            DataType::Struct(vec![Field::new("nested", DataType::LargeUtf8, false)].into()),
            false,
        );
        let selected = bind_types(&catalog, &[row]).unwrap();
        assert_eq!(
            result(&selected),
            &FunctionValueType::new(DataType::Utf8View, false)
        );
        replay(&catalog, &selected);
        assert!(matches!(
            bind_types(&catalog, &[unknown()]),
            Err(FunctionBindingError::InvalidBinding(_))
        ));

        let key = TypePath::new(0, &[Element]);
        let mut map = batch_overload(
            Signature::new(
                vec![array(TypeSpec::Any("K")), array(TypeSpec::Any("V"))],
                map_spec(),
            )
            .with_operation(key, Op::MapHash)
            .with_operation(key, Op::MapIdentical),
        );
        map.result_type = Some(|args, _, _| {
            Ok(ScalarResultType::Map {
                key: TypePath::new(0, &[Element]),
                value: TypePath::new(1, &[Element]),
                nullable: args[0].nullable() || args[1].nullable(),
            })
        });
        let mut empty = batch_overload(Signature::new(
            vec![],
            TypeSpec::Map(Box::new(TypeSpec::Unknown), Box::new(TypeSpec::Unknown)),
        ));
        empty.result_type = Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: false }));
        let catalog = installed(&bound([("maps", part(vec![map, empty]))]));
        let selected = bind_types(&catalog, &[]).unwrap();
        assert!(!result(&selected).nullable());
        assert!(!result(&selected).child_at(0).unwrap().nullable());
        assert_eq!(result(&selected).child_at(1).unwrap(), unknown());
        replay(&catalog, &selected);
        let ints = list(&FunctionValueType::new(DataType::Int32, false), false);
        let json = list(&nominal(ValueLogicalType::Json), false);
        let selected = bind_types(&catalog, &[ints.clone(), json.clone()]).unwrap();
        assert_eq!(
            result(&selected).child_at(1).unwrap(),
            nominal(ValueLogicalType::Json)
        );
        replay(&catalog, &selected);
        assert!(matches!(
            bind_types(&catalog, &[json, ints]),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn exact_common_uses_recursive_leaves_and_bypasses_them_for_identical_layouts() {
    use arrow_array::{Array, Int32Array, ListArray, types::Int32Type};
    use novarocks_functions::{
        ScalarEvaluationInstance,
        authoring::{
            ExactPattern,
            row::{
                ConversionNode, ConversionStep, Nested, NestedValue, NestedWriter,
                RecursiveConversion,
            },
        },
        testkit::CountingAllocator,
        value_conversion::Conversion,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Leaf(Arc<AtomicUsize>);
    impl RecursiveConversion for Leaf {
        const PURPOSE: Conversion = Conversion::ArrayCommon;
        fn convert(
            &self,
            plan: &ConversionNode,
            source: NestedValue<'_, '_>,
            target: &mut NestedWriter<'_, '_, Nested>,
            _: &RowWork<'_>,
        ) -> Result<(), RowFailure> {
            self.0.fetch_add(1, Ordering::Relaxed);
            assert_eq!(plan.step(), ConversionStep::Leaf);
            plan.write_leaf(source, target)
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let pattern = ExactPattern::Conversion(Conversion::ArrayCommon);
    let metadata = exact_metadata_with(&[pattern], || {
        ScalarImplementation::Row(RowKernelFactory::recursive_conversion(Leaf(calls.clone())))
    });
    let catalog = installed(&metadata);
    let id = pattern.identity().unwrap();
    let function = pattern.function_id().unwrap();
    let scalar: ArrayRef = Arc::new(Int32Array::from(vec![8, 13]));
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([Some(
        vec![Some(1), None],
    )]));
    for (input, ty, expected_calls) in [
        (list.clone(), list.data_type().clone(), 0),
        (scalar, DataType::Int64, 4),
    ] {
        let args = [argument(FunctionValueType::new(
            input.data_type().clone(),
            false,
        ))];
        let target = FunctionValueType::new(ty, true);
        let mut case = CallCase::scalar(
            pattern.name(),
            &catalog,
            CallBinding::Exact {
                function: &function,
                overload: &id,
            },
            &args,
        );
        case.request.expected_result_type = Some(&target);
        let bound = case.bind(&Control).unwrap();
        let fresh = case.prepare_fresh(&bound, &Control).unwrap();
        let frozen = case
            .prepare_frozen(&bound, fresh.call_contract().effects(), &Control)
            .unwrap();
        for kernel in [fresh, frozen] {
            let PreparedPureKernel::Scalar(prepared) = kernel.into_prepared() else {
                panic!("expected scalar")
            };
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                prepared,
                Some(Arc::new(CountingAllocator::new(1024 * 1024))),
            )
            .unwrap();
            let arguments = [EvaluatedArgument::Column(&input)];
            let rows = instance
                .evaluate(
                    novarocks_functions::Selection::all(input.len()),
                    &arguments,
                    &Control,
                )
                .unwrap();
            assert!(rows.errors().is_empty());
            assert_eq!(rows.values().data_type(), target.data_type());
            if expected_calls == 0 {
                assert_eq!(rows.values().as_ref(), input.as_ref())
            } else {
                assert_eq!(
                    rows.values()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .as_ref(),
                    &[8, 13]
                );
            }
        }
        assert_eq!(calls.load(Ordering::Relaxed), expected_calls);
    }
}

#[test]
fn mixed_collection_registration_keeps_the_lambda_due_without_its_callback() {
    use novarocks_functions::{
        PureKernelAbi,
        authoring::collection_lambda::{
            CollectionLambdaSignature, FixedBody, PrepareCollectionLambda, ResultShape,
        },
    };
    let signature = CollectionLambdaSignature::new(
        "comparator_test",
        false,
        2,
        "(array(T),function(T,T,integer))",
        "array(T)",
        Some(FixedBody::Integer),
        ResultShape::Collection,
    )
    .unwrap();
    let prepare: PrepareCollectionLambda =
        |_, _, _| unreachable!("registration does not prepare kernels");
    for lambda_first in [true, false] {
        for installed in [false, true] {
            let mut builder = EngineFunctionCatalogBuilder::new();
            let add_lambda = |builder: &mut EngineFunctionCatalogBuilder| {
                builder
                    .register_partial_collection_lambda(
                        "comparator",
                        signature.clone(),
                        installed.then_some(prepare),
                    )
                    .unwrap();
            };
            if lambda_first {
                add_lambda(&mut builder);
            }
            let mut ordinary = part(vec![batch_overload(fixed(
                TypeSpec::Int64,
                TypeSpec::Int64,
            ))]);
            ordinary.facts.name = signature.name();
            builder
                .register_partial_scalar("ordinary", ordinary)
                .unwrap();
            if !lambda_first {
                add_lambda(&mut builder);
            }
            let metadata = builder.seal_bound().unwrap();
            let checked = metadata.checked_pure_installations().collect::<Vec<_>>();
            assert_eq!(
                metadata
                    .definition(signature.name(), FunctionKind::Scalar)
                    .unwrap()
                    .binding_declaration()
                    .unwrap()
                    .overloads()
                    .len(),
                2
            );
            assert_eq!(checked.len(), if installed { 2 } else { 1 });
            let abis = checked
                .iter()
                .map(|entry| entry.identity().implementation.abi)
                .collect::<Vec<_>>();
            assert!(abis.contains(&PureKernelAbi::ScalarV1));
            assert_eq!(abis.contains(&PureKernelAbi::HigherOrderV1), installed);
            let result = copy_definitions(&metadata).seal_checked_pure(checked);
            if installed {
                assert_eq!(result.unwrap().public_function_overloads().count(), 2);
            } else {
                assert!(
                    matches!(result, Err(PureCatalogError::CheckedInstallationMismatch {
                    overload, reason: "missing checked installation", ..
                }) if overload == signature.overload())
                );
            }
        }
    }
}

#[test]
fn exact_map_prepares_the_target_key_and_checks_the_converted_column() {
    use arrow_array::{Array, Int32Array, MapArray, StructArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Field;
    use novarocks_functions::{
        ScalarEvaluationInstance, Selection,
        authoring::{
            ExactPattern,
            row::{
                ConversionNode, ConversionStep, Map, Nested, NestedValue, NestedWriter,
                RecursiveConversion,
            },
        },
        testkit::CountingAllocator,
        value_conversion::Conversion,
    };
    struct ConvertKeys;
    impl RecursiveConversion for ConvertKeys {
        const PURPOSE: Conversion = Conversion::ArrayCommon;
        fn convert(
            &self,
            plan: &ConversionNode,
            source: NestedValue<'_, '_>,
            target: &mut NestedWriter<'_, '_, Nested>,
            work: &RowWork<'_>,
        ) -> Result<(), RowFailure> {
            assert_eq!(plan.step(), ConversionStep::Map);
            assert!(plan.checks_keys());
            let key = plan.child(0)?;
            assert_eq!(key.target().data_type(), &DataType::Int64);
            let map = source.read::<Map<Nested, Nested>>()?.unwrap();
            work.with_temporary_column::<Nested, _>(
                plan.temporary_key_target()?,
                map.len(),
                |index, out| key.write_leaf(map.get(index)?.0, out),
                |keys| {
                    plan.check_non_null_keys(keys, map.len())?;
                    plan.check_keys(keys, 0..map.len())?;
                    target.typed::<Map<Nested, Nested>>(|out| {
                        for index in 0..map.len() {
                            out.entry(|k, v| {
                                k.copy_from(keys.get(index)?)?;
                                v.copy_from(map.get(index)?.1)
                            })?;
                        }
                        Ok(())
                    })
                },
            )
        }
    }
    let pattern = ExactPattern::Conversion(Conversion::ArrayCommon);
    let metadata = exact_metadata_with(&[pattern], || {
        ScalarImplementation::Row(RowKernelFactory::recursive_conversion(ConvertKeys))
    });
    let catalog = installed(&metadata);
    let id = pattern.identity().unwrap();
    let function = pattern.function_id().unwrap();
    let fields = |key| {
        vec![
            Field::new("key", key, false),
            Field::new("value", DataType::Int32, true),
        ]
        .into()
    };
    let entries = |key| Arc::new(Field::new("entries", DataType::Struct(fields(key)), false));
    let source = FunctionValueType::new(DataType::Map(entries(DataType::Int32), false), true);
    let target = FunctionValueType::new(DataType::Map(entries(DataType::Int64), false), true);
    let rows = StructArray::new(
        fields(DataType::Int32),
        vec![
            Arc::new(Int32Array::from(vec![1, 1, 2, 3])),
            Arc::new(Int32Array::from(vec![5, 6, 7, 8])),
        ],
        None,
    );
    let input: ArrayRef = Arc::new(MapArray::new(
        entries(DataType::Int32),
        OffsetBuffer::new(vec![0, 2, 4].into()),
        rows,
        None,
        false,
    ));
    let args = [argument(source)];
    let mut case = CallCase::scalar(
        pattern.name(),
        &catalog,
        CallBinding::Exact {
            function: &function,
            overload: &id,
        },
        &args,
    );
    case.request.expected_result_type = Some(&target);
    let bound = case.bind(&Control).unwrap();
    let fresh = case.prepare_fresh(&bound, &Control).unwrap();
    let frozen = case
        .prepare_frozen(&bound, fresh.call_contract().effects(), &Control)
        .unwrap();
    for kernel in [fresh, frozen] {
        let PreparedPureKernel::Scalar(prepared) = kernel.into_prepared() else {
            panic!("expected scalar")
        };
        assert!(prepared.permits_selected_row_reuse());
        assert!(prepared.supports_scalar_broadcast(0));
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            prepared,
            Some(Arc::new(CountingAllocator::new(1024 * 1024))),
        )
        .unwrap();
        let arguments = [EvaluatedArgument::Column(&input)];
        let rows = instance
            .evaluate(Selection::all(2), &arguments, &Control)
            .unwrap();
        assert_eq!(rows.errors().len(), 1);
        assert_eq!(rows.errors()[0].selected_ordinal(), 0);
        assert_eq!(rows.errors()[0].message(), "duplicate keys");
        let values = rows.values().as_any().downcast_ref::<MapArray>().unwrap();
        assert!(values.is_null(0));
        assert_eq!(
            values
                .keys()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[2, 3]
        );
    }
}

#[test]
fn batch_dependencies_are_resolved_before_preparation_from_the_current_catalogue() {
    use novarocks_functions::{
        PureKernelAbi,
        authoring::{FunctionDependency, batch},
    };
    for (target, present, expected) in [
        (DataType::Int64, true, true),
        (DataType::Boolean, true, false),
        (DataType::Int64, false, false),
    ] {
        let mut entry = batch_overload(fixed(TypeSpec::Int64, TypeSpec::Int64));
        entry.result_type = Some(non_null_result);
        entry.dependencies.push(FunctionDependency {
            function: FunctionId::try_new("builtin.scalar/witness/v1").unwrap(),
            kind: FunctionKind::Scalar,
            overload: None,
            arguments: |r| Ok(r.arguments),
        });
        entry.implementation = batch(move |contract, request, deps, _| {
            assert!(expected);
            assert_eq!(request.logical_argument_count, 1);
            assert_eq!(contract.value_argument_types().len(), 1);
            let witness = deps.get(0)?;
            assert_eq!(
                witness.binding.selected.overload,
                witness.installation.implementation.overload
            );
            assert_eq!(
                witness.installation.implementation.abi,
                PureKernelAbi::ScalarV1
            );
            assert!(deps.get(1).is_err());
            Ok(Batch)
        });
        let mut parts = vec![("sample", part(vec![entry]))];
        if present {
            let mut witness = part(vec![batch_overload(fixed(
                if target == DataType::Int64 {
                    TypeSpec::Int64
                } else {
                    TypeSpec::Boolean
                },
                TypeSpec::Int64,
            ))]);
            witness.facts.name = "witness";
            parts.push(("witness", witness));
        }
        let metadata = bound(parts);
        let catalog = installed(&metadata);
        let arguments = [argument(FunctionValueType::new(DataType::Int64, false))];
        let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &arguments);
        let selected = case.bind(&Control).unwrap();
        if expected {
            check_schema_creator(
                &catalog,
                &fixed(TypeSpec::Int64, TypeSpec::Int64),
                &arguments,
            );
        } else {
            assert!(case.prepare_fresh(&selected, &Control).is_err());
        }
    }
}

#[test]
fn row_field_signature_uses_the_original_constant_at_every_binding() {
    use arrow_schema::Field;
    use novarocks_functions::{ConstantValidation, ConstantValue, authoring::ValueRelation};
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register_partial_scalar(
            "row",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: NAME,
                    visibility: FunctionVisibility::Hidden,
                    description: "",
                },
                overloads: vec![ScalarOverload {
                    signature: ValueRelation::RowField,
                    implementation: batch(),
                    implementation_id: PureImplementationId::try_new("test/field/v1").unwrap(),
                    effects: effects(),
                    result_type: None,
                    static_row_error: None,
                    preimage: None,
                    refine_effects: None,
                    dependencies: vec![],
                    may_raise_invocation_data: false,
                }],
            },
        )
        .unwrap();
    let catalog = installed(&builder.seal_bound().unwrap());
    let row = FunctionValueType::new(
        DataType::Struct(
            vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Utf8, true),
            ]
            .into(),
        ),
        true,
    );
    let function = FunctionId::try_new(FUNCTION).unwrap();
    let mut previous = None;
    for i in [0, 1, -1, 2] {
        let value_type = FunctionValueType::new(DataType::Int32, false);
        let constant = ConstantValue::from_i32(
            Arc::new(Field::new("ordinal", DataType::Int32, false)),
            value_type.clone(),
            i,
            ConstantValidation::INPUT_DERIVED,
            CompilePhase::Validate,
            &Control,
        )
        .unwrap();
        let arguments = [
            argument(row.clone()),
            FunctionArgument::Value {
                value_type,
                constant: Some(constant),
            },
        ];
        let case = CallCase::scalar(NAME, &catalog, CallBinding::Trusted(&function), &arguments);
        if !(0..2).contains(&i) {
            assert!(case.bind(&Control).is_err());
            continue;
        }
        let bound = case.bind(&Control).unwrap();
        let key = &bound.selected.overload;
        let expected = if i == 0 {
            DataType::Int64
        } else {
            DataType::Utf8
        };
        assert_eq!(result(&bound).data_type(), &expected);
        assert!(result(&bound).nullable());
        let exact = CallBinding::Exact {
            function: &function,
            overload: key,
        }
        .bind(
            catalog.metadata(),
            FunctionKind::Scalar,
            case.request,
            &Control,
        )
        .unwrap();
        assert_eq!(bound.selected, exact.selected);
        let overload = catalog
            .installed_overload_observed(&function, FunctionKind::Scalar, key, &Control)
            .unwrap();
        overload
            .static_scalar_effects_observed(&function, &bound.selected, &Control)
            .unwrap();
        if let Some(ref old) = previous {
            assert!(
                catalog
                    .metadata()
                    .validate_frozen_selection(
                        &function,
                        FunctionKind::Scalar,
                        old,
                        case.request,
                        &Control
                    )
                    .is_err()
            );
        }
        certify_pair(&case, key);
        previous = Some(bound.selected.as_ref().clone());
    }
}

#[test]
fn empty_display_forms_still_require_each_original_overload_key_once() {
    use novarocks_functions::{FunctionBindingDeclaration, FunctionPublicSignature};
    let a = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let b = fixed(TypeSpec::Float64, TypeSpec::Int64);
    let metadata = bound([(
        "ordinary",
        part(vec![batch_overload(a.clone()), batch_overload(b.clone())]),
    )]);
    let original = metadata.definitions()[0].binding_declaration().unwrap();
    let declaration = FunctionBindingDeclaration::try_new_complete(
        original.function_id().clone(),
        original.kind(),
        original.overloads().iter().cloned(),
    )
    .unwrap();
    let empty = (identity(&a), vec![]);
    let form = FunctionPublicSignature::new("double", "bigint", "");
    let other = identity(&fixed(TypeSpec::Boolean, TypeSpec::Int64));
    for bad in [
        vec![empty.clone()],
        vec![empty.clone(), empty.clone()],
        vec![empty.clone(), (other, vec![])],
        vec![
            empty.clone(),
            (identity(&b), vec![form.clone(), form.clone()]),
        ],
        vec![
            empty.clone(),
            (
                identity(&b),
                vec![FunctionPublicSignature::new("double", "", "")],
            ),
        ],
    ] {
        assert!(declaration.clone().with_public_signatures(bad).is_err());
    }
    declaration
        .with_public_signatures([empty, (identity(&b), vec![form])])
        .unwrap();
}

#[test]
fn equal_declarations_do_not_authorize_another_candidate_order() {
    let (a, b) = varchar_signatures();
    let catalogs = [(&a, &b), (&b, &a)].map(|(left, right)| {
        bound([(
            "same",
            part(vec![
                batch_overload(left.clone()),
                batch_overload(right.clone()),
            ]),
        )])
    });
    let [left, right] = &catalogs;
    assert_eq!(
        left.definitions()[0].binding_declaration(),
        right.definitions()[0].binding_declaration()
    );
    for (metadata, foreign, winner) in [(left, right, &b), (right, left, &a)] {
        let catalog = installed(metadata);
        let selected = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &char_argument())
            .bind(&Control)
            .unwrap();
        assert_eq!(selected.selected.overload, identity(winner));
        let error = copy_definitions(metadata)
            .seal_checked_pure(foreign.checked_pure_installations())
            .unwrap_err();
        assert!(matches!(
            error,
            PureCatalogError::CheckedInstallationMismatch {
                reason: "checked entries do not share the original binding author",
                ..
            }
        ));
    }
}

#[test]
fn display_forms_neither_choose_candidates_nor_override_volatile_execution() {
    use novarocks_functions::FunctionPublicSignature;
    let mut integer = fixed(TypeSpec::Int64, TypeSpec::Int64);
    integer.omit_public_signature();
    let mut double = fixed(TypeSpec::Float64, TypeSpec::Float64);
    double.set_public_forms(
        ["real", "double"]
            .map(|ty| {
                let mut form = FunctionPublicSignature::new(ty, "double", ty);
                form.deterministic = Some(true);
                form
            })
            .to_vec(),
    );
    let mut floating = batch_overload(double.clone());
    floating.effects.value_stability = FunctionVolatility::Volatile;
    let mut boolean = batch_overload(fixed(TypeSpec::Boolean, TypeSpec::Boolean));
    boolean.effects.value_stability = FunctionVolatility::Volatile;
    let metadata = bound([(
        "display",
        part(vec![batch_overload(integer.clone()), floating, boolean]),
    )]);
    let catalog = installed(&metadata);
    let rows = catalog.public_function_overloads().collect::<Vec<_>>();
    assert_eq!(rows.len(), 3);
    let mut aliases = 0;
    for row in rows {
        if row.overload_id == &identity(&double) {
            aliases += 1;
            assert!(row.deterministic);
            assert_eq!(row.description, row.argument_types);
        } else {
            assert_eq!(row.argument_types, "boolean");
            assert!(!row.deterministic);
        }
    }
    assert_eq!(aliases, 2);
    for (signature, ty, stability) in [
        (integer, DataType::Int64, FunctionVolatility::Immutable),
        (double, DataType::Float64, FunctionVolatility::Volatile),
    ] {
        let args = [argument(FunctionValueType::new(ty, false))];
        let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args);
        let pair = certify_pair(&case, &identity(&signature));
        assert_eq!(pair.call_effects().value_stability, stability);
    }
}

#[test]
fn diagnostic_subsets_do_not_add_candidates_or_installations() {
    use novarocks_functions::{NameDiagnostic, testkit::scalar_subset};
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register_name_diagnostic("missing", NameDiagnostic::Unavailable)
        .unwrap();
    assert!(
        builder
            .register_name_diagnostic(
                "missing",
                NameDiagnostic::UnavailableSignature(
                    novarocks_functions::FunctionOverloadId::try_new("test.missing/(T)->T")
                        .unwrap()
                )
            )
            .is_err()
    );
    builder
        .register_partial_scalar(
            "sample",
            part(vec![batch_overload(fixed(
                TypeSpec::Int64,
                TypeSpec::Int64,
            ))]),
        )
        .unwrap();
    let metadata = builder.seal_bound().unwrap();
    let subset = scalar_subset(&metadata, &["missing"]);
    assert_eq!(
        subset.metadata().name_diagnostic("missing"),
        Some(&NameDiagnostic::Unavailable)
    );
    assert!(subset.metadata().definitions().is_empty());
    assert_eq!(subset.public_function_overloads().count(), 0);
    assert_eq!(subset.metadata().checked_pure_installations().count(), 0);
    assert!(
        scalar_subset(&metadata, &[NAME])
            .metadata()
            .name_diagnostic("missing")
            .is_none()
    );
}
