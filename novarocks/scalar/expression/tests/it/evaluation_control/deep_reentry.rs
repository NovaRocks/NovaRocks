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

//! Deeply nested evaluations, each on a thread whose stack is far smaller than
//! the nesting needs.

use crate::catalogue::{Collection, Json, Numeric, Text, Value, installed};
use crate::root_output::{assert_root, root_type};
use arrow::{
    array::{
        Array, ArrayRef, Int32Array, Int64Array, ListArray, StringViewArray, types::Int32Type,
    },
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_constant_types::ConstantPools;
use novarocks_expression::{
    CallAuthorInputs, CompiledExprSet, CompiledExpressionInstance, EvaluationEnvironment,
    EvaluationInput, ExprEvaluationFailure, ScopeLayouts, author_call_controls, author_unit_calls,
    testkit::{
        CallbackControl, CountingAllocator, HarnessControl, PassThroughCallHost,
        compile_fixture_unit, constant_policy,
        expression_text::{TextColumn, TextContext, type_expression_text},
        fixture_scope,
    },
};
use novarocks_expression_types::{
    BoundExprSetBuilder, BoundFunction, ExprId, ExprKind, ExprPort, PhysicalCallRequest,
    RootOrdinal, RootScope, ValueId,
};
use novarocks_function_types::{
    FunctionArgument as StaticFunctionArgument, FunctionBindingRequest,
    json_path::{
        JsonPathCall, JsonPathCallParts, JsonPathInput, JsonPathInputFormat, JsonPathMode,
        JsonPathNode, JsonPathNodeId, JsonPathPolicy, JsonPathStep, JsonPathValueBehavior,
    },
    kernel_failure::INVALID_FUNCTION_ARGUMENT,
};
use novarocks_functions::{
    DataFailureReason, FunctionArgument, FunctionKind, FunctionResultType, KernelFailure,
    PureEngineFunctionCatalog, ScalarInvocationActivation, ScalarInvocationScope, Selection,
    json_path::{PathOperation, resolve_path_operation},
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, EvaluationDemand,
    FunctionParameterTypes, FunctionValueType, OperatorFunction, SemanticParameters,
    ValueTypeStorageLifetime,
};
use std::{collections::BTreeMap, sync::Arc};

const SMALL_STACK: usize = 512 * 1024;
const DEEP: usize = 2_000;
const DIVISION_BY_ZERO: Outcome = Err(DataFailureReason::DivisionByZero);

type Outcome = Result<Option<i64>, DataFailureReason>;
type Columns = Vec<(&'static str, ArrayRef)>;

#[expect(
    clippy::disallowed_methods,
    reason = "Each test runs on a small stack and joins the thread before returning."
)]
fn on_small_stack<T: Send + 'static>(run: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap()
}

fn functions() -> Arc<PureEngineFunctionCatalog> {
    installed(&[&Collection, &Json, &Numeric, &Text, &Value])
}

fn integers(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringViewArray::from(values.to_vec()))
}

fn lists(values: &[Option<&[Option<i32>]>]) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        values.iter().map(|row| row.map(<[_]>::to_vec)),
    ))
}

fn compile_text(text: &str, columns: &Columns) -> Arc<CompiledExprSet> {
    let functions = functions();
    let parameters = SemanticParameters::default();
    let context = TextContext {
        functions: &functions,
        constant_policy: constant_policy(),
        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        parameters: &parameters,
    };
    let columns = columns
        .iter()
        .zip(0..)
        .map(|((name, array), id)| TextColumn {
            name: (*name).into(),
            value: ValueId::new(id),
            value_type: FunctionValueType::new(array.data_type().clone(), true),
        })
        .collect::<Vec<_>>();
    let typed = type_expression_text(text, &columns, &context, &HarnessControl)
        .unwrap_or_else(|error| panic!("{error:?}"));
    compile_fixture_unit(
        typed.unit(),
        typed.environment(),
        ScopeLayouts {
            ports: std::slice::from_ref(typed.layout().unwrap()),
            all_ports: None,
        },
        constant_policy(),
        &functions,
    )
}

/// Evaluate once for the values, then again with a cancellation at points
/// spread over the whole checkpoint trace.
fn check(unit: Arc<CompiledExprSet>, columns: Columns, expected: Vec<Outcome>) {
    let schema = unit.scope(RootScope::Port(0)).unwrap().schema().clone();
    let arrays = schema
        .fields()
        .iter()
        .map(|field| {
            let (_, array) = columns
                .iter()
                .find(|(name, _)| name == field.name())
                .unwrap();
            array.clone()
        })
        .collect();
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    let declared = root_type(&unit, RootOrdinal::new(0));
    on_small_stack(move || {
        let selection = Selection::all(batch.num_rows());
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let instance = || {
            CompiledExpressionInstance::try_new_with_allocator(
                unit.clone(),
                RootOrdinal::new(0),
                &HarnessControl,
                Some(host.clone()),
            )
            .unwrap()
        };
        let evaluate = |instance: &mut CompiledExpressionInstance, control: &CallbackControl| {
            instance
                .evaluate(
                    EvaluationInput::Batch {
                        batch: &batch,
                        source: None,
                    },
                    ScalarInvocationScope::new(selection, selection),
                    ScalarInvocationActivation::Activated,
                    control,
                    &mut PassThroughCallHost,
                )
                .map(|output| {
                    assert_root(&declared, &output);
                    let values = arrow::compute::cast(output.values(), &DataType::Int64).unwrap();
                    let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
                    let mut rows = values.iter().map(Ok).collect::<Vec<Outcome>>();
                    for error in output.errors() {
                        rows[error.selected_ordinal()] = Err(error.reason());
                    }
                    rows
                })
        };
        let control = |stop| {
            CallbackControl::bounded(KernelFailure::Cancelled, stop, "evaluation never waits")
        };
        let complete = control(usize::MAX);
        assert_eq!(evaluate(&mut instance(), &complete).unwrap(), expected);
        let trace = complete.trace();
        for stop in (1..=trace.len()).step_by(trace.len().div_ceil(16)) {
            let mut instance = instance();
            let cancelled = control(stop);
            assert!(matches!(
                evaluate(&mut instance, &cancelled),
                Err(ExprEvaluationFailure::Kernel(KernelFailure::Cancelled))
            ));
            // The control panics on any callback that follows its refusal.
            assert_eq!(cancelled.trace(), trace[..stop]);
            let after = control(usize::MAX);
            assert!(matches!(
                evaluate(&mut instance, &after),
                Err(ExprEvaluationFailure::Kernel(KernelFailure::InstanceFailed))
            ));
            assert!(after.trace().is_empty());
        }
        assert_eq!(host.outstanding(), 0);
    });
}

#[test]
fn nested_lambda_bodies_evaluate_on_a_small_stack() {
    let columns = vec![(
        "items",
        lists(&[
            Some(&[Some(2)]),
            Some(&[None]),
            Some(&[Some(0)]),
            Some(&[]),
            None,
            // The first match ends the call before the failing element.
            Some(&[Some(2), Some(0)]),
        ]),
    )];
    for depth in [1, DEEP] {
        // Every body reads its own parameter, so none of them is reusable.
        let mut text = format!("10 / x{depth} > 0");
        for level in (1..=depth).rev() {
            let items = match level {
                1 => "items".to_string(),
                _ => format!("repeat(x{}, 1)", level - 1),
            };
            text = format!("any_match({items}, x{level} -> {text})");
        }
        check(
            compile_text(&text, &columns),
            columns.clone(),
            vec![
                Ok(Some(1)),
                Ok(None),
                DIVISION_BY_ZERO,
                Ok(Some(0)),
                Ok(None),
                Ok(Some(1)),
            ],
        );
    }
}

#[test]
fn nested_outer_row_reuse_evaluates_on_a_small_stack() {
    let one: &[Option<i32>] = &[Some(1), Some(1)];
    let columns = vec![
        (
            "items",
            lists(&[Some(one), Some(one), Some(one), Some(&[]), None]),
        ),
        ("d", integers(&[Some(2), None, Some(0), Some(0), Some(0)])),
    ];
    for depth in [1, DEEP] {
        // No body reads a parameter, so each one is evaluated for its outer row.
        let text = format!(
            "{}10 / d > 0{}",
            "any_match(items, x -> ".repeat(depth),
            ")".repeat(depth)
        );
        check(
            compile_text(&text, &columns),
            columns.clone(),
            vec![
                Ok(Some(1)),
                Ok(None),
                DIVISION_BY_ZERO,
                Ok(Some(0)),
                Ok(None),
            ],
        );
    }
}

#[test]
fn nested_late_regexp_arguments_evaluate_on_a_small_stack() {
    let digits = "1".repeat(DEEP + 10);
    let columns = vec![
        (
            "digits",
            strings(&[Some(&digits), Some(&digits), Some(&digits), None]),
        ),
        ("s", integers(&[Some(1), None, Some(1), Some(1)])),
        // A NULL text or start leaves the failing occurrence unevaluated.
        ("d", integers(&[Some(1), Some(0), Some(0), Some(0)])),
    ];
    for depth in [1, DEEP] {
        // The second digit from any start is one position further.
        let text = format!(
            "{}s{}",
            "regexp_position(digits, '[0-9]', ".repeat(depth),
            ", 2 / d)".repeat(depth)
        );
        check(
            compile_text(&text, &columns),
            columns.clone(),
            vec![
                Ok(Some(1 + depth as i64)),
                Ok(None),
                DIVISION_BY_ZERO,
                Ok(None),
            ],
        );
    }
}

#[test]
fn regexp_position_reads_late_arguments_in_order() {
    let columns = vec![
        ("text", strings(&[Some("a1b2c3d4"); 4])),
        (
            "pattern",
            strings(&[Some("[0-9]"), Some("("), Some("[0-9]"), Some("[0-9]")]),
        ),
        ("s", integers(&[Some(8), Some(0), None, Some(0)])),
        ("d", integers(&[Some(1), Some(0), Some(0), Some(1)])),
    ];
    let unit = compile_text("regexp_position(text, pattern, 32 / s, 2 / d)", &columns);
    let invalid_pattern = Err(DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT));
    check(
        unit,
        columns,
        vec![Ok(Some(6)), invalid_pattern, Ok(None), DIVISION_BY_ZERO],
    );
}

/// Bind calls the text harness does not type, such as a SQL/JSON path.
struct Calls {
    functions: Arc<PureEngineFunctionCatalog>,
    builder: BoundExprSetBuilder,
    values: BTreeMap<&'static str, (ValueId, FunctionValueType)>,
}

impl Calls {
    fn new(columns: &Columns) -> Self {
        Self {
            functions: functions(),
            builder: BoundExprSetBuilder::new(),
            values: columns
                .iter()
                .zip(0..)
                .map(|((name, array), id)| {
                    let ty = FunctionValueType::new(array.data_type().clone(), true);
                    (*name, (ValueId::new(id), ty))
                })
                .collect(),
        }
    }

    fn input(&mut self, scope: Option<ExprId>, name: &str) -> ExprId {
        let (value, ty) = self.values[name].clone();
        self.builder.add(scope, ty, ExprKind::input(value)).unwrap()
    }

    fn call(&mut self, scope: Option<ExprId>, name: &str, args: &[ExprId]) -> ExprId {
        self.call_with(scope, name, args, None)
    }

    fn call_with(
        &mut self,
        scope: Option<ExprId>,
        name: &str,
        args: &[ExprId],
        json_path: Option<JsonPathCall<novarocks_constant_types::ConstantReference>>,
    ) -> ExprId {
        let mut arguments = Vec::new();
        let mut declared = Vec::new();
        for &id in args {
            let node = self.builder.definition(id).unwrap();
            if let ExprKind::Lambda {
                parameter_types,
                body,
            } = &node.kind
            {
                let parameter_types =
                    FunctionParameterTypes::from_pure_boxed(parameter_types.clone());
                let result_type = self.builder.definition(*body).unwrap().ty.clone();
                arguments.push(FunctionArgument::Lambda {
                    parameter_types: parameter_types.clone(),
                    result_type: result_type.clone(),
                });
                declared.push(StaticFunctionArgument::Lambda {
                    parameter_types,
                    result_type,
                });
            } else {
                arguments.push(FunctionArgument::Value {
                    value_type: node.ty.clone(),
                    constant: None,
                });
                declared.push(StaticFunctionArgument::Value {
                    value_type: node.ty.clone(),
                    constant: None,
                });
            }
        }
        let expected_result_type = json_path
            .as_ref()
            .map(|path| path.parts().result_type.clone());
        let binding = self
            .functions
            .metadata()
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: expected_result_type.as_ref(),
                },
                &HarnessControl,
            )
            .unwrap();
        let FunctionResultType::Scalar(result) = binding.selected.result_type.clone() else {
            panic!("{name} returns a scalar");
        };
        let call = self
            .builder
            .add(
                scope,
                result.clone(),
                ExprKind::FunctionCall {
                    function: BoundFunction::from_exact_signature(
                        binding.function_id,
                        binding.selected.overload,
                        FunctionKind::Scalar,
                        binding.selected.argument_types,
                        result,
                    ),
                    args: args.into(),
                },
            )
            .unwrap();
        self.builder
            .request(
                call,
                PhysicalCallRequest {
                    json_path,
                    logical_argument_count: declared.len(),
                    arguments: declared.into(),
                    expected_result_type,
                },
            )
            .unwrap();
        call
    }

    /// `JSON_VALUE(doc, <path> [PASSING passing] RETURNING INTEGER DEFAULT default ON EMPTY ERROR ON ERROR)`.
    /// The path reads the passed value, or the member `a` of the document.
    fn json_value(
        &mut self,
        scope: Option<ExprId>,
        passing: Option<ExprId>,
        default: ExprId,
    ) -> ExprId {
        let doc = self.input(scope, "doc");
        let result = FunctionValueType::new(DataType::Int32, true);
        let input = |value_type, format| JsonPathInput { value_type, format };
        let mut inputs = vec![input(
            self.values["doc"].1.clone(),
            JsonPathInputFormat::Text,
        )];
        let node = |step| JsonPathNode {
            subtree_start: 0,
            step,
        };
        let nodes = if passing.is_some() {
            inputs.push(input(result.clone(), JsonPathInputFormat::SqlValue));
            vec![node(JsonPathStep::Parameter(1))]
        } else {
            vec![
                node(JsonPathStep::Context),
                node(JsonPathStep::Member {
                    base: JsonPathNodeId::new(0),
                    key: Some("a".into()),
                }),
            ]
        };
        let mut work =
            CompileCheckpoints::try_new(&HarnessControl, CompilePhase::Validate).unwrap();
        let conversion = resolve_path_operation(
            PathOperation::ValueConversion,
            &[passing.is_some().then_some(&result)],
            Some(&result),
            &mut work,
        )
        .unwrap()
        .dispatch;
        let path = JsonPathCall::try_new(
            JsonPathCallParts {
                mode: JsonPathMode::Lax,
                inputs: inputs.into(),
                nodes: nodes.into(),
                result_type: result,
                policy: JsonPathPolicy::Value {
                    on_empty: JsonPathValueBehavior::Default,
                    on_error: JsonPathValueBehavior::Error,
                    conversion,
                },
                children: Box::default(),
            },
            ValueTypeStorageLifetime::pure(),
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        let args = [Some(doc), passing, Some(default)]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        self.call_with(scope, "__json_path_value", &args, Some(path))
    }

    fn compile(mut self, root: ExprId) -> Arc<CompiledExprSet> {
        self.builder
            .root(root, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let mut columns = self.values.into_iter().collect::<Vec<_>>();
        columns.sort_by_key(|(_, (value, _))| *value);
        let schema = Schema::new(
            columns
                .iter()
                .map(|(name, (_, ty))| Field::new(*name, ty.data_type().clone(), true))
                .collect::<Vec<_>>(),
        );
        let port = ExprPort {
            values: columns.into_iter().map(|(_, column)| column).collect(),
        };
        let layout = fixture_scope(&port, Arc::new(schema));
        let constants = ConstantPools::empty();
        let parameters = SemanticParameters::default();
        let environment = EvaluationEnvironment {
            constants: &constants,
            parameters: &parameters,
        };
        let decimal_overflow = self
            .builder
            .requests()
            .keys()
            .map(|&id| (id, DecimalOverflowPolicy::OutputNull))
            .collect::<BTreeMap<_, _>>();
        let authors = CallAuthorInputs {
            environment,
            functions: &self.functions,
            decimal_overflow: &decimal_overflow,
        };
        let mut work =
            CompileCheckpoints::try_new(&HarnessControl, CompilePhase::Validate).unwrap();
        for (definition, control) in
            author_call_controls(&self.builder, &authors, &mut work).unwrap()
        {
            self.builder
                .definition_control(definition, control)
                .unwrap();
        }
        let sealed = self.builder.seal(vec![port], &mut work).unwrap();
        let claims = author_unit_calls(&sealed, &authors, &mut work)
            .unwrap()
            .claims;
        let unit = sealed.finish(claims, &mut work).unwrap();
        work.finish().unwrap();
        compile_fixture_unit(
            &unit,
            environment,
            ScopeLayouts {
                ports: std::slice::from_ref(&layout),
                all_ports: None,
            },
            constant_policy(),
            &self.functions,
        )
    }
}

#[test]
fn nested_json_path_inputs_and_defaults_evaluate_on_a_small_stack() {
    let columns = vec![
        (
            "doc",
            strings(&[Some("{}"), Some("{}"), Some("{}"), Some(r#"{"a":7}"#), None]),
        ),
        ("n", integers(&[Some(10); 5])),
        // A found member or a NULL document leaves the default unevaluated.
        ("d", integers(&[Some(2), None, Some(0), Some(0), Some(0)])),
    ];
    for depth in [2, DEEP] {
        let mut calls = Calls::new(&columns);
        let args = ["n", "d"].map(|name| calls.input(None, name));
        let mut value = calls.call(None, OperatorFunction::Divide.catalog_name(), &args);
        for level in 0..depth {
            value = if level % 2 == 0 {
                let default = calls.input(None, "n");
                calls.json_value(None, Some(value), default)
            } else {
                calls.json_value(None, None, value)
            };
        }
        check(
            calls.compile(value),
            columns.clone(),
            vec![
                Ok(Some(5)),
                Ok(None),
                DIVISION_BY_ZERO,
                Ok(Some(7)),
                Ok(None),
            ],
        );
    }
}

#[test]
fn mixed_nested_evaluations_run_on_a_small_stack() {
    let digits = "1".repeat(DEEP + 10);
    let items: &[Option<i32>] = &[Some(10)];
    let columns = vec![
        ("digits", strings(&[Some(digits.as_str()); 4])),
        ("pattern", strings(&[Some("[0-9]"); 4])),
        (
            "doc",
            strings(&[Some("{}"), Some("{}"), Some("{}"), Some(r#"{"a":7}"#)]),
        ),
        ("items", lists(&[Some(items); 4])),
        ("two", integers(&[Some(2); 4])),
        ("d", integers(&[Some(2), None, Some(0), Some(0)])),
    ];
    // regexp_position(digits, pattern,
    //   JSON_VALUE(doc, 'lax $.a' DEFAULT
    //     reduce(items, two, (state, item) -> <next level>, state -> state)), two)
    // Only the innermost body reads its lambda, so the others are reused.
    fn level(calls: &mut Calls, scope: Option<ExprId>, depth: usize) -> ExprId {
        let integer = FunctionValueType::new(DataType::Int32, true);
        let parameter = |calls: &mut Calls, lambda, ordinal| {
            calls
                .builder
                .add(
                    Some(lambda),
                    FunctionValueType::new(DataType::Int32, true),
                    ExprKind::LambdaParameter { lambda, ordinal },
                )
                .unwrap()
        };
        let step = calls.builder.reserve().unwrap();
        let body = if depth == 1 {
            let item = parameter(calls, step, 1);
            let d = calls.input(Some(step), "d");
            calls.call(
                Some(step),
                OperatorFunction::Divide.catalog_name(),
                &[item, d],
            )
        } else {
            level(calls, Some(step), depth - 1)
        };
        let finish = calls.builder.reserve().unwrap();
        let state = parameter(calls, finish, 0);
        for (lambda, body, parameters) in [(step, body, 2), (finish, state, 1)] {
            calls
                .builder
                .insert(
                    lambda,
                    scope,
                    integer.clone(),
                    ExprKind::Lambda {
                        parameter_types: vec![integer.clone(); parameters].into(),
                        body,
                    },
                )
                .unwrap();
        }
        let [items, two] = ["items", "two"].map(|name| calls.input(scope, name));
        let reduced = calls.call(scope, "reduce", &[items, two, step, finish]);
        let start = calls.json_value(scope, None, reduced);
        let [digits, pattern] = ["digits", "pattern"].map(|name| calls.input(scope, name));
        calls.call(scope, "regexp_position", &[digits, pattern, start, two])
    }
    for depth in [1, DEEP / 3] {
        let mut calls = Calls::new(&columns);
        let root = level(&mut calls, None, depth);
        check(
            calls.compile(root),
            columns.clone(),
            vec![
                Ok(Some(5 + depth as i64)),
                Ok(None),
                DIVISION_BY_ZERO,
                Ok(Some(8)),
            ],
        );
    }
}
