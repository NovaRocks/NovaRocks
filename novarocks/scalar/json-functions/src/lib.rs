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

//! SQL JSON functions over the shared versioned document format.

mod constructors;
mod encoding;
mod legacy;
mod scalar;

mod document;
mod json_canonical_owner;
mod json_canonical_selected;
mod json_path_owner;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest,
    FunctionBundleContributor, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, KernelDiagnostic,
    KernelFailure, PureImplementationId, RowDataError, ScalarCallContract,
    authoring::{
        ArgumentControl, CharacterKind, CharacterWidth, FunctionEffectDeclaration,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        ScalarFunctionFacts, ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
        ScalarResultType, Signature, TypeSpec, ValueKind,
        row::{
            ByteWriter, Bytes, FailureReason, Json, JsonArray, JsonBinary, JsonPairs, JsonScalar,
            JsonScalarValue, JsonText, JsonValues, JsonWriter, RowFailure, RowFunction, RowInputs,
            RowKernelFactory, RowResult, RowWork, Text, TextWriter, kernel_reason,
        },
    },
    json_sql::{FUNCTIONS, JsonEncoding, JsonFunction},
    json_value::{self, JsonError, JsonValueError, JsonWork, Node, ObservedError},
};

pub struct JsonFunctions;

impl FunctionBundleContributor for JsonFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        legacy::register(builder)?;
        document::register(builder)?;
        json_path_owner::register(builder)?;
        json_canonical_owner::register(builder)?;
        builder.register_name_diagnostic(
            "json_extract",
            novarocks_functions::NameDiagnostic::Unavailable,
        )?;
        for &(operation, name) in FUNCTIONS {
            let facts = ScalarFunctionFacts {
                name,
                visibility: if operation.public() {
                    FunctionVisibility::Public
                } else {
                    FunctionVisibility::Hidden
                },
                description: "",
            };
            let overloads = declarations(operation)?;
            builder
                .register_partial_scalar("JSON", ScalarPartialDefinition { facts, overloads })?;
        }
        Ok(())
    }
}

fn declarations(operation: JsonFunction) -> Result<Vec<ScalarOverload>, FunctionCatalogError> {
    use JsonFunction::*;
    use TypeSpec as T;
    let overload = |signature, factory| declaration(operation, signature, factory);
    let (signature, factory) = match operation {
        Scalar => {
            return [
                T::Unknown,
                T::Boolean,
                T::Int8,
                T::Int16,
                T::Int32,
                T::Int64,
                T::Float32,
                T::Float64,
                T::SqlDecimal,
                T::Number,
                T::Character(CharacterKind::Varchar, CharacterWidth::Argument("x")),
                T::Character(CharacterKind::Char, CharacterWidth::Argument("x")),
                T::Date,
                T::Time("p"),
                T::TimeWithTimeZone("p"),
                T::Timestamp("p"),
                T::TimestampWithTimeZone("p"),
            ]
            .into_iter()
            .map(|ty| {
                overload(
                    Signature::new(vec![ty], T::Json).with_exact_inputs(),
                    RowKernelFactory::new(scalar::ScalarInput),
                )
            })
            .collect();
        }
        Parse | ReadText { .. } => (
            Signature::new(vec![T::JsonText], T::Json),
            RowKernelFactory::new(scalar::ParseText(operation)),
        ),
        Format => (
            Signature::new(vec![T::JsonDocument], T::Utf8).with_explicit_result_layout(),
            RowKernelFactory::new(scalar::Format),
        ),
        ReadBinary {
            encoding,
            null_on_error,
        } => (
            Signature::new(vec![T::JsonBinary], T::Json),
            RowKernelFactory::new(encoding::Read {
                encoding,
                null_on_error,
            }),
        ),
        SerializeBinary(encoding) => (
            Signature::new(vec![T::JsonDocument], T::Binary).with_explicit_result_layout(),
            RowKernelFactory::new(encoding::Write(encoding)),
        ),
        Array { null_on_null } => (
            Signature::json_array(),
            RowKernelFactory::new(constructors::Array { null_on_null }),
        ),
        Object {
            null_on_null,
            unique,
        } => (
            Signature::json_pairs(),
            RowKernelFactory::new(constructors::Object {
                null_on_null,
                unique,
            }),
        ),
    };
    Ok(vec![overload(signature, factory)?])
}

fn declaration(
    operation: JsonFunction,
    signature: Signature,
    factory: RowKernelFactory,
) -> Result<ScalarOverload, FunctionCatalogError> {
    let effects = FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: if operation.may_raise() {
            FunctionIntrinsicRowError::MayRaise
        } else {
            FunctionIntrinsicRowError::NoRowError
        },
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: if operation.constructs() {
            FunctionNullBehavior::CalledOnNull
        } else {
            FunctionNullBehavior::Strict
        },
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    };
    Ok(ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature,
        effects,
        implementation_id: PureImplementationId::try_new(format!(
            "builtin.scalar/{}/json-value-v1",
            operation.name()
        ))?,
        result_type: if operation.constructs() {
            Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: false }))
        } else if operation.null_on_error() {
            Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true }))
        } else {
            Some(|args, _, _| {
                Ok(ScalarResultType::Declared {
                    nullable: args[0].nullable(),
                })
            })
        },
        static_row_error: None,
        preimage: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(factory),
    })
}

fn internal(message: &str) -> KernelFailure {
    KernelFailure::Internal(KernelDiagnostic::new(message))
}

fn required<T>(value: Option<T>) -> Result<T, KernelFailure> {
    value.ok_or_else(|| internal("strict JSON row received SQL NULL"))
}

fn data(reason: FailureReason, message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(reason),
        message,
    ))
}

fn corrupt(error: JsonValueError) -> RowFailure {
    KernelFailure::from_domain(error).into()
}

fn format_failure(error: JsonError) -> RowFailure {
    match error {
        JsonError::Host(cause) => cause.into(),
        JsonError::Value(cause) => corrupt(cause),
        JsonError::Depth => corrupt(JsonValueError::Depth),
        JsonError::InvalidText(_) => {
            internal("unexpected input syntax error while rendering JSON").into()
        }
    }
}

fn item_failure(error: JsonError, reason: FailureReason) -> RowFailure {
    match error {
        JsonError::InvalidText(_) => data(reason, "Invalid JSON input"),
        JsonError::Depth => data(reason, "JSON nesting depth exceeds 1024"),
        other => format_failure(other),
    }
}

fn finish_read(
    result: Result<Vec<u8>, JsonError>,
    reason: FailureReason,
    null_on_error: bool,
    writer: &mut JsonWriter<'_, '_>,
) -> Result<RowResult<()>, RowFailure> {
    match result.map_err(|error| item_failure(error, reason)) {
        Ok(bytes) => {
            writer.append(&bytes)?;
            Ok(RowResult::Value(()))
        }
        Err(RowFailure::Data(_)) if null_on_error => Ok(RowResult::Null),
        Err(error) => Err(error),
    }
}

macro_rules! stateless {
    () => {
        type State = ();
        fn prepare(
            &self,
            _: &ScalarCallContract,
            _: FunctionBindingRequest<'_>,
            _: &dyn PureCompileControl,
        ) -> Result<Self::State, KernelFailure> {
            Ok(())
        }
    };
}
use stateless;
