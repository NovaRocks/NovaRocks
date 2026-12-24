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

//! Declaration and implementation slots for builtin scalar authors.

pub mod batch;
pub use batch::{
    BatchAlgorithm, FunctionDependencies, FunctionDependency, ResolvedDependency, batch,
};

use crate::{FunctionBindingError, FunctionValueType, FunctionVisibility, PureImplementationId};

pub use crate::signature::{
    CharacterWidth, ComparisonDomain, DecimalResult, IntervalPattern, NestedOperation, Signature,
    TypePath, TypeSpec, TypeStep, render_value_type, write_type_name,
};
pub use arrow_buffer::i256;
pub use arrow_schema::DataType;
pub use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CharacterKind, CompileCheckpoints, DecimalOverflowPolicy,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, NumberRef,
    ObservableEffects, PICOS_PER_DAY, PureCompileControl, SemanticParameterKey,
    SemanticParameterValue, TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType,
    TemporalValue, ValueKind,
};

mod exact;
pub(crate) mod relation;
pub use exact::{ExactPattern, TEMPORAL_SYNTAX_NAME, TemporalSyntax};
pub use relation::{ValueRelation, row_field_ordinal};
pub mod collection_lambda;
pub mod control;
mod diagnostic;
pub mod dynamic;
pub mod fixed;
pub mod struct_field_resolution;
pub mod table;
pub use registration::unavailable_scalar;
mod protocol;
pub use protocol::{Implementation, ProtocolOverload, RegisteredOverloads, register_overloads};
pub(crate) mod registration;
pub mod row;

pub use diagnostic::{ScalarCallDiagnostic, diagnose_unmatched_scalar};

pub fn scalar_overload_id(
    name: &str,
    canonical: &str,
) -> Result<crate::FunctionOverloadId, novarocks_scalar_types::FunctionIdentityError> {
    crate::FunctionOverloadId::try_new(format!("builtin.scalar/{name}/{canonical}"))
}

/// Facts that belong to the scalar name and are shared by all its authors.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScalarFunctionFacts {
    pub name: &'static str,
    pub visibility: FunctionVisibility,
    pub description: &'static str,
}

/// A contributor's ordered overloads for a scalar name.
pub struct ScalarPartialDefinition<S = Signature> {
    pub facts: ScalarFunctionFacts,
    pub overloads: Vec<ScalarOverload<S>>,
}

/// Verify the implementation needed by a winner without selecting a different overload.
pub type OperationRequirement = fn(
    arguments: &[FunctionValueType],
    result: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError>;

/// Derive the result from the current applicable candidate's exact bindings.
pub type ResultTypeHook = fn(
    arguments: &[FunctionValueType],
    declared_result: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError>;

/// Result facts to materialize in the binding's type creation scope.
pub enum ScalarResultType {
    Declared {
        nullable: bool,
    },
    Argument {
        index: usize,
        nullable: bool,
    },
    /// Take an exact nested declaration and change only its root nullability.
    Child {
        path: TypePath,
        nullable: bool,
    },
    /// Wrap an exact declaration in a List, retaining the element's nullability.
    Array {
        element: TypePath,
        nullable: bool,
    },
    /// Construct an unordered MAP with required keys and nullable values.
    Map {
        key: TypePath,
        value: TypePath,
        nullable: bool,
    },
    Temporal {
        ty: TemporalType,
        nullable: bool,
    },
    Decimal128 {
        precision: u8,
        scale: i8,
        nullable: bool,
    },
}

/// Narrow the declaration using only the selected types, without preparing a call.
pub type StaticRowErrorHook = fn(
    selected: &crate::FunctionBindingSelection,
    work: &mut CompileCheckpoints<'_>,
) -> Result<crate::FunctionIntrinsicRowError, FunctionBindingError>;

/// Refine the original use effects under the exact selected call.
pub type RefineEffectsHook = fn(
    input: crate::CallEffectInput<'_>,
    base: CallEffects,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CallEffects, FunctionBindingError>;

/// A statically declared signature and the implementation that executes it.
pub struct ScalarOverload<S = Signature> {
    pub signature: S,
    pub effects: FunctionEffectDeclaration,
    pub implementation_id: PureImplementationId,
    pub dependencies: Vec<FunctionDependency>,
    pub may_raise_invocation_data: bool,
    pub result_type: Option<ResultTypeHook>,
    pub static_row_error: Option<StaticRowErrorHook>,
    pub refine_effects: Option<RefineEffectsHook>,
    pub preimage: Option<crate::preimage::PreimageHook>,
    pub implementation: ScalarImplementation,
}

/// Ordinary SQL candidates compete by argument types. Exact patterns also
/// require an authorized purpose and a complete target.
pub enum ScalarPattern {
    Ordinary(Signature),
    Exact(ExactPattern),
    Relation(ValueRelation),
}

impl From<ValueRelation> for ScalarPattern {
    fn from(relation: ValueRelation) -> Self {
        Self::Relation(relation)
    }
}

impl From<Signature> for ScalarPattern {
    fn from(signature: Signature) -> Self {
        Self::Ordinary(signature)
    }
}

impl From<ExactPattern> for ScalarPattern {
    fn from(pattern: ExactPattern) -> Self {
        Self::Exact(pattern)
    }
}

impl<S: Into<ScalarPattern>> ScalarOverload<S> {
    fn into_pattern(self) -> ScalarOverload<ScalarPattern> {
        ScalarOverload {
            signature: self.signature.into(),
            effects: self.effects,
            implementation_id: self.implementation_id,
            dependencies: self.dependencies,
            may_raise_invocation_data: self.may_raise_invocation_data,
            result_type: self.result_type,
            static_row_error: self.static_row_error,
            refine_effects: self.refine_effects,
            preimage: self.preimage,
            implementation: self.implementation,
        }
    }
}

pub enum ScalarImplementation {
    Row(row::RowKernelFactory),
    Batch(batch::BatchKernelFactory),
}
