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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Design: ADR-0244 (docs/adr/ADR-0244-operators-are-identified-catalogue-functions.md)
use crate::{
    ArithmeticOperator, ComparisonOperator, FunctionArgumentType, FunctionId, FunctionKind,
    FunctionOverloadId, FunctionValueType, ValueKind,
};
use arrow_schema::DataType;

/// SQL operator identities backed by ordinary installed scalar functions.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum OperatorFunction {
    Negation,
    BooleanNot,
    Like,
    InList,
    ArraySubscript,
    VariantSubscript,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Equal,
    SubqueryFloatEqual,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    Identical,
    Distinct,
    TemporalAdd,
    TemporalSubtract,
    TemporalMultiply,
    TemporalDivide,
    TemporalNegation,
}

impl OperatorFunction {
    pub const ALL: [Self; 25] = [
        Self::Negation,
        Self::BooleanNot,
        Self::Like,
        Self::InList,
        Self::Add,
        Self::Subtract,
        Self::Multiply,
        Self::Divide,
        Self::Modulo,
        Self::Equal,
        Self::SubqueryFloatEqual,
        Self::NotEqual,
        Self::LessThan,
        Self::LessThanOrEqual,
        Self::GreaterThan,
        Self::GreaterThanOrEqual,
        Self::Identical,
        Self::Distinct,
        Self::ArraySubscript,
        Self::VariantSubscript,
        Self::TemporalAdd,
        Self::TemporalSubtract,
        Self::TemporalMultiply,
        Self::TemporalDivide,
        Self::TemporalNegation,
    ];

    pub const fn catalog_name(self) -> &'static str {
        match self {
            Self::Negation => "__negate",
            Self::BooleanNot => "__operator_not",
            Self::Like => "__operator_like",
            Self::InList => "__operator_in",
            Self::ArraySubscript => "__array_subscript",
            Self::VariantSubscript => "__variant_subscript",
            Self::Add => "__operator_add",
            Self::Subtract => "__operator_subtract",
            Self::Multiply => "__operator_multiply",
            Self::Divide => "__operator_divide",
            Self::Modulo => "__operator_modulo",
            Self::Equal => "__operator_equal",
            Self::SubqueryFloatEqual => "__subquery_float_equal",
            Self::NotEqual => "__operator_not_equal",
            Self::LessThan => "__operator_less_than",
            Self::LessThanOrEqual => "__operator_less_than_or_equal",
            Self::GreaterThan => "__operator_greater_than",
            Self::GreaterThanOrEqual => "__operator_greater_than_or_equal",
            Self::Identical => "__operator_identical",
            Self::Distinct => "__operator_distinct",
            Self::TemporalAdd => "__temporal_add",
            Self::TemporalSubtract => "__temporal_subtract",
            Self::TemporalMultiply => "__temporal_multiply",
            Self::TemporalDivide => "__temporal_divide",
            Self::TemporalNegation => "__temporal_negate",
        }
    }

    pub const fn function_id_text(self) -> &'static str {
        match self {
            Self::Negation => "builtin.scalar/__negate/v1",
            Self::BooleanNot => "builtin.scalar/__operator_not/v1",
            Self::Like => "builtin.scalar/__operator_like/v1",
            Self::InList => "builtin.scalar/__operator_in/v1",
            Self::ArraySubscript => "builtin.scalar/__array_subscript/v1",
            Self::VariantSubscript => "builtin.scalar/__variant_subscript/v1",
            Self::Add => "builtin.scalar/__operator_add/v1",
            Self::Subtract => "builtin.scalar/__operator_subtract/v1",
            Self::Multiply => "builtin.scalar/__operator_multiply/v1",
            Self::Divide => "builtin.scalar/__operator_divide/v1",
            Self::Modulo => "builtin.scalar/__operator_modulo/v1",
            Self::Equal => "builtin.scalar/__operator_equal/v1",
            Self::SubqueryFloatEqual => "builtin.scalar/__subquery_float_equal/v1",
            Self::NotEqual => "builtin.scalar/__operator_not_equal/v1",
            Self::LessThan => "builtin.scalar/__operator_less_than/v1",
            Self::LessThanOrEqual => "builtin.scalar/__operator_less_than_or_equal/v1",
            Self::GreaterThan => "builtin.scalar/__operator_greater_than/v1",
            Self::GreaterThanOrEqual => "builtin.scalar/__operator_greater_than_or_equal/v1",
            Self::Identical => "builtin.scalar/__operator_identical/v1",
            Self::Distinct => "builtin.scalar/__operator_distinct/v1",
            Self::TemporalAdd => "builtin.scalar/__temporal_add/v1",
            Self::TemporalSubtract => "builtin.scalar/__temporal_subtract/v1",
            Self::TemporalMultiply => "builtin.scalar/__temporal_multiply/v1",
            Self::TemporalDivide => "builtin.scalar/__temporal_divide/v1",
            Self::TemporalNegation => "builtin.scalar/__temporal_negate/v1",
        }
    }

    pub const IN_LIST_OVERLOAD: &str = "builtin.scalar/__operator_in/candidate-group-v1";
}

/// The domain constrained on both operands of one comparison declaration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComparisonDomain {
    Equality,
    Identity,
    Ordering,
    FloatEquality,
}

impl ComparisonDomain {
    /// The parameter spelling also supplies the exact binary signature used
    /// by frozen readers. This never identifies an operation by itself.
    const fn declaration(self) -> (&'static str, &'static str) {
        macro_rules! pair {
            ($parameter:literal) => {
                (
                    $parameter,
                    concat!("(", $parameter, ",", $parameter, ")->bool"),
                )
            };
        }
        match self {
            Self::Equality => pair!("comparable<T>"),
            Self::Identity => pair!("identical<T>"),
            Self::Ordering => pair!("orderable<T>"),
            Self::FloatEquality => pair!("floating<T>"),
        }
    }

    pub const fn parameter(self) -> &'static str {
        self.declaration().0
    }

    pub const fn signature(self) -> &'static str {
        self.declaration().1
    }
}

impl OperatorFunction {
    pub const fn comparison_domain(self) -> Option<ComparisonDomain> {
        Some(match self {
            Self::Equal | Self::NotEqual => ComparisonDomain::Equality,
            Self::Identical | Self::Distinct => ComparisonDomain::Identity,
            Self::LessThan
            | Self::LessThanOrEqual
            | Self::GreaterThan
            | Self::GreaterThanOrEqual => ComparisonDomain::Ordering,
            Self::SubqueryFloatEqual => ComparisonDomain::FloatEquality,
            _ => return None,
        })
    }

    /// Recognize an exact comparison declaration, independently of the
    /// consumer's operation set, operand provenance and installation checks.
    pub fn selected_comparison(
        function: &FunctionId,
        kind: FunctionKind,
        overload: &FunctionOverloadId,
        arguments: &[FunctionArgumentType],
        result: &FunctionValueType,
    ) -> Option<Self> {
        let operator = Self::from_function_id(function)?;
        let domain = operator.comparison_domain()?;
        let [
            FunctionArgumentType::Value(left),
            FunctionArgumentType::Value(right),
        ] = arguments
        else {
            return None;
        };
        if kind != FunctionKind::Scalar
            || !matches!(
                result.value_type().kind(),
                ValueKind::Scalar(DataType::Boolean)
            )
            || (operator.is_null_safe_comparison() && result.nullable())
            || (domain == ComparisonDomain::FloatEquality
                && (!matches!(
                    left.value_type().kind(),
                    ValueKind::Scalar(DataType::Float32 | DataType::Float64)
                ) || left.data_type() != right.data_type()))
        {
            return None;
        }
        let prefix = operator.function_id_text().strip_suffix("v1")?;
        (overload.as_str().strip_prefix(prefix)? == domain.signature()).then_some(operator)
    }

    /// Materialize the declared key when constructing a neutral call fixture.
    pub fn comparison_overload(self) -> Option<FunctionOverloadId> {
        let signature = self.comparison_domain()?.signature();
        let prefix = self.function_id_text().strip_suffix("v1")?;
        Some(
            FunctionOverloadId::try_new(format!("{prefix}{signature}"))
                .expect("valid comparison overload"),
        )
    }

    pub const fn arithmetic(self) -> Option<ArithmeticOperator> {
        Some(match self {
            Self::Add => ArithmeticOperator::Add,
            Self::Subtract => ArithmeticOperator::Subtract,
            Self::Multiply => ArithmeticOperator::Multiply,
            Self::Divide => ArithmeticOperator::Divide,
            Self::Modulo => ArithmeticOperator::Modulo,
            _ => return None,
        })
    }

    pub const fn comparison(self) -> Option<ComparisonOperator> {
        Some(match self {
            Self::Equal => ComparisonOperator::Eq,
            Self::NotEqual => ComparisonOperator::Ne,
            Self::LessThan => ComparisonOperator::Lt,
            Self::LessThanOrEqual => ComparisonOperator::Le,
            Self::GreaterThan => ComparisonOperator::Gt,
            Self::GreaterThanOrEqual => ComparisonOperator::Ge,
            _ => return None,
        })
    }

    pub const fn is_null_safe_comparison(self) -> bool {
        matches!(self, Self::Identical | Self::Distinct)
    }

    pub const fn is_infix(self) -> bool {
        !matches!(
            self,
            Self::Negation
                | Self::BooleanNot
                | Self::InList
                | Self::ArraySubscript
                | Self::VariantSubscript
                | Self::TemporalNegation
        )
    }

    pub const fn sql(self) -> &'static str {
        match self {
            Self::Negation | Self::TemporalNegation => "-",
            Self::BooleanNot => "NOT",
            Self::Like => "LIKE",
            Self::InList => "IN",
            Self::Add | Self::TemporalAdd => "+",
            Self::Subtract | Self::TemporalSubtract => "-",
            Self::Multiply | Self::TemporalMultiply => "*",
            Self::Divide | Self::TemporalDivide => "/",
            Self::Modulo => "%",
            Self::Equal | Self::SubqueryFloatEqual => "=",
            Self::NotEqual => "<>",
            Self::LessThan => "<",
            Self::LessThanOrEqual => "<=",
            Self::GreaterThan => ">",
            Self::GreaterThanOrEqual => ">=",
            Self::Identical => "IS NOT DISTINCT FROM",
            Self::Distinct => "IS DISTINCT FROM",
            Self::ArraySubscript | Self::VariantSubscript => "[]",
        }
    }

    pub fn function_id(self) -> FunctionId {
        FunctionId::try_new(self.function_id_text()).expect("valid built-in operator identity")
    }

    pub fn from_function_id(id: &FunctionId) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|operator| operator.function_id_text() == id.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comparison_readers_require_the_original_declaration_and_operand_shape() {
        use super::*;
        use FunctionArgumentType::Value;
        use OperatorFunction::{Equal, Identical, SubqueryFloatEqual};
        let argument = Value(FunctionValueType::new(DataType::Float64, true));
        let pair = [argument.clone(), argument.clone()];
        let nullable = FunctionValueType::new(DataType::Boolean, true);
        let required = FunctionValueType::new(DataType::Boolean, false);
        let recognize = |operator: OperatorFunction,
                         kind,
                         key: OperatorFunction,
                         arguments: &[FunctionArgumentType],
                         result: &FunctionValueType| {
            OperatorFunction::selected_comparison(
                &operator.function_id(),
                kind,
                &key.comparison_overload().unwrap(),
                arguments,
                result,
            )
        };
        let scalar = FunctionKind::Scalar;
        for (op, result) in [
            (Equal, &nullable),
            (Identical, &required),
            (SubqueryFloatEqual, &nullable),
        ] {
            assert_eq!(recognize(op, scalar, op, &pair, result), Some(op));
            assert_eq!(
                recognize(op, FunctionKind::Aggregate, op, &pair, result),
                None
            );
            assert_eq!(recognize(op, scalar, op, &pair[..1], result), None);
            assert_eq!(
                recognize(
                    op,
                    scalar,
                    op,
                    &pair,
                    &FunctionValueType::new(DataType::Int64, false)
                ),
                None
            );
            for other in [Equal, Identical, SubqueryFloatEqual] {
                if op != other {
                    assert_eq!(recognize(op, scalar, other, &pair, result), None);
                }
            }
        }
        assert_eq!(
            recognize(Identical, scalar, Identical, &pair, &nullable),
            None
        );
        let mixed = [
            argument,
            Value(FunctionValueType::new(DataType::Float32, true)),
        ];
        assert_eq!(
            recognize(
                SubqueryFloatEqual,
                scalar,
                SubqueryFloatEqual,
                &mixed,
                &nullable
            ),
            None
        );
    }

    #[test]
    fn operator_identities_round_trip() {
        for operator in OperatorFunction::ALL {
            assert_eq!(
                OperatorFunction::from_function_id(&operator.function_id()),
                Some(operator)
            );
        }
        let other = FunctionId::try_new("builtin.scalar/abs/v1").unwrap();
        assert_eq!(OperatorFunction::from_function_id(&other), None);
    }
}
