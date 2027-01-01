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

//! SQL analyze-domain user errors and their stable descriptors.
// Design: ADR-0095 (docs/adr/ADR-0095-typed-sql-analyze-errors-and-wire-mapping.md)

use std::fmt;

use novarocks_sql_parser::Span;
use novarocks_user_error::{
    ErrorCodeDescriptor, ErrorCodeId, ErrorCodeStatus, ErrorPhase, RetryClass, UserError,
};

const TABLE_REDIRECTION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.table_redirection"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNKNOWN_TABLE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unknown_table"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNKNOWN_CATALOG: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unknown_catalog"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNKNOWN_SCHEMA: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unknown_schema"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TABLE_REFERENCE_CATALOG_NOT_FOUND: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.table_reference_catalog_not_found"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TABLE_REFERENCE_SCHEMA_NOT_FOUND: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.table_reference_schema_not_found"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TABLE_REFERENCE_NOT_FOUND: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.table_reference_not_found"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNKNOWN_COLUMN: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unknown_column"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const PERMISSION_DENIED: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.permission_denied"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNKNOWN_FUNCTION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unknown_function"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const FUNCTION_IMPLEMENTATION_MISSING: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.function_implementation_missing"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const OPERATOR_NOT_FOUND: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.operator_not_found"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNKNOWN_TYPE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unknown_type"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const AMBIGUOUS_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.ambiguous_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const AMBIGUOUS_FUNCTION_CALL: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.ambiguous_function_call"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const FUNCTION_NOT_AGGREGATE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.function_not_aggregate"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_ROW_FILTER: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_row_filter"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_COLUMN_MASK: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_column_mask"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const EXPRESSION_NOT_SCALAR: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.expression_not_scalar"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const EXPRESSION_NOT_IN_DISTINCT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.expression_not_in_distinct"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const NESTED_WINDOW: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.nested_window"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_ROW_PATTERN: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_row_pattern"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_PATTERN_RECOGNITION_FUNCTION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_pattern_recognition_function"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_PROCESSING_MODE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_processing_mode"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const NESTED_AGGREGATION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.nested_aggregation"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_NAVIGATION_NESTING: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_navigation_nesting"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_LABEL: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_label"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const NESTED_ROW_PATTERN_RECOGNITION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.nested_row_pattern_recognition"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TABLE_HAS_NO_COLUMNS: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.table_has_no_columns"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_RANGE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_range"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const NULL_TREATMENT_NOT_ALLOWED: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.null_treatment_not_allowed"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const EXPRESSION_NOT_AGGREGATE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.expression_not_aggregate"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_OVER: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_over"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_ORDER_BY: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_order_by"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_ORDER_BY: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_order_by"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_WINDOW_REFERENCE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_window_reference"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TOO_MANY_GROUPING_SETS: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.too_many_grouping_sets"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_PARTITION_BY: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_partition_by"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_WINDOW_FRAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_window_frame"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TYPE_MISMATCH: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.type_mismatch"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_GRACE_PERIOD: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_grace_period"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_LITERAL: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_literal"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const NUMERIC_OUT_OF_RANGE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.numeric_out_of_range"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_COPARTITIONING: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_copartitioning"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_TABLE_FUNCTION_INVOCATION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_table_function_invocation"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const DUPLICATE_RANGE_VARIABLE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.duplicate_range_variable"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_SCHEMA_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_schema_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_ARGUMENT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_argument"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_ARGUMENT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_argument"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_FUNCTION_ARGUMENT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_function_argument"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const EXPRESSION_NOT_CONSTANT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.expression_not_constant"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_TYPE_ARGUMENT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_type_argument"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_ANALYZE_PROPERTY: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_analyze_property"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const TOO_MANY_ARGUMENTS: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.too_many_arguments"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_QUERY_SHAPE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_query_shape"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNSUPPORTED_EXPRESSION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unsupported_expression"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNAVAILABLE_IMPLEMENTATION: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unavailable_implementation"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNSUPPORTED_QUERY_SHAPE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unsupported_query_shape"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_COLUMN_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_column_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const DUPLICATE_COLUMN_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.duplicate_column_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_COLUMN_ALIASES: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_column_aliases"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISMATCHED_COLUMN_ALIASES: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.mismatched_column_aliases"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_VIEW: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_view"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const VIEW_IS_STALE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.view_is_stale"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const VIEW_IS_RECURSIVE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.view_is_recursive"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INTERNAL: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.internal"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};

/// All SQL analyze-domain descriptors. The independent manifest tool is their
/// only permitted aggregate owner.
const JSON_PATH_SYNTAX: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.json_path_syntax"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_JSON_PATH: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_json_path"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const DUPLICATE_PARAMETER_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.duplicate_parameter_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const DUPLICATE_COLUMN_OR_PATH_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.duplicate_column_or_path_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const MISSING_PATH_NAME: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.missing_path_name"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_PLAN: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_plan"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const INVALID_COLUMN_REFERENCE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.invalid_column_reference"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
const UNSUPPORTED_SUBQUERY: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.analyze.unsupported_subquery"),
    phase: ErrorPhase::Analyze,
    status: ErrorCodeStatus::Active,
};
pub const ERROR_CODE_DESCRIPTORS: &[ErrorCodeDescriptor] = &[
    JSON_PATH_SYNTAX,
    INVALID_JSON_PATH,
    DUPLICATE_PARAMETER_NAME,
    DUPLICATE_COLUMN_OR_PATH_NAME,
    MISSING_PATH_NAME,
    INVALID_PLAN,
    INVALID_COLUMN_REFERENCE,
    UNSUPPORTED_SUBQUERY,
    TABLE_REDIRECTION,
    UNKNOWN_TABLE,
    UNKNOWN_CATALOG,
    UNKNOWN_SCHEMA,
    TABLE_REFERENCE_CATALOG_NOT_FOUND,
    TABLE_REFERENCE_SCHEMA_NOT_FOUND,
    TABLE_REFERENCE_NOT_FOUND,
    UNKNOWN_COLUMN,
    PERMISSION_DENIED,
    UNKNOWN_FUNCTION,
    FUNCTION_IMPLEMENTATION_MISSING,
    OPERATOR_NOT_FOUND,
    UNKNOWN_TYPE,
    AMBIGUOUS_FUNCTION_CALL,
    AMBIGUOUS_NAME,
    TYPE_MISMATCH,
    FUNCTION_NOT_AGGREGATE,
    INVALID_ROW_FILTER,
    INVALID_COLUMN_MASK,
    EXPRESSION_NOT_SCALAR,
    EXPRESSION_NOT_IN_DISTINCT,
    NESTED_WINDOW,
    INVALID_RANGE,
    INVALID_ROW_PATTERN,
    INVALID_PATTERN_RECOGNITION_FUNCTION,
    INVALID_PROCESSING_MODE,
    NESTED_AGGREGATION,
    INVALID_NAVIGATION_NESTING,
    INVALID_LABEL,
    NESTED_ROW_PATTERN_RECOGNITION,
    TABLE_HAS_NO_COLUMNS,
    NULL_TREATMENT_NOT_ALLOWED,
    EXPRESSION_NOT_AGGREGATE,
    MISSING_OVER,
    MISSING_ORDER_BY,
    INVALID_ORDER_BY,
    INVALID_WINDOW_REFERENCE,
    TOO_MANY_GROUPING_SETS,
    INVALID_PARTITION_BY,
    INVALID_WINDOW_FRAME,
    INVALID_GRACE_PERIOD,
    INVALID_LITERAL,
    NUMERIC_OUT_OF_RANGE,
    INVALID_COPARTITIONING,
    INVALID_TABLE_FUNCTION_INVOCATION,
    DUPLICATE_RANGE_VARIABLE,
    MISSING_SCHEMA_NAME,
    INVALID_ARGUMENT,
    MISSING_ARGUMENT,
    INVALID_FUNCTION_ARGUMENT,
    EXPRESSION_NOT_CONSTANT,
    INVALID_TYPE_ARGUMENT,
    INVALID_ANALYZE_PROPERTY,
    TOO_MANY_ARGUMENTS,
    INVALID_QUERY_SHAPE,
    UNSUPPORTED_EXPRESSION,
    UNAVAILABLE_IMPLEMENTATION,
    UNSUPPORTED_QUERY_SHAPE,
    MISSING_COLUMN_NAME,
    DUPLICATE_COLUMN_NAME,
    MISSING_COLUMN_ALIASES,
    MISMATCHED_COLUMN_ALIASES,
    INVALID_VIEW,
    VIEW_IS_STALE,
    VIEW_IS_RECURSIVE,
    INTERNAL,
];

/// The semantic category owned by SQL analysis.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AnalyzeErrorKind {
    TableRedirection,
    UnknownTable,
    UnknownCatalog,
    UnknownSchema,
    TableReferenceCatalogNotFound,
    TableReferenceSchemaNotFound,
    TableReferenceNotFound,
    UnknownColumn,
    PermissionDenied,
    UnknownFunction,
    FunctionImplementationMissing,
    OperatorNotFound,
    UnknownType,
    AmbiguousFunctionCall,
    AmbiguousName,
    TypeMismatch,
    FunctionNotAggregate,
    InvalidRowFilter,
    InvalidColumnMask,
    ExpressionNotScalar,
    ExpressionNotInDistinct,
    NestedWindow,
    InvalidRange,
    InvalidRowPattern,
    InvalidPatternRecognitionFunction,
    InvalidProcessingMode,
    NestedAggregation,
    InvalidNavigationNesting,
    InvalidLabel,
    NestedRowPatternRecognition,
    TableHasNoColumns,
    NullTreatmentNotAllowed,
    ExpressionNotAggregate,
    MissingOver,
    MissingOrderBy,
    InvalidOrderBy,
    InvalidWindowReference,
    TooManyGroupingSets,
    InvalidPartitionBy,
    InvalidWindowFrame,
    InvalidGracePeriod,
    InvalidLiteral,
    JsonPathSyntax,
    InvalidJsonPath,
    DuplicateParameterName,
    DuplicateColumnOrPathName,
    MissingPathName,
    InvalidPlan,
    InvalidColumnReference,
    NumericOutOfRange,
    InvalidCopartitioning,
    InvalidTableFunctionInvocation,
    DuplicateRangeVariable,
    MissingSchemaName,
    InvalidArgument,
    MissingArgument,
    InvalidFunctionArgument,
    ExpressionNotConstant,
    InvalidTypeArgument,
    InvalidAnalyzeProperty,
    TooManyArguments,
    InvalidQueryShape,
    UnsupportedExpression,
    UnsupportedSubquery,
    /// The exact bound definition depends on refresh-varying effects.
    MvDefinitionEffect,
    /// A bound overload has no installed pure implementation.
    UnavailableImplementation,
    UnsupportedQueryShape,
    MissingColumnName,
    DuplicateColumnName,
    MissingColumnAliases,
    MismatchedColumnAliases,
    InvalidView,
    ViewIsStale,
    ViewIsRecursive,
    Internal,
}

impl AnalyzeErrorKind {
    /// Returns the sole descriptor for this semantic category.
    pub const fn descriptor(self) -> ErrorCodeDescriptor {
        match self {
            Self::TableRedirection => TABLE_REDIRECTION,
            Self::UnknownTable => UNKNOWN_TABLE,
            Self::UnknownCatalog => UNKNOWN_CATALOG,
            Self::UnknownSchema => UNKNOWN_SCHEMA,
            Self::TableReferenceCatalogNotFound => TABLE_REFERENCE_CATALOG_NOT_FOUND,
            Self::TableReferenceSchemaNotFound => TABLE_REFERENCE_SCHEMA_NOT_FOUND,
            Self::TableReferenceNotFound => TABLE_REFERENCE_NOT_FOUND,
            Self::UnknownColumn => UNKNOWN_COLUMN,
            Self::PermissionDenied => PERMISSION_DENIED,
            Self::UnknownFunction => UNKNOWN_FUNCTION,
            Self::FunctionImplementationMissing => FUNCTION_IMPLEMENTATION_MISSING,
            Self::OperatorNotFound => OPERATOR_NOT_FOUND,
            Self::UnknownType => UNKNOWN_TYPE,
            Self::AmbiguousFunctionCall => AMBIGUOUS_FUNCTION_CALL,
            Self::AmbiguousName => AMBIGUOUS_NAME,
            Self::TypeMismatch => TYPE_MISMATCH,
            Self::FunctionNotAggregate => FUNCTION_NOT_AGGREGATE,
            Self::InvalidRowFilter => INVALID_ROW_FILTER,
            Self::InvalidColumnMask => INVALID_COLUMN_MASK,
            Self::ExpressionNotScalar => EXPRESSION_NOT_SCALAR,
            Self::ExpressionNotInDistinct => EXPRESSION_NOT_IN_DISTINCT,
            Self::NestedWindow => NESTED_WINDOW,
            Self::InvalidRange => INVALID_RANGE,
            Self::InvalidRowPattern => INVALID_ROW_PATTERN,
            Self::InvalidPatternRecognitionFunction => INVALID_PATTERN_RECOGNITION_FUNCTION,
            Self::InvalidProcessingMode => INVALID_PROCESSING_MODE,
            Self::NestedAggregation => NESTED_AGGREGATION,
            Self::InvalidNavigationNesting => INVALID_NAVIGATION_NESTING,
            Self::InvalidLabel => INVALID_LABEL,
            Self::NestedRowPatternRecognition => NESTED_ROW_PATTERN_RECOGNITION,
            Self::TableHasNoColumns => TABLE_HAS_NO_COLUMNS,
            Self::NullTreatmentNotAllowed => NULL_TREATMENT_NOT_ALLOWED,
            Self::ExpressionNotAggregate => EXPRESSION_NOT_AGGREGATE,
            Self::MissingOver => MISSING_OVER,
            Self::MissingOrderBy => MISSING_ORDER_BY,
            Self::InvalidOrderBy => INVALID_ORDER_BY,
            Self::InvalidWindowReference => INVALID_WINDOW_REFERENCE,
            Self::TooManyGroupingSets => TOO_MANY_GROUPING_SETS,
            Self::InvalidPartitionBy => INVALID_PARTITION_BY,
            Self::InvalidWindowFrame => INVALID_WINDOW_FRAME,
            Self::InvalidGracePeriod => INVALID_GRACE_PERIOD,
            Self::InvalidLiteral => INVALID_LITERAL,
            Self::JsonPathSyntax => JSON_PATH_SYNTAX,
            Self::InvalidJsonPath => INVALID_JSON_PATH,
            Self::DuplicateParameterName => DUPLICATE_PARAMETER_NAME,
            Self::DuplicateColumnOrPathName => DUPLICATE_COLUMN_OR_PATH_NAME,
            Self::MissingPathName => MISSING_PATH_NAME,
            Self::InvalidPlan => INVALID_PLAN,
            Self::InvalidColumnReference => INVALID_COLUMN_REFERENCE,
            Self::NumericOutOfRange => NUMERIC_OUT_OF_RANGE,
            Self::InvalidCopartitioning => INVALID_COPARTITIONING,
            Self::InvalidTableFunctionInvocation => INVALID_TABLE_FUNCTION_INVOCATION,
            Self::DuplicateRangeVariable => DUPLICATE_RANGE_VARIABLE,
            Self::MissingSchemaName => MISSING_SCHEMA_NAME,
            Self::InvalidArgument => INVALID_ARGUMENT,
            Self::MissingArgument => MISSING_ARGUMENT,
            Self::InvalidFunctionArgument => INVALID_FUNCTION_ARGUMENT,
            Self::ExpressionNotConstant => EXPRESSION_NOT_CONSTANT,
            Self::InvalidTypeArgument => INVALID_TYPE_ARGUMENT,
            Self::InvalidAnalyzeProperty => INVALID_ANALYZE_PROPERTY,
            Self::TooManyArguments => TOO_MANY_ARGUMENTS,
            Self::InvalidQueryShape => INVALID_QUERY_SHAPE,
            Self::UnsupportedExpression | Self::MvDefinitionEffect => UNSUPPORTED_EXPRESSION,
            Self::UnsupportedSubquery => UNSUPPORTED_SUBQUERY,
            Self::UnavailableImplementation => UNAVAILABLE_IMPLEMENTATION,
            Self::UnsupportedQueryShape => UNSUPPORTED_QUERY_SHAPE,
            Self::MissingColumnName => MISSING_COLUMN_NAME,
            Self::DuplicateColumnName => DUPLICATE_COLUMN_NAME,
            Self::MissingColumnAliases => MISSING_COLUMN_ALIASES,
            Self::MismatchedColumnAliases => MISMATCHED_COLUMN_ALIASES,
            Self::InvalidView => INVALID_VIEW,
            Self::ViewIsStale => VIEW_IS_STALE,
            Self::ViewIsRecursive => VIEW_IS_RECURSIVE,
            Self::Internal => INTERNAL,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct StoredViewAnalysisCause {
    definition: Option<StoredDefinition>,
    source_sql: std::sync::Arc<str>,
    error: AnalyzeError,
}

/// The persisted definition whose source is being read, independent of its caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredDefinition {
    kind: StoredDefinitionKind,
    name: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoredDefinitionKind {
    View,
    MaterializedView,
}

impl StoredDefinition {
    pub fn view(name: impl Into<String>) -> Self {
        Self {
            kind: StoredDefinitionKind::View,
            name: name.into(),
        }
    }
    pub fn materialized_view(name: impl Into<String>) -> Self {
        Self {
            kind: StoredDefinitionKind::MaterializedView,
            name: name.into(),
        }
    }
    pub fn kind(&self) -> StoredDefinitionKind {
        self.kind
    }
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct StoredDefinitionSourceCause {
    definition: StoredDefinition,
    source_sql: std::sync::Arc<str>,
    parser_error: Option<novarocks_sql_parser::ParserError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum StoredDefinitionCause {
    Analysis(StoredViewAnalysisCause),
    Source(StoredDefinitionSourceCause),
}

/// A user-visible SQL analysis failure.
///
/// Direct failures at user AST nodes carry their parser-owned span. Synthetic
/// post-analysis invariants use `None`; callers must not fabricate a span.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AnalyzeError {
    kind: AnalyzeErrorKind,
    message: String,
    span: Option<Span>,
    source_sql: Option<std::sync::Arc<str>>,
    control: Option<novarocks_scalar_types::CompileControlError>,
    source: Option<novarocks_failure_types::SharedFailureCause>,
    view_cause: Option<Box<StoredDefinitionCause>>,
    policy: bool,
}

impl AnalyzeError {
    pub(crate) fn at_policy_reference(
        mut self,
        relation: &str,
        column: Option<&str>,
        span: Span,
    ) -> Self {
        if self.control.is_some() || self.source.is_some() {
            return self;
        }
        if !self.policy {
            self.message = match column {
                Some(name) => format!(
                    "Invalid column mask for '{relation}.{name}': {}",
                    self.message
                ),
                None => format!("Invalid row filter for '{relation}': {}", self.message),
            };
        }
        self.policy = true;
        self.source_sql = None;
        self.span = (!span.is_empty()).then_some(span);
        self
    }
    pub fn is_policy_error(&self) -> bool {
        self.policy
    }

    pub fn invalid_policy(mask: bool, message: impl Into<String>, span: Span) -> Self {
        let kind = if mask {
            AnalyzeErrorKind::InvalidColumnMask
        } else {
            AnalyzeErrorKind::InvalidRowFilter
        };
        Self::at(kind, message, span)
    }

    pub(crate) fn at(kind: AnalyzeErrorKind, message: impl Into<String>, span: Span) -> Self {
        Self::at_optional(kind, message, Some(span))
    }

    fn at_optional(kind: AnalyzeErrorKind, message: impl Into<String>, span: Option<Span>) -> Self {
        Self {
            kind,
            message: message.into(),
            span,
            source_sql: None,
            control: None,
            source: None,
            view_cause: None,
            policy: false,
        }
    }

    pub fn missing_column_name(message: impl Into<String>, span: impl Into<Option<Span>>) -> Self {
        Self::at_optional(
            AnalyzeErrorKind::MissingColumnName,
            message,
            span.into().filter(|span| !span.is_empty()),
        )
    }

    pub fn duplicate_column_name(
        message: impl Into<String>,
        span: impl Into<Option<Span>>,
    ) -> Self {
        Self::at_optional(
            AnalyzeErrorKind::DuplicateColumnName,
            message,
            span.into().filter(|span| !span.is_empty()),
        )
    }

    pub fn mismatched_column_aliases(
        message: impl Into<String>,
        span: impl Into<Option<Span>>,
    ) -> Self {
        Self::at_optional(
            AnalyzeErrorKind::MismatchedColumnAliases,
            message,
            span.into().filter(|span| !span.is_empty()),
        )
    }

    pub fn invalid_view(message: impl Into<String>, span: impl Into<Option<Span>>) -> Self {
        Self::at_optional(
            AnalyzeErrorKind::InvalidView,
            message,
            span.into().filter(|span| !span.is_empty()),
        )
    }

    pub(crate) fn invalid_view_from_analysis(
        view: &str,
        cause: AnalyzeError,
        source_sql: std::sync::Arc<str>,
        span: Span,
    ) -> Self {
        let mut error = Self::invalid_view(
            format!("Failed analyzing stored view '{view}': {cause}"),
            span,
        );
        error.view_cause = Some(Box::new(StoredDefinitionCause::Analysis(
            StoredViewAnalysisCause {
                definition: None,
                source_sql,
                error: cause,
            },
        )));
        error
    }

    /// Retain the actual parser failure together with the saved source it describes.
    /// Only the reference span belongs to the caller's statement.
    pub fn stored_definition_parse_failure(
        definition: StoredDefinition,
        source_sql: std::sync::Arc<str>,
        parser_error: novarocks_sql_parser::ParserError,
        reference_span: Option<Span>,
    ) -> Self {
        let public = parser_error.to_user_error(&source_sql);
        let detail = match public.location() {
            Some(location) => format!(
                "{} at {}:{}: {}",
                public.code(),
                location.line(),
                location.column(),
                public.message()
            ),
            None => format!("{}: {}", public.code(), public.message()),
        };
        let mut error = Self::invalid_view(
            format!(
                "Failed parsing stored view '{}': {detail}",
                definition.name()
            ),
            reference_span,
        );
        error.view_cause = Some(Box::new(StoredDefinitionCause::Source(
            StoredDefinitionSourceCause {
                definition,
                source_sql,
                parser_error: Some(parser_error),
            },
        )));
        error
    }

    /// The inner position belongs to the stored SQL, never to its caller.
    pub fn stored_definition_analysis_failure(
        definition: StoredDefinition,
        source_sql: std::sync::Arc<str>,
        cause: AnalyzeError,
    ) -> Self {
        let public = cause.to_user_error(Some(&source_sql));
        let position = public.location().map_or_else(String::new, |location| {
            format!(" at {}:{}", location.line(), location.column())
        });
        let mut error = Self::invalid_view(
            format!(
                "Failed analyzing stored view '{}': {}{position}: {}",
                definition.name(),
                public.code(),
                public.message()
            ),
            None,
        );
        error.view_cause = Some(Box::new(StoredDefinitionCause::Analysis(
            StoredViewAnalysisCause {
                definition: Some(definition),
                source_sql,
                error: cause,
            },
        )));
        error
    }

    /// REFRESH exposes the direct analysis cause while retaining the saved
    /// definition, its source position and the full diagnostic chain.
    pub fn into_definition_cause(mut self) -> Self {
        if let Some(StoredDefinitionCause::Analysis(cause)) = self.view_cause.as_deref() {
            self.kind = cause.error.kind();
        }
        self
    }

    pub fn stored_definition_not_query(
        definition: StoredDefinition,
        source_sql: std::sync::Arc<str>,
        reference_span: Option<Span>,
    ) -> Self {
        let mut error = Self::invalid_view(
            format!(
                "Stored view '{}' source must contain exactly one query",
                definition.name()
            ),
            reference_span,
        );
        error.view_cause = Some(Box::new(StoredDefinitionCause::Source(
            StoredDefinitionSourceCause {
                definition,
                source_sql,
                parser_error: None,
            },
        )));
        error
    }

    pub fn stored_definition(&self) -> Option<&StoredDefinition> {
        match self.view_cause.as_deref()? {
            StoredDefinitionCause::Analysis(cause) => cause
                .definition
                .as_ref()
                .or_else(|| cause.error.stored_definition()),
            StoredDefinitionCause::Source(cause) => Some(&cause.definition),
        }
    }

    /// Rebase only public context; the complete original error and its actual
    /// definition source remain together in the diagnostic cause chain.
    pub(crate) fn at_view_reference(self, source_sql: std::sync::Arc<str>, span: Span) -> Self {
        let mut outer = self.clone();
        outer.span = (!span.is_empty()).then_some(span);
        outer.source_sql = None;
        outer.view_cause = Some(Box::new(StoredDefinitionCause::Analysis(
            StoredViewAnalysisCause {
                definition: None,
                source_sql,
                error: self,
            },
        )));
        outer
    }

    pub fn stored_view_definition_source(&self) -> Option<&str> {
        match self.view_cause.as_deref()? {
            StoredDefinitionCause::Analysis(cause) => Some(&cause.source_sql),
            StoredDefinitionCause::Source(cause) => Some(&cause.source_sql),
        }
    }

    /// A memoized pure catalog selection has one semantic verdict, while
    /// each syntax occurrence owns its own coordinates (possibly in another
    /// stored definition). Relocate only that occurrence, never its kind.
    pub(crate) fn at_catalog_selection_reference(mut self, span: Span) -> Self {
        self.span = (!span.is_empty()).then_some(span);
        self
    }

    pub fn view_is_stale(message: impl Into<String>, span: impl Into<Option<Span>>) -> Self {
        Self::at_optional(
            AnalyzeErrorKind::ViewIsStale,
            message,
            span.into().filter(|span| !span.is_empty()),
        )
    }

    pub fn view_is_recursive(message: impl Into<String>, span: impl Into<Option<Span>>) -> Self {
        Self::at_optional(
            AnalyzeErrorKind::ViewIsRecursive,
            message,
            span.into().filter(|span| !span.is_empty()),
        )
    }

    pub(crate) fn system_table_lookup(
        failure: crate::system_table::SystemTableLookupError,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Self {
        use crate::system_table::SystemTableLookupError;
        let (kind, message) = match failure {
            SystemTableLookupError::CatalogNotFound => (
                AnalyzeErrorKind::UnknownCatalog,
                format!("catalog '{catalog}' does not exist"),
            ),
            SystemTableLookupError::SchemaNotFound => (
                AnalyzeErrorKind::UnknownSchema,
                format!("schema '{catalog}.{schema}' does not exist"),
            ),
            SystemTableLookupError::TableNotFound => (
                AnalyzeErrorKind::UnknownTable,
                format!("table '{catalog}.{schema}.{table}' does not exist"),
            ),
        };
        Self::at_optional(kind, message, None)
    }

    pub fn table_redirection(message: impl Into<String>) -> Self {
        Self::at(
            AnalyzeErrorKind::TableRedirection,
            message,
            novarocks_sql_parser::SYNTHETIC,
        )
    }

    pub fn unknown_table(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::UnknownTable, message, span)
    }

    pub(crate) fn missing_table_reference(
        missing: crate::compiler::CatalogRelationMissingKind,
        catalog: &str,
        schema: &str,
        table: &str,
        span: Span,
    ) -> Self {
        use crate::compiler::CatalogRelationMissingKind;
        let (kind, message) = match missing {
            CatalogRelationMissingKind::Catalog => (
                AnalyzeErrorKind::TableReferenceCatalogNotFound,
                format!("Catalog '{catalog}' not found"),
            ),
            CatalogRelationMissingKind::Schema => (
                AnalyzeErrorKind::TableReferenceSchemaNotFound,
                format!("Schema '{schema}' does not exist"),
            ),
            CatalogRelationMissingKind::Table => (
                AnalyzeErrorKind::TableReferenceNotFound,
                format!(
                    "Table '{}' does not exist",
                    [catalog, schema, table]
                        .map(|part| {
                            if part
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                            {
                                part.to_owned()
                            } else {
                                format!("\"{}\"", part.replace('"', "\"\""))
                            }
                        })
                        .join(".")
                ),
            ),
        };
        Self::at(kind, message, span)
    }

    pub fn invalid_analyze_property(message: impl Into<String>) -> Self {
        Self::at_optional(AnalyzeErrorKind::InvalidAnalyzeProperty, message, None)
    }

    pub fn unknown_column(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::UnknownColumn, message, span)
    }

    pub fn permission_denied(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::PermissionDenied, message, span)
    }

    pub fn unknown_function(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::UnknownFunction, message, span)
    }

    pub fn type_mismatch(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::TypeMismatch, message, span)
    }

    pub(crate) fn domain_source<E>(cause: E) -> Self
    where
        E: std::error::Error
            + novarocks_failure_types::OuterFailureProjection
            + Send
            + Sync
            + 'static,
    {
        Self::shared_domain_source(novarocks_failure_types::SharedFailureCause::new(cause))
    }

    pub(crate) fn shared_domain_source(
        source: novarocks_failure_types::SharedFailureCause,
    ) -> Self {
        Self {
            kind: AnalyzeErrorKind::Internal,
            message: source.detail().to_owned(),
            span: None,
            source_sql: None,
            control: None,
            source: Some(source),
            view_cause: None,
            policy: false,
        }
    }
    pub fn source_failure(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        self.source.as_ref()
    }

    pub(crate) fn numeric_out_of_range(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::NumericOutOfRange, message, span)
    }

    pub fn invalid_literal(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::InvalidLiteral, message, span)
    }

    pub fn too_many_arguments(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::TooManyArguments, message, span)
    }

    pub fn invalid_type_argument(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::InvalidTypeArgument, message, span)
    }

    pub fn invalid_argument(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::InvalidArgument, message, span)
    }

    pub(crate) fn missing_argument(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::MissingArgument, message, span)
    }

    pub(crate) fn invalid_function_argument(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::InvalidFunctionArgument, message, span)
    }

    pub(crate) fn expression_not_in_distinct(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::ExpressionNotInDistinct, message, span)
    }

    pub(crate) fn missing_order_by(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::MissingOrderBy, message, span)
    }

    pub(crate) fn invalid_window_frame(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::InvalidWindowFrame, message, span)
    }

    pub(crate) fn expression_not_constant(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::ExpressionNotConstant, message, span)
    }

    pub fn invalid_query_shape(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::InvalidQueryShape, message, span)
    }

    pub fn unsupported_expression(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::UnsupportedExpression, message, span)
    }

    /// Preserve an owner refusal until its real caller attaches AST context.
    pub(crate) fn unsupported_expression_without_span(message: impl Into<String>) -> Self {
        Self {
            kind: AnalyzeErrorKind::UnsupportedExpression,
            message: message.into(),
            span: None,
            source_sql: None,
            control: None,
            source: None,
            view_cause: None,
            policy: false,
        }
    }

    pub(crate) fn unsupported_type_depth() -> Self {
        let mut error = Self::domain_source(novarocks_scalar_types::ValueTypeError::TooDeep);
        error.kind = AnalyzeErrorKind::UnsupportedExpression;
        error
    }

    pub fn unsupported_query_shape(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::UnsupportedQueryShape, message, span)
    }

    /// Constructs a source-less internal failure. User-AST errors must use a
    /// semantic constructor above instead.
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            kind: AnalyzeErrorKind::Internal,
            message: message.into(),
            span: None,
            source_sql: None,
            control: None,
            source: None,
            view_cause: None,
            policy: false,
        }
    }

    /// Preserve outer compilation control across the analyzer boundary.
    /// Compiler callers extract this category before user-error projection.
    pub fn control(error: novarocks_scalar_types::CompileControlError) -> Self {
        Self {
            kind: AnalyzeErrorKind::Internal,
            message: error.to_string(),
            span: None,
            source_sql: None,
            control: Some(error),
            source: None,
            view_cause: None,
            policy: false,
        }
    }

    pub(crate) fn ambiguous_name(message: impl Into<String>, span: Span) -> Self {
        Self::at(AnalyzeErrorKind::AmbiguousName, message, span)
    }

    pub(crate) fn ambiguous_function_call(
        error: novarocks_functions::FunctionBindingError,
        span: Span,
    ) -> Self {
        let mut result = Self::function_binding(error);
        result.kind = AnalyzeErrorKind::AmbiguousFunctionCall;
        result.span = Some(span);
        result
    }

    pub(crate) fn function_binding(error: novarocks_functions::FunctionBindingError) -> Self {
        match error {
            novarocks_functions::FunctionBindingError::Control(error) => Self::control(error),
            error @ novarocks_functions::FunctionBindingError::Constant(_) => {
                let source = novarocks_failure_types::SharedFailureCause::new(error);
                Self {
                    kind: AnalyzeErrorKind::Internal,
                    message: source.detail().to_owned(),
                    span: None,
                    source_sql: None,
                    control: None,
                    source: Some(source),
                    view_cause: None,
                    policy: false,
                }
            }
            novarocks_functions::FunctionBindingError::ValueType(
                novarocks_scalar_types::ValueTypeError::TooDeep,
            ) => Self::unsupported_type_depth(),
            novarocks_functions::FunctionBindingError::ValueType(
                source @ novarocks_scalar_types::ValueTypeError::InvalidCharacterWidth { .. },
            ) => {
                let mut error = Self::domain_source(source);
                error.kind = AnalyzeErrorKind::UnknownType;
                error
            }
            error @ novarocks_functions::FunctionBindingError::InvalidArguments(_) => Self {
                kind: AnalyzeErrorKind::InvalidArgument,
                ..Self::internal(error.to_string())
            },
            error @ novarocks_functions::FunctionBindingError::UnavailableImplementation(_) => {
                Self {
                    kind: AnalyzeErrorKind::UnavailableImplementation,
                    message: error.to_string(),
                    span: None,
                    source_sql: None,
                    control: None,
                    source: None,
                    view_cause: None,
                    policy: false,
                }
            }
            error @ novarocks_functions::FunctionBindingError::OperatorNotFound => Self {
                kind: AnalyzeErrorKind::OperatorNotFound,
                message: error.to_string(),
                span: None,
                source_sql: None,
                control: None,
                source: None,
                view_cause: None,
                policy: false,
            },
            error @ (novarocks_functions::FunctionBindingError::UnknownFunction
            | novarocks_functions::FunctionBindingError::HiddenFunction
            | novarocks_functions::FunctionBindingError::NoMatchingOverload
            | novarocks_functions::FunctionBindingError::AmbiguousOverload { .. }) => Self {
                kind: if matches!(
                    error,
                    novarocks_functions::FunctionBindingError::AmbiguousOverload { .. }
                ) {
                    AnalyzeErrorKind::AmbiguousFunctionCall
                } else {
                    AnalyzeErrorKind::UnknownFunction
                },
                message: error.to_string(),
                span: None,
                source_sql: None,
                control: None,
                source: None,
                view_cause: None,
                policy: false,
            },
            error => Self::internal(error.to_string()),
        }
    }

    pub(crate) fn function_resolution(error: novarocks_functions::FunctionResolutionError) -> Self {
        match error {
            novarocks_functions::FunctionResolutionError::Control(error) => Self::control(error),
            novarocks_functions::FunctionResolutionError::ResultType(source) => {
                Self::function_binding(source.into())
            }
            error => Self::internal(error.to_string()),
        }
    }

    /// Attach the existing user type-error context without reclassifying an
    /// outer control failure as a user expression error.
    pub(crate) fn at_type_mismatch(self, span: Span) -> Self {
        if self.control.is_some() || self.kind == AnalyzeErrorKind::MvDefinitionEffect {
            self
        } else if matches!(
            self.kind,
            AnalyzeErrorKind::UnavailableImplementation
                | AnalyzeErrorKind::UnsupportedExpression
                | AnalyzeErrorKind::UnknownFunction
                | AnalyzeErrorKind::OperatorNotFound
                | AnalyzeErrorKind::UnknownType
                | AnalyzeErrorKind::InvalidArgument
                | AnalyzeErrorKind::InvalidLiteral
                | AnalyzeErrorKind::AmbiguousFunctionCall
        ) {
            Self {
                span: Some(span),
                ..self
            }
        } else if self.source.is_some() {
            Self {
                kind: AnalyzeErrorKind::TypeMismatch,
                span: Some(span),
                ..self
            }
        } else {
            Self::type_mismatch(self.message, span)
        }
    }

    pub(crate) fn at_invalid_argument(self, span: Span) -> Self {
        if self.control.is_some() || self.kind == AnalyzeErrorKind::MvDefinitionEffect {
            self
        } else if matches!(
            self.kind,
            AnalyzeErrorKind::UnavailableImplementation | AnalyzeErrorKind::UnsupportedExpression
        ) {
            Self {
                span: Some(span),
                ..self
            }
        } else if self.source.is_some() {
            Self {
                kind: AnalyzeErrorKind::InvalidArgument,
                span: Some(span),
                ..self
            }
        } else {
            Self::invalid_argument(self.message, span)
        }
    }

    pub fn control_error(&self) -> Option<novarocks_scalar_types::CompileControlError> {
        self.control.clone()
    }

    pub const fn kind(&self) -> AnalyzeErrorKind {
        self.kind
    }

    pub const fn code(&self) -> ErrorCodeId {
        self.kind.descriptor().code
    }

    pub const fn span(&self) -> Option<Span> {
        self.span
    }

    pub(crate) fn in_expression_source(mut self, source_sql: std::sync::Arc<str>) -> Self {
        self.source_sql = Some(source_sql);
        self
    }

    pub fn expression_source(&self) -> Option<&str> {
        self.source_sql.as_deref()
    }

    pub fn expression_source_arc(&self) -> Option<&std::sync::Arc<str>> {
        self.source_sql.as_ref()
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// Converts this domain error to its transport-neutral representation.
    /// A source-less caller preserves code and message but intentionally emits
    /// no user location.
    pub fn to_user_error(&self, source: Option<&str>) -> UserError {
        let location = self
            .span
            .filter(|span| !span.is_empty())
            .zip(self.expression_source().or(source))
            .map(|(span, source)| span.to_user_error_location(source));
        UserError::from_descriptor(
            self.kind.descriptor(),
            self.message.clone(),
            location,
            RetryClass::Never,
        )
    }
}

impl fmt::Display for AnalyzeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for AnalyzeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| source as &(dyn std::error::Error + 'static))
            .or_else(|| match self.view_cause.as_deref()? {
                StoredDefinitionCause::Analysis(cause) => Some(&cause.error as _),
                StoredDefinitionCause::Source(cause) => {
                    cause.parser_error.as_ref().map(|error| error as _)
                }
            })
    }
}

#[cfg(test)]
mod tests;
