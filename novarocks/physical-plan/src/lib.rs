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

//! Pure, immutable final physical-plan contract.
//!
//! This crate owns the semantic boundary between planning and execution. It
//! intentionally contains no SQL IR, generated wire DTO, application owner,
//! provider implementation, runtime object, or I/O capability.

mod builder;
mod call_requests;
mod constants;
mod definition_sources;
mod expression;
mod failure_projection;
mod frozen_calls;
mod frozen_pruning;
mod identity;
mod join_condition;
mod node_roots;
mod package;

mod plan;
mod predicate;
mod pruning_structure;
mod relation;
mod resource;
mod runtime_filter_binding;
mod structure_input;
mod system_relation;
pub use system_relation::*;
mod validation;
pub mod wait_graph;
mod write_execution;

pub use builder::*;
pub use call_requests::*;
pub use constants::*;
pub use definition_sources::{FragmentDefinitionSource, visit_fragment_definitions_observed};
pub use expression::*;

pub use frozen_calls::*;
pub use frozen_pruning::*;
pub use identity::*;
pub use join_condition::*;
pub use novarocks_connector_contract::{ConnectorWriteRouteId, WriteTargetOrdinal};
pub use novarocks_constant_contract::{
    ConstantError, ConstantPolicy, ConstantPool, ConstantPools, ConstantReference,
    ConstantResourceFacts, ConstantTableError, ConstantValue,
};
pub use novarocks_function_contract::FunctionArgument as StaticFunctionArgument;
pub use novarocks_function_contract::FunctionCandidate as StaticFunctionCandidate;
pub use novarocks_type_contract::FunctionValueType as ValueType;
pub use novarocks_type_contract::{
    AggregateStateFormatId, BucketLayoutAlgorithm, DecimalOverflowPolicy,
    FunctionArgumentEvaluation, FunctionArgumentType, FunctionFailureBehavior, FunctionId,
    FunctionIdentityError, FunctionIntrinsicRowError, FunctionKind, FunctionOverloadId,
    FunctionValueType, FunctionVolatility, OrderedComparisonAlgorithm, PartitionCountParameterId,
    PartitionCountParameterIdentityError, PartitionHashAlgorithm, PartitionSpaceId,
    PartitionSpaceIdentityError,
};
pub use package::*;

pub use plan::*;
pub use predicate::*;
pub use pruning_structure::*;
pub use relation::*;
pub use resource::{
    MAX_ANNOTATION_BYTES, MAX_ANNOTATION_KEY_BYTES, MAX_ANNOTATION_VALUE_BYTES, MAX_ANNOTATIONS,
    MAX_FRAGMENT_DYNAMIC_BYTES, MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_PLAN_DERIVED_CUT_BYTES,
    MAX_PLAN_DERIVED_CUT_ITEMS, MAX_PLAN_DYNAMIC_BYTES, MAX_PLAN_DYNAMIC_ITEMS,
};
pub use runtime_filter_binding::*;
pub use structure_input::FragmentStructureInput;
pub use validation::*;
pub use write_execution::*;

/// Whether a complete grouping key can be compared and partitioned for a
/// `TopNReduction::GroupedStates` reduction.
///
/// Planning and validation use this same installation domain so an optional
/// reduction cannot make a supported query fail during preparation.
// Design: ADR-0236 (docs/adr/ADR-0236-installed-optimization-domains-and-partition-rank-retention.md)
pub fn grouped_state_topn_key_supported(
    comparator: OrderedComparisonAlgorithm,
    ty: &FunctionValueType,
) -> bool {
    comparator.supports_value_type(ty)
        && PartitionHashAlgorithm::NativeExchangeV1.supports_partition_value_type(ty)
}

/// Data layouts accepted for exact content identity, including nested values.
/// Exchange placement can use a smaller subset of those columns.
pub fn supports_result_content_key(data_type: &arrow_schema::DataType) -> bool {
    use arrow_schema::{DataType::*, TimeUnit};
    match data_type {
        Null
        | Boolean
        | Int8
        | Int16
        | Int32
        | Int64
        | UInt8
        | UInt16
        | UInt32
        | UInt64
        | Float32
        | Float64
        | Date32
        | Date64
        | Timestamp(_, _)
        | Duration(_)
        | Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        | Decimal128(_, _)
        | Decimal256(_, _)
        | Utf8
        | LargeUtf8
        | Utf8View
        | Binary
        | LargeBinary
        | BinaryView => true,
        FixedSizeBinary(width) => *width > 0,
        List(item) => supports_result_content_key(item.data_type()),
        Struct(fields) => fields
            .iter()
            .all(|field| supports_result_content_key(field.data_type())),
        Map(entries, _) => matches!(entries.data_type(), Struct(fields)
            if fields.len() == 2 && fields.iter().all(|field| supports_result_content_key(field.data_type()))),
        _ => false,
    }
}

/// Exact revision of the semantic plan contract implemented by this crate.
///
/// The compiled package receiver checks this revision before admitting a plan.
/// Revision 34 declares each hash key match relation and retires the
/// decimal-to-double promotion parameter.
/// Revision 35 retires the TableExecute connector relation.
/// Revision 36 freezes Trino cast modes, guarded TRY, and bounded character types.
/// Revision 37 adds an optional per-call aggregate FILTER root.
/// Revision 38 adds exact temporal declarations, statement-time facts, and
/// capability-dependent temporal result schemas.
/// Revision 39 admits composite predicate LeftMark over the full right relation.
/// Revision 40 freezes ordered regexp argument demand and pattern conversion,
/// and reserves the retired regexp and Base64 source claim fields.
/// Revision 41 reserves the retired string-aggregate semantic parameters.
/// Revision 42 freezes NULLIF's guarded comparison and left-value selection.
/// Revision 43 freezes MAP-key exchange, ordered NULL argument demand and
/// exact named and anonymous ROW calls.
/// Revision 44 admits CTE multicast packages and binds their ordered physical
/// edges to the original native exchange identities.
/// Revision 45 executes collection lambda claims and requires the original
/// higher-order overload to own NULL control.
/// Revision 46 replaces the SQL JSON UTF-8 carrier with native JSON v1.
/// Revision 47 retires package and call-request constant quota fields.
/// Revision 48 installs content application and its demand filter placement
/// on main. The earlier F9 branch used revisions 48 and 49 for its own formats.
/// Revision 50 combines content application with single-message RecordBatch
/// constants and the explicit ordered aggregate Single contract.
/// Revision 51 freezes positioned argument demand, lexical Let and ordered
/// candidate groups, and reserves the six retired expression kinds.
/// Revision 52 publishes ordinary strings and binary values as views in the
/// native plan, with exact public scan layouts and matching Root contracts.
/// Revision 53 freezes retained CTE multicast delivery on main.
/// Revision 54 combines retained CTE multicast with native JSON v2, Variant
/// join, partition and DISTINCT keys, and the retirement of derived Scan values.
/// Revision 55 freezes canonical JSON join placement and admits checked
/// group representatives over independently declared JSON comparison keys.
/// Revision 56 adds definition-owned SQL/JSON paths and guarded defaults.
/// Revision 57 adds fieldless complete join-build presence and required
/// activation for every original scan in an exclusive probe subtree.
/// Revision 58 adds the nominal NUMBER declaration and its canonical carrier.
/// Revision 59 freezes single and directly paired partial/final LIMIT phases.
/// Revision 60 adds the recursion-depth probe to row-count assertions.
pub const PLAN_CONTRACT_REVISION: u32 = 60;

#[cfg(test)]
mod tests;

// Expression definitions are named directly from their neutral owner. Only
// ExprId/ValueId remain re-exported by the plan's identity vocabulary.
use novarocks_expression_contract::{
    BoundExprSet, BoundExprSetBuilder, BoundFunction, ExprKind, ExprNode, ExprPort, ExprRoot,
    MissingLegacyBindingMetadata, PhysicalCallRequest, RootOrdinal, RootScope, UnitLimits,
};

// Internal fixtures name the same neutral expression vocabulary directly.
#[cfg(test)]
use novarocks_expression_contract::LegacyBindingMetadata;
