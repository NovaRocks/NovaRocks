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

//! Dialect-independent operations on ordered relation fields. An input is
//! always a position in the current relation, never a base-table spelling.
use novarocks_scalar_types::FunctionValueType;

/// Every selected partition supplies one tuple in requested column order.
/// A missing cell is SQL NULL. An unavailable set is represented by the
/// outer Option at the metadata boundary, never by an empty vector.
#[derive(Clone)]
pub struct DiscretePredicates {
    pub rows: Vec<Vec<Option<crate::ConnectorValue>>>,
}

impl std::fmt::Debug for DiscretePredicates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscretePredicates")
            .field("rows", &self.rows.len())
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationValue {
    Null,
    Boolean(bool),
    Integer(i128),
    FloatBits(u64),
    Decimal(String),
    Date(i32),
    Text(String),
    Binary(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationExpression {
    pub value_type: FunctionValueType,
    pub expression: RelationScalar,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationScalar {
    Input {
        side: usize,
        position: usize,
    },
    Literal(RelationValue),
    Equal(Box<RelationExpression>, Box<RelationExpression>),
    Call {
        name: String,
        overflow: novarocks_scalar_types::DecimalOverflowPolicy,
        arguments: Vec<RelationExpression>,
    },
    IsNull {
        value: Box<RelationExpression>,
        negated: bool,
    },
    And(Box<RelationExpression>, Box<RelationExpression>),
    Or(Box<RelationExpression>, Box<RelationExpression>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationAggregateOutput {
    Group(usize),
    Function {
        name: String,
        overflow: novarocks_scalar_types::DecimalOverflowPolicy,
        arguments: Vec<RelationExpression>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelationJoin {
    Inner,
    Left,
    Right,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationOrdering {
    pub key: RelationExpression,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationOperation {
    Project(Vec<RelationExpression>),
    Filter(Vec<RelationExpression>),
    Aggregate {
        keys: Vec<RelationExpression>,
        outputs: Vec<RelationAggregateOutput>,
    },
    Join {
        kind: RelationJoin,
        on: Vec<RelationExpression>,
        outputs: Vec<RelationExpression>,
    },
    Limit(u64),
    TopN {
        limit: u64,
        ordering: Vec<RelationOrdering>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelationPredicate {
    Exact,
    Pruning,
    Declined,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationGuarantee {
    Exact,
    Filter(Vec<RelationPredicate>),
    Limit { guaranteed: bool },
    TopN { membership: bool, ordered: bool },
}

impl RelationGuarantee {
    /// Only a complete row set may feed the next operation. Distributed
    /// output order is enforced independently by the physical planner.
    pub fn complete(&self) -> bool {
        match self {
            Self::Exact => true,
            Self::Filter(items) => items.iter().all(|v| *v == RelationPredicate::Exact),
            Self::Limit { guaranteed } => *guaranteed,
            Self::TopN { membership, .. } => *membership,
        }
    }
    pub fn validates(&self, op: &RelationOperation) -> bool {
        match (self, op) {
            (
                Self::Exact,
                RelationOperation::Project(_)
                | RelationOperation::Aggregate { .. }
                | RelationOperation::Join { .. },
            )
            | (Self::Limit { .. }, RelationOperation::Limit(_))
            | (Self::TopN { .. }, RelationOperation::TopN { .. }) => true,
            (Self::Filter(items), RelationOperation::Filter(parts)) => {
                items.len() == parts.len()
                    && items.iter().any(|i| *i != RelationPredicate::Declined)
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EstimateOrigin {
    #[default]
    Unknown,
    Versioned,
    Statement,
    Derived,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelationEstimate {
    pub columns: Vec<crate::StatementColumnEstimate>,
    pub origin: EstimateOrigin,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    pub column_bytes: Vec<Option<u64>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationProposal {
    pub operation: RelationOperation,
    pub outputs: Vec<FunctionValueType>,
    pub output_estimate: RelationEstimate,
}

pub struct RelationInput<'a, T, C> {
    pub table: &'a T,
    pub columns: Vec<&'a C>,
    pub types: &'a [FunctionValueType],
    pub estimate: &'a RelationEstimate,
}

/// Return None for no semantic progress. The table and its columns stay
/// private to the connector and the statement's read fact source.
pub struct AppliedRelation<T, C> {
    pub table: T,
    pub columns: Vec<C>,
    pub types: Vec<FunctionValueType>,
    pub guarantee: RelationGuarantee,
    pub estimate: RelationEstimate,
}
