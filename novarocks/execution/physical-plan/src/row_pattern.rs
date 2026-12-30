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

//! Row pattern recognition over one ordered, colocated input.

use crate::{OrderingKey, RootOrdinal, ValueId};
use novarocks_scalar_types::{
    RowPattern, RowPatternLabel, RowPatternOutput, RowPatternRead, RowPatternSkip,
};

/// Every output row is one input row followed by the measure reads, which see
/// the match up to that row. With one row per match they see all of it. The
/// expressions of MEASURES belong to a projection above this node.
///
/// The node's expression unit has one port, the ordered `reads`. A condition
/// never sees an input column directly.
#[derive(Clone, Debug, PartialEq)]
pub struct RowPatternSpec {
    pub partition_by: Box<[ValueId]>,
    pub order_by: Box<[OrderingKey]>,
    /// Canonical variable names. A `RowPatternLabel` is an ordinal in it.
    pub labels: Box<[Box<str>]>,
    pub pattern: RowPattern,
    pub skip: RowPatternSkip,
    pub output: RowPatternOutput,
    pub reads: Box<[RowPatternRead<ValueId, ValueId>]>,
    /// A label without a definition accepts every row.
    pub definitions: Box<[(RowPatternLabel, RootOrdinal)]>,
    pub measures: Box<[RowPatternRead<ValueId, ValueId>]>,
}
