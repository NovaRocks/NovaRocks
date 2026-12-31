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

use crate::{AggregateCall, OrderingKey, RootOrdinal, ValueId};
use novarocks_scalar_types::{
    RowPattern, RowPatternFold, RowPatternLabel, RowPatternOutput, RowPatternRead, RowPatternSkip,
};

/// Every output row is one input row followed by the measure values, which see
/// the match up to that row. With one row per match they see all of it. The
/// expressions of MEASURES belong to a projection above this node.
///
/// The node's expression unit has two ports, and neither is an input column.
/// Port 0 holds `rows`, the values of one matched row, for the arguments of the
/// aggregate calls. Port 1 holds `reads` and then the calls of the conditions.
#[derive(Clone, Debug, PartialEq)]
pub struct RowPatternSpec {
    pub partition_by: Box<[ValueId]>,
    pub order_by: Box<[OrderingKey]>,
    /// Canonical variable names. A `RowPatternLabel` is an ordinal in it.
    pub labels: Box<[Box<str>]>,
    pub pattern: RowPattern,
    pub skip: RowPatternSkip,
    pub output: RowPatternOutput,
    /// Read from the row that a call takes in.
    pub rows: Box<[RowPatternRead<ValueId, ValueId>]>,
    pub reads: Box<[RowPatternRead<ValueId, ValueId>]>,
    /// A label without a definition accepts every row.
    pub definitions: Box<[(RowPatternLabel, RootOrdinal)]>,
    pub measures: Box<[RowPatternRead<ValueId, ValueId>]>,
    /// Aggregate calls that finish within this node. A row outside every match
    /// has no result, so the outputs admit NULL.
    pub calls: Box<[AggregateCall]>,
    /// The rows of each call.
    pub folds: Box<[RowPatternFold]>,
}

impl RowPatternSpec {
    /// The reads that only the expression unit sees, in port order.
    pub fn unit_reads(&self) -> impl Iterator<Item = &RowPatternRead<ValueId, ValueId>> {
        self.rows.iter().chain(&self.reads)
    }

    /// The columns of port 1.
    pub fn condition_values(&self) -> impl Iterator<Item = ValueId> + '_ {
        self.values(&self.reads, true)
    }

    /// The columns that follow the input columns in the output.
    pub fn measure_values(&self) -> impl Iterator<Item = ValueId> + '_ {
        self.values(&self.measures, false)
    }

    fn values<'a>(
        &'a self,
        reads: &'a [RowPatternRead<ValueId, ValueId>],
        of_conditions: bool,
    ) -> impl Iterator<Item = ValueId> + 'a {
        let calls = self.calls.iter().zip(&self.folds);
        let calls = calls.filter(move |(_, fold)| fold.extent.is_condition() == of_conditions);
        let reads = reads.iter().map(|read| read.output);
        reads.chain(calls.map(|(call, _)| call.output))
    }

    /// The columns of one port of the expression unit.
    pub fn port_values(&self, port: usize) -> Vec<ValueId> {
        match port {
            0 => self.rows.iter().map(|read| read.output).collect(),
            _ => self.condition_values().collect(),
        }
    }
}
