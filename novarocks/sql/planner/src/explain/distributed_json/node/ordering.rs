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

use super::{Context, Description, Result};
use novarocks_physical_plan::{
    LimitPhase, NullOrdering, OrderingKey, PartitionTopNType, SortDirection, SortExpr, SortMode, TopNPhase,
    TopNReduction,
};

impl Description {
    pub(super) fn top_n(&mut self, phase: TopNPhase, limit: u64, offset: u64) {
        self.put("count", limit);
        self.put("offset", offset);
        self.put(
            "step",
            match phase {
                TopNPhase::Single => "SINGLE",
                TopNPhase::Partial => "PARTIAL",
                TopNPhase::Final => "FINAL",
            },
        );
    }

    pub(super) fn limit(&mut self, phase: LimitPhase, limit: Option<u64>, offset: u64) {
        let Some(limit) = limit else {
            self.put("count", offset);
            return;
        };
        self.put("count", limit);
        self.put("offset", offset);
        self.put(
            "step",
            match phase {
                LimitPhase::Single => "SINGLE",
                LimitPhase::Partial { .. } => "PARTIAL",
                LimitPhase::Final { .. } | LimitPhase::OrderedFinal => "FINAL",
            },
        );
    }
}

fn direction_text(direction: SortDirection, nulls: NullOrdering) -> &'static str {
    match (direction, nulls) {
        (SortDirection::Ascending, NullOrdering::First) => "ASC NULLS FIRST",
        (SortDirection::Ascending, NullOrdering::Last) => "ASC NULLS LAST",
        (SortDirection::Descending, NullOrdering::First) => "DESC NULLS FIRST",
        (SortDirection::Descending, NullOrdering::Last) => "DESC NULLS LAST",
    }
}

impl Context<'_> {
    pub(super) fn ordering(&self, items: &[SortExpr]) -> Result<String> {
        let keys = items
            .iter()
            .map(|item| {
                Ok(format!(
                    "{} {}",
                    self.expression(item.expr)?,
                    direction_text(item.direction, item.null_ordering)
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(keys.join(", "))
    }

    pub(super) fn ordering_keys(&self, keys: &[OrderingKey]) -> Result<String> {
        let keys = keys
            .iter()
            .map(|key| {
                Ok(format!(
                    "{} {}",
                    self.symbol(key.value)?,
                    direction_text(key.direction, key.null_ordering)
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(format!("[{}]", keys.join(", ")))
    }

    pub(super) fn order_by(&self, items: &[SortExpr]) -> Result<String> {
        Ok(format!("[{}]", self.ordering(items)?))
    }

    pub(super) fn sort(
        &self,
        desc: &mut Description,
        mode: &SortMode,
        order_by: &[SortExpr],
    ) -> Result<()> {
        desc.put("orderBy", self.order_by(order_by)?);
        match mode {
            SortMode::Global | SortMode::Lanes => {}
            SortMode::Analytic {
                known_prefix,
                partition_by,
            } => {
                desc.put("partitionBy", self.order_by(partition_by)?);
                desc.put("preSortedPrefix", known_prefix);
            }
            SortMode::PartitionTopN {
                partition_by,
                limit,
                kind,
            } => {
                desc.put("partitionBy", self.order_by(partition_by)?);
                desc.put("limit", limit);
                desc.put(
                    "rankingType",
                    match kind {
                        PartitionTopNType::RowNumber => "ROW_NUMBER",
                        PartitionTopNType::Rank => "RANK",
                        PartitionTopNType::DenseRank => "DENSE_RANK",
                    },
                );
            }
        }
        Ok(())
    }

    pub(super) fn reduction(
        &self,
        desc: &mut Description,
        reduction: &TopNReduction,
    ) -> Result<()> {
        match reduction {
            TopNReduction::Rows => {}
            TopNReduction::RowsWithTies => desc.put("withTies", true),
            TopNReduction::GroupedStates {
                group_by, calls, ..
            } => {
                desc.details.push(
                    "Count complete grouping keys and merge all states for each retained group"
                        .into(),
                );
                self.aggregate_assignments(desc, group_by, calls)?;
            }
        }
        Ok(())
    }
}
