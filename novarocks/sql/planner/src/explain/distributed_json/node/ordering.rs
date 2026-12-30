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
    LimitPhase, NullOrdering, PartitionTopNType, SortDirection, SortExpr, SortMode, TopNPhase,
    TopNReduction,
};

impl Description {
    pub(super) fn top_n(&mut self, phase: TopNPhase, limit: u64, offset: u64) -> &'static str {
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
        if phase == TopNPhase::Partial {
            "TopNPartial"
        } else {
            "TopN"
        }
    }

    pub(super) fn limit(
        &mut self,
        phase: LimitPhase,
        limit: Option<u64>,
        offset: u64,
    ) -> &'static str {
        let Some(limit) = limit else {
            self.put("count", offset);
            return "Offset";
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
        if matches!(phase, LimitPhase::Partial { .. }) {
            "LimitPartial"
        } else {
            "Limit"
        }
    }
}

impl Context<'_> {
    pub(super) fn ordering(&self, items: &[SortExpr]) -> Result<String> {
        let keys = items
            .iter()
            .map(|item| {
                let direction = match item.direction {
                    SortDirection::Ascending => "ASC",
                    SortDirection::Descending => "DESC",
                };
                let nulls = match item.null_ordering {
                    NullOrdering::First => "FIRST",
                    NullOrdering::Last => "LAST",
                };
                Ok(format!(
                    "{} {direction} NULLS {nulls}",
                    self.expression(item.expr)?
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(keys.join(", "))
    }

    pub(super) fn order_by(&self, items: &[SortExpr]) -> Result<String> {
        Ok(format!("[{}]", self.ordering(items)?))
    }

    pub(super) fn sort(
        &self,
        desc: &mut Description,
        mode: &SortMode,
        order_by: &[SortExpr],
    ) -> Result<&'static str> {
        desc.put("orderBy", self.order_by(order_by)?);
        Ok(match mode {
            SortMode::Global => "Sort",
            SortMode::Analytic {
                known_prefix,
                partition_by,
            } => {
                desc.put("partitionBy", self.order_by(partition_by)?);
                desc.put("preSortedPrefix", known_prefix);
                "Sort"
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
                "TopNRanking"
            }
        })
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
