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
//! The final statistics of one join subset, chosen from all its splits.
//!
//! The cost and the grounded numbers may come from different splits. Taking
//! both from the cheapest one would let a distinct count that rests on a stand-in
//! pass as a grounded fact.

use std::cmp::Ordering;

use super::filter::{Lane, least, write_cost};
use super::*;
use crate::optimizer::statistics::DistinctValueCount;

#[derive(Default)]
pub(crate) struct SubsetEstimate {
    cost: Option<Smallest>,
    grounded: Option<Smallest>,
}

struct Smallest {
    rows: f64,
    stats: Statistics,
    columns: HashMap<ColumnId, Merged>,
}

struct Merged {
    /// Bounds may cross while splits are still being added.
    facts: GroundedColumn,
    ndv: DistinctValueCount,
    base_rows: Option<f64>,
    confidence: Confidence,
}

impl SubsetEstimate {
    pub(crate) fn add(&mut self, split: Statistics) {
        // An unbounded split only decides when no split is grounded.
        let grounded_rows = split.grounded_rows.value().unwrap_or(f64::INFINITY);
        Smallest::observe(&mut self.grounded, Lane::Grounded, grounded_rows, &split);
        let rows = split.output_row_count;
        Smallest::observe(&mut self.cost, Lane::Cost, rows, &split);
    }

    /// `None` if no split was added.
    pub(crate) fn finish(self) -> Option<Statistics> {
        let (cost, grounded) = (self.cost?, self.grounded?);
        let mut stats = cost.stats;
        stats.grounded_rows = grounded.stats.grounded_rows;
        for (id, stat) in &mut stats.column_statistics {
            if let Some(merged) = cost.columns.get(id) {
                write_cost(stat, merged.settled());
                stat.ndv = merged.ndv.clone();
                stat.base_rows = merged.base_rows;
                stat.confidence = merged.confidence;
            }
            stat.grounded = grounded
                .columns
                .get(id)
                .map(Merged::settled)
                .unwrap_or_default();
        }
        Some(stats)
    }
}

impl Smallest {
    fn observe(slot: &mut Option<Self>, lane: Lane, rows: f64, split: &Statistics) {
        let order = slot
            .as_ref()
            .map_or(Ordering::Less, |seen| rows.total_cmp(&seen.rows));
        let columns = || {
            split.column_statistics.iter().map(|(&id, stat)| {
                let merged = Merged {
                    facts: lane.facts(stat),
                    ndv: stat.ndv.clone(),
                    base_rows: stat.base_rows,
                    confidence: stat.confidence,
                };
                (id, merged)
            })
        };
        match (order, slot) {
            (Ordering::Less, slot) => {
                *slot = Some(Self {
                    rows,
                    stats: split.clone(),
                    columns: columns().collect(),
                });
            }
            (Ordering::Equal, Some(seen)) => {
                seen.stats.row_count_confidence = seen
                    .stats
                    .row_count_confidence
                    .max(split.row_count_confidence);
                for (id, column) in columns() {
                    if let Some(merged) = seen.columns.get_mut(&id) {
                        merged.absorb(column);
                    }
                }
            }
            _ => {}
        }
    }
}

impl Merged {
    fn absorb(&mut self, other: Self) {
        let known = |ndv: &DistinctValueCount| ndv.trusted_value();
        let replace = match (known(&self.ndv), known(&other.ndv)) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some((mine, trust)), Some((theirs, other_trust))) => {
                theirs < mine || theirs == mine && other_trust > trust
            }
        };
        if replace {
            self.ndv = other.ndv;
        }
        let (mine, theirs) = (self.facts, other.facts);
        self.facts = GroundedColumn {
            ndv: least(mine.ndv, theirs.ndv),
            nulls: least(mine.nulls, theirs.nulls),
            bounds: match (mine.bounds, theirs.bounds) {
                (Some((a, b)), Some((c, d))) => Some((a.max(c), b.min(d))),
                (one, other) => one.or(other),
            },
        };
        self.base_rows = least(self.base_rows, other.base_rows);
        self.confidence = self.confidence.max(other.confidence);
    }

    fn settled(&self) -> GroundedColumn {
        GroundedColumn {
            bounds: self.facts.bounds.filter(|(low, high)| low <= high),
            ..self.facts
        }
    }
}
