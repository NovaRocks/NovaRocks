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

//! Normalized intervals using the connector's typed ordering. Keep the full
//! list here: a subsequent intersection can still select just two IN points
//! from a set larger than any connector offer.

use super::Result;
use crate::compiler::completion_predicate::translation::compare_end;
use novarocks_connector_types::{Bound, ConnectorValue};
use novarocks_scalar_types::CompileCheckpoints;
use std::borrow::Cow;
use std::cmp::Ordering;

use Bound::{Exclusive, Inclusive, Unbounded};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Interval {
    pub(super) low: Bound,
    pub(super) high: Bound,
}

impl Interval {
    pub(super) fn point(value: ConnectorValue) -> Self {
        Self {
            low: Inclusive(value.clone()),
            high: Inclusive(value),
        }
    }

    pub(super) const ALL: Self = Self {
        low: Unbounded,
        high: Unbounded,
    };
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct Domain {
    pub(super) nulls: bool,
    pub(super) ranges: Vec<Interval>,
}

impl Domain {
    pub(super) fn not_null() -> Self {
        Self::range(Unbounded, Unbounded)
    }

    pub(super) fn only_null() -> Self {
        Self {
            nulls: true,
            ranges: vec![],
        }
    }

    pub(super) fn range(low: Bound, high: Bound) -> Self {
        Self {
            nulls: false,
            ranges: vec![Interval { low, high }],
        }
    }

    pub(super) fn is_all(&self) -> bool {
        self.nulls && self.ranges == [Interval::ALL]
    }

    pub(super) fn is_none(&self) -> bool {
        !self.nulls && self.ranges.is_empty()
    }

    pub(super) fn normalized(
        mut ranges: Vec<Interval>,
        nulls: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self> {
        // Report the original comparison error after sort_by has released
        // the slice. Bound order distinguishes open and closed endpoints.
        let mut error = None;
        ranges.sort_by(|a, b| {
            compare_end(&a.low, &b.low, false).unwrap_or_else(|e| {
                error.get_or_insert(e);
                Ordering::Equal
            })
        });
        if let Some(error) = error {
            return Err(error);
        }
        let mut merged: Vec<Interval> = Vec::new();
        for next in ranges {
            work.step()?;
            if let Some(last) = merged.last_mut()
                && meets(&last.high, &next.low, false)?
            {
                if compare_end(&last.high, &next.high, true)?.is_lt() {
                    last.high = next.high;
                }
            } else {
                merged.push(next);
            }
        }
        Ok(Self {
            nulls,
            ranges: merged,
        })
    }

    pub(super) fn union(mut self, other: Self, work: &mut CompileCheckpoints<'_>) -> Result<Self> {
        self.ranges.extend(other.ranges);
        Self::normalized(self.ranges, self.nulls || other.nulls, work)
    }

    pub(super) fn intersect(
        &self,
        other: &Self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self> {
        let mut ranges = Vec::new();
        let (mut a, mut b) = (&self.ranges[..], &other.ranges[..]);
        while let (Some(x), Some(y)) = (a.first(), b.first()) {
            work.step()?;
            let low = if compare_end(&x.low, &y.low, false)?.is_lt() {
                &y.low
            } else {
                &x.low
            };
            let order = compare_end(&x.high, &y.high, true)?;
            let high = if order.is_gt() { &y.high } else { &x.high };
            if meets(high, low, true)? {
                ranges.push(Interval {
                    low: low.clone(),
                    high: high.clone(),
                });
            }
            if !order.is_gt() {
                a = &a[1..];
            }
            if !order.is_lt() {
                b = &b[1..];
            }
        }
        Ok(Self {
            nulls: self.nulls && other.nulls,
            ranges,
        })
    }

    /// Negate an exact ordinary comparison. NULL still gives UNKNOWN.
    pub(super) fn complement(self, work: &mut CompileCheckpoints<'_>) -> Result<Self> {
        let flip = |end| match end {
            Inclusive(v) => Exclusive(v),
            Exclusive(v) => Inclusive(v),
            Unbounded => Unbounded,
        };
        let mut ranges = Vec::new();
        let mut low = Unbounded;
        for range in self.ranges {
            work.step()?;
            if !range.low.is_unbounded() {
                ranges.push(Interval {
                    low,
                    high: flip(range.low),
                });
            }
            if range.high.is_unbounded() {
                return Ok(Self {
                    nulls: false,
                    ranges,
                });
            }
            low = flip(range.high);
        }
        ranges.push(Interval {
            low,
            high: Unbounded,
        });
        Ok(Self {
            nulls: false,
            ranges,
        })
    }

    pub(super) fn simplified(&self, orderable: bool) -> Cow<'_, [Interval]> {
        // io.trino.spi.predicate.Domain.DEFAULT_COMPACTION_THRESHOLD in 484.
        const THRESHOLD: usize = 32;
        if self.ranges.len() <= THRESHOLD {
            return Cow::Borrowed(&self.ranges);
        }
        let first = &self.ranges[0];
        let last = &self.ranges[self.ranges.len() - 1];
        Cow::Owned(vec![if orderable {
            Interval {
                low: first.low.clone(),
                high: last.high.clone(),
            }
        } else {
            Interval::ALL
        }])
    }
}

/// At an equal endpoint a union requires either interval to contain the
/// point, while an intersection requires both.
fn meets(high: &Bound, low: &Bound, intersection: bool) -> Result<bool> {
    let (Some(a), Some(b)) = (high.value(), low.value()) else {
        return Ok(true);
    };
    let order = a.try_compare_same_type(b).ok_or_else(|| {
        super::SqlCompileError::Compilation("Incomparable IO domain endpoints".into())
    })?;
    let (h, l) = (matches!(high, Inclusive(_)), matches!(low, Inclusive(_)));
    Ok(order.is_gt() || (order.is_eq() && if intersection { h && l } else { h || l }))
}
