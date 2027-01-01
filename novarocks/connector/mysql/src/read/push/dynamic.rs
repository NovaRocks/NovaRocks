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

//! Freeze safe parts of the actual first-batch snapshot once.
use super::{
    Expr, Op, Plan, ordered,
    predicates::{comparison, null_preserving},
};
use crate::{
    Bind,
    columns::BoundColumn,
    config::Pushdown,
    read::{DynamicFilterTargets, Key, Table, invalid},
};
use novarocks_connector_types::{Bound, ConnectorError, ConnectorValue as V, Domain, TupleDomain};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub(crate) fn bind(value: &V) -> Option<Bind> {
    Some(match value {
        V::TinyInt(n) => Bind::Signed(i64::from(*n)),
        V::SmallInt(n) => Bind::Signed(i64::from(*n)),
        V::Integer(n) => Bind::Signed(i64::from(*n)),
        V::BigInt(n) => Bind::Signed(*n),
        V::Varchar(v) => Bind::Text(v.to_string()),
        V::Varbinary(v) => Bind::Binary(v.to_vec()),
        V::Double(v) if v.is_finite() => Bind::DoubleBits(v.to_bits()),
        V::Decimal {
            unscaled,
            precision,
            scale,
        } if (0..=30).contains(scale) && *precision <= 38 => {
            let digits = unscaled.unsigned_abs().to_string();
            let width = *scale as usize + 1;
            let mut s = format!("{digits:0>width$}");
            if *scale > 0 {
                s.insert(s.len() - *scale as usize, '.')
            }
            if *unscaled < 0 {
                s.insert(0, '-')
            }
            Bind::Decimal {
                bytes: s.into_bytes(),
                precision: *precision,
                scale: *scale as u8,
            }
        }
        _ => return None,
    })
}

fn bounds(col: &BoundColumn, pos: usize, low: &Bound, high: &Bound) -> Option<Expr> {
    let mut terms = Vec::new();
    for (bound, inclusive, exclusive) in [(low, Op::Ge, Op::Gt), (high, Op::Le, Op::Lt)] {
        let op = match bound {
            Bound::Inclusive(_) => inclusive,
            Bound::Exclusive(_) => exclusive,
            Bound::Unbounded => continue,
        };
        let value = bind(bound.value()?)?;
        comparison(col, op, &value)?;
        terms.push(op.pair(Expr::Input(0, pos), Expr::Param(value)));
    }
    Op::And.combine(terms)
}
fn predicate(col: &BoundColumn, pos: usize, d: &Domain, threshold: usize) -> Option<Expr> {
    let ranges = d.values().ranges();
    let mut terms = Vec::new();
    if d.null_allowed() {
        if !null_preserving(col) {
            return None;
        }
        terms.push(Expr::Null(Box::new(Expr::Input(0, pos)), false));
    }
    if d.values().is_all() {
        return (!d.null_allowed() && null_preserving(col))
            .then(|| Expr::Null(Box::new(Expr::Input(0, pos)), true));
    }
    if ranges.len() > threshold {
        // Compaction loses equality semantics. Re-check both ends as ranges.
        terms.push(bounds(
            col,
            pos,
            ranges.first()?.low(),
            ranges.last()?.high(),
        )?);
    } else if !ranges.is_empty()
        && let Some(values) = d.values().discrete_values()
    {
        let params = values
            .into_iter()
            .map(|v| {
                let b = bind(v)?;
                comparison(col, Op::Eq, &b)?;
                Some(b)
            })
            .collect::<Option<Vec<_>>>()?;
        terms.push(Expr::In(Box::new(Expr::Input(0, pos)), params));
    } else {
        for range in ranges {
            terms.push(bounds(col, pos, range.low(), range.high())?)
        }
    }
    Op::Or.combine(terms)
}

pub(in crate::read) struct Targets {
    cols: BTreeMap<Key, (usize, BoundColumn)>,
    wait: Duration,
    threshold: usize,
    constraint: TupleDomain<Key>,
}
impl Targets {
    pub(in crate::read) fn new(
        t: &Table,
        keys: &BTreeSet<Key>,
        settings: Pushdown,
        constraint: &TupleDomain<Key>,
    ) -> Result<Option<Self>, ConnectorError> {
        if t.query.is_some()
            || t.mutation.is_some()
            || !settings.dynamic
            || keys.is_empty()
            || t.requires_result_check()
            || t.plan.as_deref().is_some_and(Plan::limited)
        {
            return Ok(None);
        }
        let mut cols = BTreeMap::new();
        for (pos, (key, c)) in t.keys().into_iter().zip(t.bound()?).enumerate() {
            if keys.contains(&key) && (ordered(&c) || null_preserving(&c)) {
                cols.insert(key, (pos, c));
            }
        }
        if cols.is_empty() {
            return Ok(None);
        }
        let ms = u64::try_from(settings.wait.rounded_millis().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        Ok(Some(Self {
            constraint: constraint.filter_columns(|k| cols.contains_key(k)),
            cols,
            wait: Duration::from_millis(ms),
            threshold: settings.threshold as usize,
        }))
    }
    pub(in crate::read) fn filters(&self) -> DynamicFilterTargets<Key> {
        DynamicFilterTargets {
            columns: self.cols.keys().cloned().collect(),
            wait: self.wait,
        }
    }
    pub(in crate::read) fn restrict(
        &self,
        current: &TupleDomain<Key>,
    ) -> Result<Restriction, ConnectorError> {
        let both = self.constraint.intersect(current)?;
        let Some(domains) = both.domains() else {
            return Ok(Restriction::Empty);
        };
        let predicates = domains
            .iter()
            .filter_map(|(k, d)| {
                let (pos, c) = self.cols.get(k)?;
                predicate(c, *pos, d, self.threshold)
            })
            .collect();
        Ok(Restriction::Read(Op::And.combine(predicates).map(Box::new)))
    }
}
pub(in crate::read) enum Restriction {
    Empty,
    Read(Option<Box<Expr>>),
}
