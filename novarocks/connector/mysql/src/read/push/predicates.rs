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

use super::{
    BoundColumn, Conversion, Decision, Expr, Op, RelationExpression as E, RelationValue as V, S,
    Scope, groupable,
};
use crate::{Bind, NativeType};
use arrow_schema::DataType as T;
use novarocks_scalar_types::OperatorFunction as F;

pub(super) fn parameter(value: &E) -> Option<Bind> {
    let S::Literal(v) = &value.expression else {
        return None;
    };
    Some(match v {
        V::Integer(n) => Bind::Signed((*n).try_into().ok()?),
        V::Decimal(text) => {
            let (T::Decimal128(p, s) | T::Decimal256(p, s)) = value.value_type.data_type() else {
                return None;
            };
            if *p > 65 || !(0..=30).contains(s) {
                return None;
            }
            Bind::Decimal {
                bytes: text.as_bytes().to_vec(),
                precision: *p,
                scale: *s as u8,
            }
        }
        V::FloatBits(n) if f64::from_bits(*n).is_finite() => Bind::DoubleBits(*n),
        V::Text(text) => Bind::Text(text.clone()),
        V::Binary(bytes) => Bind::Binary(bytes.clone()),
        _ => return None,
    })
}
pub(in crate::read) fn comparison(c: &BoundColumn, op: Op, v: &Bind) -> Option<Decision> {
    if c.mapping.read != Conversion::Identity {
        return None;
    }
    match (&c.mapping.source, v) {
        (NativeType::Text { collation }, Bind::Text(_))
            if op == Op::Eq
                && collation.starts_with("utf8mb4_")
                && matches!(
                    c.original.kind.as_str(),
                    "varchar" | "text" | "tinytext" | "mediumtext" | "longtext" | "char"
                ) =>
        {
            Some(Decision::Pruning)
        }
        (NativeType::Varbinary, Bind::Binary(_)) if op == Op::Eq => Some(Decision::Exact),
        (_, Bind::Signed(_) | Bind::Decimal { .. } | Bind::Unsigned(_))
            if super::ordered(c) && c.original.kind != "double" =>
        {
            Some(Decision::Exact)
        }
        (_, Bind::DoubleBits(_)) if c.original.kind == "double" => Some(Decision::Exact),
        // Both zero-date policies need the original decoder. Filtering
        // first could hide a conversion error or discard a converted NULL.
        _ => None,
    }
}

impl Scope<'_> {
    pub(super) fn condition(&self, e: &E) -> Option<(Expr, Decision)> {
        match &e.expression {
            S::Equal(l, r) => self.compare(Op::Eq, l, r),
            S::IsNull { value, negated } => {
                let (expr, c) = self.field(value)?;
                if !null_preserving(c) {
                    return None;
                }
                Some((Expr::Null(Box::new(expr), *negated), Decision::Exact))
            }
            S::And(l, r) | S::Or(l, r) if self.settings.complex => {
                let (l, ld) = self.condition(l)?;
                let (r, rd) = self.condition(r)?;
                let op = if matches!(e.expression, S::And(..)) {
                    Op::And
                } else {
                    Op::Or
                };
                let d = if ld == Decision::Exact && rd == Decision::Exact {
                    Decision::Exact
                } else {
                    Decision::Pruning
                };
                Some((op.pair(l, r), d))
            }
            S::Call {
                name, arguments, ..
            } => {
                let fun = F::ALL.into_iter().find(|f| f.catalog_name() == name)?;
                match (fun, arguments.as_slice()) {
                    (F::InList, [left, rest @ ..]) if !rest.is_empty() => {
                        let (col, c) = self.field(left)?;
                        let mut d = Decision::Exact;
                        let values = rest
                            .iter()
                            .map(|v| {
                                let b = parameter(v)?;
                                if comparison(c, Op::Eq, &b)? == Decision::Pruning {
                                    d = Decision::Pruning
                                }
                                Some(b)
                            })
                            .collect::<Option<Vec<_>>>()?;
                        if values.len() > self.settings.threshold as usize {
                            // A range only prunes. Text order and even equality are
                            // different, so never infer a text range from an IN.
                            let ints = values
                                .iter()
                                .map(|v| match v {
                                    Bind::Signed(n) => Some(*n),
                                    _ => None,
                                })
                                .collect::<Option<Vec<_>>>()?;
                            let lo = Bind::Signed(*ints.iter().min()?);
                            let hi = Bind::Signed(*ints.iter().max()?);
                            comparison(c, Op::Ge, &lo)?;
                            comparison(c, Op::Le, &hi)?;
                            return Some((
                                Op::And.pair(
                                    Op::Ge.pair(col.clone(), Expr::Param(lo)),
                                    Op::Le.pair(col, Expr::Param(hi)),
                                ),
                                Decision::Pruning,
                            ));
                        }
                        Some((Expr::In(Box::new(col), values), d))
                    }
                    (F::Like, [left, pattern, tail @ ..]) if self.settings.complex => {
                        let (col, c) = self.field(left)?;
                        let pat = parameter(pattern)?;
                        if comparison(c, Op::Eq, &pat)? != Decision::Pruning
                            || c.original.kind == "char"
                        {
                            return None;
                        }
                        let escape = match tail {
                            [] => None,
                            [e] => {
                                let Bind::Text(s) = parameter(e)? else {
                                    return None;
                                };
                                let Bind::Text(pattern) = &pat else {
                                    return None;
                                };
                                if !valid_escape(pattern, &s) {
                                    return None;
                                }
                                Some(Bind::Text(s))
                            }
                            _ => return None,
                        };
                        Some((Expr::Like(Box::new(col), pat, escape), Decision::Pruning))
                    }
                    (op, [l, r]) => self.compare(
                        match op {
                            F::Equal => Op::Eq,
                            F::NotEqual => Op::Ne,
                            F::LessThan => Op::Lt,
                            F::LessThanOrEqual => Op::Le,
                            F::GreaterThan => Op::Gt,
                            F::GreaterThanOrEqual => Op::Ge,
                            _ => return None,
                        },
                        l,
                        r,
                    ),
                    _ => None,
                }
            }
            _ => None,
        }
    }
    fn compare(&self, op: Op, l: &E, r: &E) -> Option<(Expr, Decision)> {
        match (self.field(l), self.field(r)) {
            (Some((lhs, a)), Some((rhs, b)))
                if self.settings.complex
                    && groupable(a)
                    && groupable(b)
                    && l.value_type.value_type().kind() == r.value_type.value_type().kind()
                    && (op == Op::Eq || super::ordered(a)) =>
            {
                Some((op.pair(lhs, rhs), Decision::Exact))
            }
            (Some((lhs, c)), None) => {
                let value = parameter(r)?;
                let decision = comparison(c, op, &value)?;
                Some((op.pair(lhs, Expr::Param(value)), decision))
            }
            (None, Some((rhs, c))) => {
                let value = parameter(l)?;
                let decision = comparison(c, op, &value)?;
                Some((op.pair(Expr::Param(value), rhs), decision))
            }
            _ => None,
        }
    }
}

fn valid_escape(pattern: &str, escape: &str) -> bool {
    let mut e = escape.chars();
    let Some(ch) = e
        .next()
        .filter(|c| c.len_utf16() == 1 && e.next().is_none())
    else {
        return false;
    };
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c == ch
            && !chars
                .next()
                .is_some_and(|n| n == ch || matches!(n, '%' | '_'))
        {
            return false;
        }
    }
    true
}
pub(super) fn null_preserving(c: &BoundColumn) -> bool {
    c.mapping.read == Conversion::Identity
        && !matches!(
            c.original.kind.as_str(),
            "date" | "time" | "datetime" | "timestamp"
        )
}

#[test]
fn invalid_like_patterns_must_reach_local_evaluation() {
    assert!(valid_escape("a!%b!_!!", "!"));
    for (pat, escape) in [("a!x", "!"), ("a!", "!"), ("a", ""), ("a", "ab")] {
        assert!(!valid_escape(pat, escape));
    }
}
