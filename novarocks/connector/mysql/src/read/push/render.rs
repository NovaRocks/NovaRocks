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

//! Only grammar choices and quoted identifiers cross the read boundary.
use crate::{Bind, Dialect, MySql};
use serde::{Deserialize, Serialize};
type Sql = novarocks_relational::Sql<Bind>;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::read) enum Plan {
    Base {
        database: String,
        table: String,
        names: Vec<Option<String>>,
    },
    Select {
        source: Box<Plan>,
        join: Option<(Join, Box<Plan>, Expr)>,
        items: Vec<Expr>,
        predicate: Option<Expr>,
        groups: Vec<Expr>,
        order: Vec<(Expr, bool, bool)>,
        limit: Option<u64>,
    },
}
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(in crate::read) enum Join {
    Inner,
    Left,
    Right,
}
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(in crate::read) enum Agg {
    Count,
    Min,
    Max,
    Sum,
    Avg,
    StdSample,
    StdPopulation,
    VarSample,
    VarPopulation,
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::read) enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::read) enum Expr {
    Input(usize, usize),
    Param(Bind),
    Binary(Op, Box<Self>, Box<Self>),
    Null(Box<Self>, bool),
    Like(Box<Self>, Bind, Option<Bind>),
    In(Box<Self>, Vec<Bind>),
    Aggregate(Agg, Option<Box<Self>>),
    DecimalAverage {
        side: usize,
        position: usize,
        precision: u8,
        scale: u8,
    },
}
impl Op {
    pub(super) fn pair(self, l: Expr, r: Expr) -> Expr {
        Expr::Binary(self, Box::new(l), Box::new(r))
    }
    pub(super) fn combine(self, mut parts: Vec<Expr>) -> Option<Expr> {
        if parts.len() <= 1 {
            return parts.pop();
        }
        let right = parts.split_off(parts.len() / 2);
        Some(self.pair(self.combine(parts)?, self.combine(right)?))
    }
}
impl Expr {
    pub(in crate::read) fn retained_size(&self) -> u64 {
        fn bytes(b: &Bind) -> usize {
            match b {
                Bind::Binary(v) | Bind::Decimal { bytes: v, .. } => v.capacity(),
                Bind::Text(s) => s.capacity(),
                _ => 0,
            }
        }
        size_of::<Self>() as u64
            + match self {
                Self::Input(..) | Self::DecimalAverage { .. } => 0,
                Self::Binary(_, a, b) => a.retained_size() + b.retained_size(),
                Self::Null(a, _) => a.retained_size(),
                Self::Param(b) => bytes(b) as u64,
                Self::In(a, v) => {
                    a.retained_size()
                        + (v.capacity() * size_of::<Bind>() + v.iter().map(bytes).sum::<usize>())
                            as u64
                }
                Self::Like(a, v, e) => {
                    a.retained_size() + (bytes(v) + e.as_ref().map_or(0, bytes)) as u64
                }
                Self::Aggregate(_, a) => a.as_ref().map_or(0, |e| e.retained_size()),
            }
    }
    pub(in crate::read) fn sql(&self) -> Sql {
        match self {
            Self::Input(side, pos) => Sql::text(format!("t{side}.c{pos}")),
            Self::Param(b) => Sql::bind::<MySql>(b.clone()),
            Self::Binary(op, left, right) => {
                let mut s = Sql::text("(");
                s.append("", left.sql());
                s.append(
                    match op {
                        Op::Eq => " = ",
                        Op::Ne => " <> ",
                        Op::Lt => " < ",
                        Op::Le => " <= ",
                        Op::Gt => " > ",
                        Op::Ge => " >= ",
                        Op::And => " AND ",
                        Op::Or => " OR ",
                    },
                    right.sql(),
                );
                s.append("", Sql::text(")"));
                s
            }
            Self::Null(value, negated) => {
                let mut s = value.sql();
                s.append(
                    "",
                    Sql::text(if *negated { " IS NOT NULL" } else { " IS NULL" }),
                );
                s
            }
            Self::In(value, values) => {
                let mut s = value.sql();
                for (i, v) in values.iter().enumerate() {
                    s.append(
                        if i == 0 { " IN (" } else { ", " },
                        Sql::bind::<MySql>(v.clone()),
                    );
                }
                s.append("", Sql::text(")"));
                s
            }
            Self::Like(value, pattern, escape) => {
                let mut s = value.sql();
                s.append(" LIKE ", Sql::bind::<MySql>(pattern.clone()));
                if let Some(e) = escape {
                    s.append(" ESCAPE ", Sql::bind::<MySql>(e.clone()))
                } else {
                    s.append("", Sql::text(" ESCAPE ''"))
                }
                s
            }
            Self::DecimalAverage {
                side,
                position,
                precision,
                scale,
            } => {
                // MySQL rounds AVG at an intermediate scale. Divide the
                // exact multiple first, then round the remainder once.
                let x = format!("t{side}.c{position}");
                let unit = if *scale == 0 {
                    "1".to_owned()
                } else {
                    format!("0.{}1", "0".repeat(usize::from(*scale) - 1))
                };
                let total = format!("SUM(CAST({x} AS DECIMAL(65,{scale})))");
                let count = format!("NULLIF(COUNT({x}), 0)");
                let step = format!("({count} * {unit})");
                let rem = format!("MOD({total}, {step})");
                Sql::text(format!(
                    "CAST((({total} - {rem}) / {count}) + CASE WHEN ABS({rem}) * 2 < {step} THEN 0 WHEN {rem} < 0 THEN -{unit} ELSE {unit} END AS DECIMAL({precision},{scale}))"
                ))
            }
            Self::Aggregate(fun, arg) => {
                let mut s = Sql::text(match fun {
                    Agg::Count => "COUNT(",
                    Agg::Max => "MAX(",
                    Agg::Min => "MIN(",
                    Agg::Sum => "SUM(",
                    Agg::Avg => "AVG(",
                    Agg::StdSample => "STDDEV_SAMP(",
                    Agg::StdPopulation => "STDDEV_POP(",
                    Agg::VarSample => "VAR_SAMP(",
                    Agg::VarPopulation => "VAR_POP(",
                });
                let mut value = arg.as_ref().map_or_else(|| Sql::text("*"), |e| e.sql());
                if matches!(fun, Agg::Avg) {
                    let mut cast = Sql::text("CAST(");
                    cast.append("", value);
                    cast.append("", Sql::text(" AS DOUBLE)"));
                    value = cast;
                }
                s.append("", value);
                s.append("", Sql::text(")"));

                s
            }
        }
    }
}
impl Plan {
    pub(in crate::read) fn limited(&self) -> bool {
        match self {
            Self::Base { .. } => false,
            Self::Select {
                source,
                limit,
                join,
                ..
            } => {
                limit.is_some()
                    || source.limited()
                    || join.as_ref().is_some_and(|(_, r, _)| r.limited())
            }
        }
    }
    pub(in crate::read) fn query(&self) -> Sql {
        match self {
            Self::Base {
                database,
                table,
                names,
            } => {
                let items = names
                    .iter()
                    .map(|n| Sql::text(n.as_deref().map_or_else(|| "1".to_string(), MySql::quote)));
                Sql::select(
                    items,
                    Sql::text(format!(
                        "{}.{}",
                        MySql::quote(database),
                        MySql::quote(table)
                    )),
                )
            }
            Self::Select {
                source,
                join,
                items,
                predicate,
                groups,
                order,
                limit,
            } => {
                let mut from = source.query().derived(0);
                if let Some((kind, right, on)) = join {
                    from.append(
                        match kind {
                            Join::Inner => " INNER JOIN ",
                            Join::Left => " LEFT JOIN ",
                            Join::Right => " RIGHT JOIN ",
                        },
                        right.query().derived(1),
                    );
                    from.append(" ON ", on.sql());
                }
                let mut q = Sql::select(items.iter().map(Expr::sql), from);
                if let Some(p) = predicate {
                    q.append(" WHERE ", p.sql())
                }
                for (i, g) in groups.iter().enumerate() {
                    q.append(if i == 0 { " GROUP BY " } else { ", " }, g.sql());
                }
                for (i, (key, asc, first)) in order.iter().enumerate() {
                    let sep = if i == 0 { " ORDER BY " } else { ", " };
                    if asc != first {
                        q.append(sep, Sql::text("ISNULL("));
                        q.append("", key.sql());
                        q.append("", Sql::text(if *asc { ") ASC, " } else { ") DESC, " }));
                        q.append("", key.sql());
                    } else {
                        q.append(sep, key.sql());
                    }
                    q.append("", Sql::text(if *asc { " ASC" } else { " DESC" }));
                }
                if let Some(n) = limit {
                    q.append(" LIMIT ", Sql::text(n.to_string()))
                }
                q
            }
        }
    }
}
