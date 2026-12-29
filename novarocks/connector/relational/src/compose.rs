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

use super::{Column, Dialect, Error, Field, Guarantee, Item, Join, Relation, Select, Sql};
use std::sync::Arc;

impl<D: Dialect> Relation<D> {
    // Never move a cardinality-changing operation ahead of a local recheck,
    // or drop columns that the original predicate may still need.
    fn exact_input(&self) -> Result<(), Error> {
        if self.residual {
            Err(Error::Unsupported)
        } else {
            Ok(())
        }
    }

    pub fn project(&self, selection: Vec<(String, Select<D::Parameter>)>) -> Result<Self, Error> {
        self.exact_input()?;
        let mut result = self.clone();
        result.items = selection
            .into_iter()
            .map(|(name, expr)| {
                let mut item = match expr {
                    Select::Column(column) => self.resolve(&column)?.clone(),
                    Select::Literal(value) => Item {
                        field: D::literal(&value)?,
                        expression: Sql {
                            text: D::projected_placeholder(&value),
                            params: vec![value],
                        },
                    },
                };
                item.field.name = name;
                Ok(item)
            })
            .collect::<Result<_, Error>>()?;
        result.layout = Arc::new(());
        Ok(result)
    }

    /// Caller keeps the original predicate whenever query().needs_recheck.
    pub fn filter_eq(&self, column: &Column, value: D::Parameter) -> Result<Self, Error> {
        let field = &self.resolve(column)?.field;
        let guarantee = D::equality(&field.mapping, &value)?;
        if guarantee == Guarantee::Unsupported {
            return Err(Error::Unsupported);
        }
        let mut result = if self.limit.is_some() || self.group.is_some() {
            self.nested()
        } else {
            self.clone()
        };
        let mut sql = result.resolve(column)?.expression.clone();
        sql.append(" = ", Self::parameter(value));
        result.predicates.push(sql);
        result.residual |= guarantee == Guarantee::Superset;
        Ok(result)
    }

    pub fn limit(&self, rows: u64) -> Result<Self, Error> {
        self.exact_input()?;
        let mut result = self.clone();
        result.limit = Some(self.limit.map_or(rows, |old| old.min(rows)));
        Ok(result)
    }

    /// Descending order with NULLs last only, for dialects proving this order.
    pub fn top_desc(&self, key: &Column, rows: u64) -> Result<Self, Error> {
        self.exact_input()?;
        if !D::ordered(&self.resolve(key)?.field.mapping) {
            return Err(Error::Unsupported);
        }
        let mut result = if self.limit.is_some() {
            self.nested()
        } else {
            self.clone()
        };
        let mut sql = result.resolve(key)?.expression.clone();
        sql.text.push_str(" DESC");
        result.order = Some(sql);
        result.limit = Some(rows);
        Ok(result)
    }

    pub fn group_count(
        &self,
        key: &Column,
        name: String,
        minimum: Option<D::Parameter>,
    ) -> Result<Self, Error> {
        self.exact_input()?;
        if !D::groupable(&self.resolve(key)?.field.mapping) {
            return Err(Error::Unsupported);
        }
        let mut result = if self.limit.is_some() || self.group.is_some() {
            self.nested()
        } else {
            self.clone()
        };
        let key = result.resolve(key)?.clone();
        let mapping = D::count();
        result.group = Some(key.expression.clone());
        if let Some(minimum) = minimum {
            if D::equality(&mapping, &minimum)? != Guarantee::Exact || !D::ordered(&mapping) {
                return Err(Error::Unsupported);
            }
            let mut having = Sql::text("COUNT(*)");
            having.append(" >= ", Self::parameter(minimum));
            result.having = Some(having);
        }
        result.items = vec![
            key,
            Item {
                field: Field {
                    name,
                    mapping,
                    nullable: false,
                },
                expression: Sql::text("COUNT(*)"),
            },
        ];
        result.layout = Arc::new(());
        Ok(result)
    }

    /// ON restrictions stay inside ON, including for a null-extended right side.
    pub fn join(
        &self,
        right: &Self,
        kind: Join,
        left_key: &Column,
        right_key: &Column,
        right_filter: Option<(&Column, D::Parameter)>,
    ) -> Result<Self, Error> {
        self.exact_input()?;
        right.exact_input()?;
        if !D::comparable(
            &self.resolve(left_key)?.field.mapping,
            &right.resolve(right_key)?.field.mapping,
        ) {
            return Err(Error::Unsupported);
        }
        let mut source = Sql::text("(");
        source.append("", self.render());
        source.append(
            match kind {
                Join::Inner => ") AS l INNER JOIN (",
                Join::Left => ") AS l LEFT JOIN (",
                Join::Right => ") AS l RIGHT JOIN (",
            },
            right.render(),
        );
        source.text.push_str(&format!(
            ") AS r ON l.c{} = r.c{}",
            left_key.index, right_key.index
        ));
        if let Some((key, value)) = right_filter {
            if D::equality(&right.resolve(key)?.field.mapping, &value)? != Guarantee::Exact {
                return Err(Error::Unsupported);
            }
            source.append(&format!(" AND r.c{} = ", key.index), Self::parameter(value));
        }
        let mut items = vec![];
        for (side, relation, nullable) in [
            ("l", self, kind == Join::Right),
            ("r", right, kind == Join::Left),
        ] {
            for (i, item) in relation.items.iter().enumerate() {
                let mut field = item.field.clone();
                field.nullable |= nullable;
                items.push(Item {
                    field,
                    expression: Sql::text(format!("{side}.c{i}")),
                });
            }
        }
        Ok(Self::new(source, items))
    }
}
