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

use super::{Dialect, Field, Item, Query, Relation, Sql};

impl<P> Sql<P> {
    pub fn bind<D: Dialect<Parameter = P>>(value: P) -> Self {
        Self {
            text: D::placeholder(&value),
            params: vec![value],
        }
    }
    pub fn finish(self) -> (String, Vec<P>) {
        (self.text, self.params)
    }
    pub fn derived(self, side: usize) -> Self {
        Self {
            text: format!("({}\n) AS t{side}", self.text),
            params: self.params,
        }
    }
    /// Name all derived outputs by position, independently of their SQL labels.
    pub fn with_column_aliases(mut self, width: usize) -> Self {
        let names = (0..width)
            .map(|index| format!("c{index}"))
            .collect::<Vec<_>>();
        let aliases = if names.is_empty() {
            String::new()
        } else {
            format!("({})", names.join(", "))
        };
        // A newline terminates a trailing line comment in native SQL.
        self.text = format!("({}\n) AS t{aliases}", self.text);
        self
    }
    pub fn select(items: impl IntoIterator<Item = Self>, from: Self) -> Self {
        let mut sql = Self::text("SELECT ");
        let mut any = false;
        for (i, item) in items.into_iter().enumerate() {
            sql.append(if any { ", " } else { "" }, item);
            sql.text.push_str(&format!(" AS c{i}"));
            any = true;
        }
        if !any {
            sql.text.push_str("1 AS c0")
        }
        sql.append(" FROM ", from);
        sql
    }
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            params: vec![],
        }
    }

    pub fn append(&mut self, token: &str, sql: Self) {
        self.text.push_str(token);
        self.text.push_str(&sql.text);
        self.params.extend(sql.params);
    }
}

impl<D: Dialect> Relation<D> {
    pub(super) fn parameter(value: D::Parameter) -> Sql<D::Parameter> {
        Sql::bind::<D>(value)
    }

    pub(super) fn render(&self) -> Sql<D::Parameter> {
        let mut select = Sql::select(
            self.items.iter().map(|item| item.expression.clone()),
            self.source.clone(),
        );
        for (index, filter) in self.predicates.iter().enumerate() {
            select.append(if index == 0 { " WHERE " } else { " AND " }, filter.clone());
        }
        for (keyword, expr) in [
            (" GROUP BY ", &self.group),
            (" HAVING ", &self.having),
            (" ORDER BY ", &self.order),
        ] {
            if let Some(sql) = expr {
                select.append(keyword, sql.clone());
            }
        }
        if let Some(n) = self.limit {
            select.text.push_str(&format!(" LIMIT {n}"));
        }
        select
    }

    pub fn query(&self) -> Query<D> {
        let sql = self.render();
        Query {
            sql: sql.text,
            parameters: sql.params,
            outputs: self.items.iter().map(|i| i.field.clone()).collect(),
            needs_recheck: self.residual,
        }
    }

    pub(super) fn derived(source: Sql<D::Parameter>, fields: Vec<Field<D::Mapping>>) -> Self {
        let source = source.with_column_aliases(fields.len());
        let items = fields
            .into_iter()
            .enumerate()
            .map(|(index, field)| Item {
                expression: Sql::text(format!("t.c{index}")),
                field,
            })
            .collect();
        Self::new(source, items)
    }

    pub(super) fn nested(&self) -> Self {
        let mut relation = Self::derived(
            self.render(),
            self.items.iter().map(|i| i.field.clone()).collect(),
        );
        // Nesting changes the SQL scope but not the exposed positions.
        relation.layout = self.layout.clone();
        relation.residual = self.residual;
        relation
    }
}
