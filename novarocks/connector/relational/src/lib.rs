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

//! Pure composition of parameterized relations. No role, connection or RPC state.
// Design: ADR-0453 (docs/adr/ADR-0453-compose-relations-inside-sql-connectors.md)
mod compose;
mod render;
pub mod write;

use std::sync::Arc;

/// The dialect owns both the selected conversion and the typed parameter.
pub trait Dialect: Clone {
    type Mapping: Clone;
    type Parameter: Clone;
    fn quote(identifier: &str) -> String;
    fn placeholder(value: &Self::Parameter) -> String;
    fn projected_placeholder(value: &Self::Parameter) -> String;
    fn equality(column: &Self::Mapping, value: &Self::Parameter) -> Result<Guarantee, Error>;
    fn comparable(left: &Self::Mapping, right: &Self::Mapping) -> bool;
    fn ordered(column: &Self::Mapping) -> bool;
    fn groupable(column: &Self::Mapping) -> bool;
    fn count() -> Self::Mapping;
    fn literal(value: &Self::Parameter) -> Result<Field<Self::Mapping>, Error>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guarantee {
    Exact,
    Superset,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidColumn,
    TypeMismatch,
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field<M> {
    pub name: String,
    pub mapping: M,
    pub nullable: bool,
}

/// Positions are valid only in the layout that produced them. A retained key
/// cannot accidentally resolve to the new first column after a permutation.
#[derive(Clone, Debug)]
pub struct Column {
    layout: Arc<()>,
    index: usize,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Relational operation failed: {self:?}")
    }
}
impl std::error::Error for Error {}

pub enum Select<P> {
    Column(Column),
    Literal(P),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Join {
    Inner,
    Left,
    Right,
}

#[derive(Clone)]
/// A dialect-produced SQL fragment. Bind markers travel with their values
/// even when a projection precedes the input that created it.
pub struct Sql<P> {
    text: String,
    params: Vec<P>,
}

#[derive(Clone)]
struct Item<D: Dialect> {
    expression: Sql<D::Parameter>,
    field: Field<D::Mapping>,
}

#[derive(Clone)]
pub struct Relation<D: Dialect> {
    layout: Arc<()>,
    source: Sql<D::Parameter>,
    items: Vec<Item<D>>,
    predicates: Vec<Sql<D::Parameter>>,
    group: Option<Sql<D::Parameter>>,
    having: Option<Sql<D::Parameter>>,
    order: Option<Sql<D::Parameter>>,
    limit: Option<u64>,
    residual: bool,
}

pub struct Query<D: Dialect> {
    pub sql: String,
    pub parameters: Vec<D::Parameter>,
    pub outputs: Vec<Field<D::Mapping>>,
    pub needs_recheck: bool,
}

impl<D: Dialect> Query<D> {
    /// Empty logical projections still have one physical cardinality column.
    pub fn has_hidden_constant(&self) -> bool {
        self.outputs.is_empty()
    }
}

impl<D: Dialect> Relation<D> {
    fn new(source: Sql<D::Parameter>, items: Vec<Item<D>>) -> Self {
        Self {
            layout: Arc::new(()),
            source,
            items,
            predicates: vec![],
            group: None,
            having: None,
            order: None,
            limit: None,
            residual: false,
        }
    }

    pub fn table(database: &str, table: &str, columns: Vec<Field<D::Mapping>>) -> Self {
        let source = Sql::text(format!("{}.{} AS t", D::quote(database), D::quote(table)));
        let items = columns
            .into_iter()
            .map(|field| Item {
                expression: Sql::text(format!("t.{}", D::quote(&field.name))),
                field,
            })
            .collect();
        Self::new(source, items)
    }

    /// Preserve submitted text. Column names are supplied by the description,
    /// never obtained by parsing or splitting the native statement.
    pub fn native(sql: String, columns: Vec<Field<D::Mapping>>) -> Self {
        Self::derived(Sql::text(sql), columns)
    }

    pub fn column(&self, index: usize) -> Result<Column, Error> {
        self.items.get(index).ok_or(Error::InvalidColumn)?;
        Ok(Column {
            layout: self.layout.clone(),
            index,
        })
    }

    fn resolve(&self, column: &Column) -> Result<&Item<D>, Error> {
        if !Arc::ptr_eq(&column.layout, &self.layout) {
            return Err(Error::InvalidColumn);
        }
        self.items.get(column.index).ok_or(Error::InvalidColumn)
    }
}
