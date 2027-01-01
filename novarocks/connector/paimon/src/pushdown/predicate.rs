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

//! Translate whole column domains. A gap inside a union would lose rows,
//! so unsupported disjuncts decline that column as a whole.
use super::{Error, Key, Table, invalid};
use crate::schema::PaimonDataType as T;
use novarocks_connector_types::{
    Bound, ConnectorValue as V, ConnectorValueType as Kind, Domain, TupleDomain,
};
use paimon::spec::{
    Datum as D, Predicate as P, PredicateBuilder, PredicateOperator as Op, TableSchema,
};
use std::collections::BTreeSet;

fn literal(value: &V) -> Option<D> {
    Some(match value {
        V::TinyInt(v) => D::TinyInt(*v),
        V::SmallInt(v) => D::SmallInt(*v),
        V::Integer(v) => D::Int(*v),
        V::BigInt(v) => D::Long(*v),
        V::Date(v) => D::Date(*v),
        _ => return None,
    })
}

fn kind(ty: T) -> Option<Kind> {
    Some(match ty {
        T::Int8 => Kind::TinyInt,
        T::Int16 => Kind::SmallInt,
        T::Int32 => Kind::Integer,
        T::Int64 => Kind::BigInt,
        T::Date32 => Kind::Date,
        _ => return None,
    })
}

fn column(b: &PredicateBuilder, key: &Key, domain: &Domain) -> Option<P> {
    if kind(key.data_type())? != domain.value_type() || domain.is_all() || domain.is_none() {
        return None;
    }
    let name = key.name();
    if domain.values().is_all() {
        return b.is_not_null(name).ok();
    }
    let mut choices = Vec::new();
    for range in domain.values().ranges() {
        if let Some(value) = range.single_value() {
            choices.push(b.equal(name, literal(value)?).ok()?);
            continue;
        }
        let mut terms = Vec::new();
        match range.low() {
            Bound::Inclusive(v) => terms.push(b.greater_or_equal(name, literal(v)?).ok()?),
            Bound::Exclusive(v) => terms.push(b.greater_than(name, literal(v)?).ok()?),
            Bound::Unbounded => {}
        }
        match range.high() {
            Bound::Inclusive(v) => terms.push(b.less_or_equal(name, literal(v)?).ok()?),
            Bound::Exclusive(v) => terms.push(b.less_than(name, literal(v)?).ok()?),
            Bound::Unbounded => {}
        }
        if terms.is_empty() {
            return None;
        }
        choices.push(P::and(terms));
    }
    if domain.null_allowed() {
        choices.push(b.is_null(name).ok()?);
    }
    (!choices.is_empty()).then(|| P::or(choices))
}

/// The second value denotes complete translation, not exact SDK execution.
pub(super) fn translate(
    table: &Table,
    summary: &TupleDomain<Key>,
    requested: Option<&BTreeSet<Key>>,
) -> Result<Option<(P, bool)>, Error> {
    let Some(domains) = summary.domains() else {
        return Ok(None);
    };
    let fields = table.columns()?;
    let schema = &table.recipe.schema;
    let b = PredicateBuilder::new(schema.fields());
    let mut accepted = Vec::new();
    for (key, domain) in domains {
        if fields.get(key.output_ordinal() as usize) != Some(key) {
            return Err(invalid());
        }
        if requested.is_some_and(|set| {
            !set.contains(key) || !schema.partition_keys().iter().any(|p| p == key.name())
        }) {
            continue;
        }
        if let Some(pred) = column(&b, key, domain) {
            accepted.push(pred);
        }
    }
    let complete = accepted.len() == domains.len();
    Ok((!accepted.is_empty()).then(|| (P::and(accepted), complete)))
}

// Recheck the narrow grammar after crossing the private wire. In particular,
// a valid SDK predicate for another schema cannot select a same-named field.
pub(super) fn validate(schema: &TableSchema, filter: &P) -> bool {
    match filter {
        P::And(children) | P::Or(children) => {
            !children.is_empty() && children.iter().all(|child| validate(schema, child))
        }
        P::Leaf {
            column,
            index,
            data_type,
            op,
            literals,
        } => {
            let Some(field) = schema.fields().get(*index) else {
                return false;
            };
            if field.name() != column || field.data_type() != data_type {
                return false;
            }
            let Some(t) = T::from_sdk(data_type).ok().and_then(kind) else {
                return false;
            };
            match (op, literals.as_slice()) {
                (Op::IsNull | Op::IsNotNull, []) => true,
                (Op::Eq | Op::GtEq | Op::Gt | Op::LtEq | Op::Lt, [v]) => matches!(
                    (t, v),
                    (Kind::TinyInt, D::TinyInt(_))
                        | (Kind::SmallInt, D::SmallInt(_))
                        | (Kind::Integer, D::Int(_))
                        | (Kind::BigInt, D::Long(_))
                        | (Kind::Date, D::Date(_))
                ),
                _ => false,
            }
        }
        _ => false,
    }
}
