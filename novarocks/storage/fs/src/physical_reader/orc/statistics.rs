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

use std::io::{self, Read};

use bytes::Bytes;
use novarocks_connector_types::{ConnectorValueRef as Value, ConnectorValueType as Type, Domain};
use orc_rust::{
    compression::{Compression, Decompressor},
    proto::{ColumnStatistics, Metadata, r#type::Kind},
};
use prost::Message;

use super::{OrcStripe, OrcType, corrupt};
use crate::{FileError, FileErrorKind, FileReadContext, FileResult, OrcRootPredicate};

/// The plain tail was already decoded for the bucket check. Compressed
/// Metadata can wait for binding, which may eliminate all the predicates.
pub(super) enum Retained {
    Plain(Metadata),
    Compressed(Bytes, Compression),
}

impl Retained {
    fn decode(self) -> FileResult<Metadata> {
        match self {
            Self::Plain(metadata) => Ok(metadata),
            Self::Compressed(bytes, codec) => {
                let mut decoded = Vec::new();
                Decompressor::new(bytes, Some(codec), Vec::new())
                    .read_to_end(&mut decoded)
                    .map_err(|err| {
                        let kind = if err.kind() == io::ErrorKind::OutOfMemory {
                            FileErrorKind::ResourceExhausted
                        } else {
                            FileErrorKind::Corrupt
                        };
                        FileError::with_source(
                            kind,
                            "invalid compressed ORC stripe statistics",
                            err,
                        )
                    })?;
                Metadata::decode(decoded.as_slice()).map_err(|err| {
                    FileError::with_source(
                        FileErrorKind::Corrupt,
                        "invalid ORC stripe statistics",
                        err,
                    )
                })
            }
        }
    }
}

/// Only compared columns survive binding. Interpret their evidence when the
/// split cursor reaches a stripe, using its original Metadata ordinal.
#[derive(Default)]
pub(super) struct Pruning(Vec<Column>);

struct Column {
    domain: Domain,
    stripes: Vec<Evidence>,
}

impl Pruning {
    pub(super) fn bind(
        retained: Option<Retained>,
        types: &[OrcType],
        predicates: &[OrcRootPredicate],
        context: &FileReadContext,
    ) -> FileResult<Self> {
        context.check_active()?;
        let Some(retained) = retained else {
            return Ok(Self::default());
        };
        let mut roots = Vec::new();
        for predicate in predicates {
            if let Some(id) = type_id(types, predicate)? {
                roots.push((id, predicate.domain()));
            }
        }
        if roots.is_empty() {
            return Ok(Self::default());
        }
        let metadata = retained.decode()?;
        context.check_active()?;
        if metadata.stripe_stats.is_empty() {
            return Ok(Self::default());
        }
        let mut columns = Vec::with_capacity(roots.len());
        for (id, domain) in roots {
            context.check_active()?;
            let stripes = metadata
                .stripe_stats
                .iter()
                .map(|stripe| Evidence::extract(stripe.col_stats.get(id)))
                .collect();
            columns.push(Column {
                domain: domain.clone(),
                stripes,
            });
        }
        Ok(Self(columns))
    }

    pub(super) fn should_skip(&self, stripe: &OrcStripe) -> FileResult<bool> {
        for column in &self.0 {
            let evidence = column
                .stripes
                .get(stripe.ordinal)
                .ok_or_else(|| corrupt("ORC stripe statistics do not match the directory"))?;
            if evidence.excludes(&column.domain, stripe.row_count)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn type_id(types: &[OrcType], predicate: &OrcRootPredicate) -> FileResult<Option<usize>> {
    let id = *types
        .first()
        .and_then(|root| root.subtypes.get(predicate.root()))
        .ok_or_else(|| FileError::invalid("ORC predicate names a missing root"))?
        as usize;
    let ty = types
        .get(id)
        .ok_or_else(|| corrupt("invalid ORC root type ID"))?;
    // The generated kind accessor would turn an unknown wire value into BOOLEAN.
    let exact = matches!(
        (Kind::try_from(ty.kind), predicate.domain().value_type()),
        (Ok(Kind::Int), Type::Integer)
            | (Ok(Kind::Long), Type::BigInt)
            | (Ok(Kind::Boolean), Type::Boolean)
    );
    Ok(exact.then_some(id))
}

#[derive(Default)]
struct Evidence {
    non_null: Option<u64>,
    has_null: Option<bool>,
    minimum: Option<i64>,
    maximum: Option<i64>,
    true_count: Option<u64>,
}

impl Evidence {
    fn extract(stats: Option<&ColumnStatistics>) -> Self {
        let Some(stats) = stats else {
            return Self::default();
        };
        let integers = stats.int_statistics.as_ref();
        Self {
            non_null: stats.number_of_values,
            has_null: stats.has_null,
            minimum: integers.and_then(|s| s.minimum),
            maximum: integers.and_then(|s| s.maximum),
            true_count: stats
                .bucket_statistics
                .as_ref()
                .and_then(|s| s.count.first().copied()),
        }
    }

    fn excludes(&self, domain: &Domain, rows: u64) -> FileResult<bool> {
        if let Some(count) = self.non_null
            && (count > rows
                || self
                    .has_null
                    .is_some_and(|has_null| has_null != (count < rows)))
        {
            return Err(corrupt("inconsistent ORC stripe null count"));
        }
        let may_have_null = self.has_null != Some(false) && self.non_null != Some(rows);
        let may_have_non_null = self.non_null != Some(0);
        let (lower, upper) = if domain.value_type() == Type::Boolean {
            let bound = self.boolean_bound(rows)?;
            (bound, bound)
        } else {
            if let (Some(min), Some(max)) = (self.minimum, self.maximum)
                && min > max
            {
                return Err(corrupt("inverted ORC stripe integer bounds"));
            }
            let convert = |n: i64| match domain.value_type() {
                Type::Integer => i32::try_from(n).ok().map(Value::Integer),
                Type::BigInt => Some(Value::BigInt(n)),
                _ => unreachable!("only exact integer roots have integer bounds"),
            };
            (
                self.minimum.and_then(convert),
                self.maximum.and_then(convert),
            )
        };
        let judgement = domain.judge_bounds(may_have_null, may_have_non_null, lower, upper)?;
        Ok(!judgement.overlaps)
    }

    fn boolean_bound(&self, rows: u64) -> FileResult<Option<Value<'static>>> {
        let Some(trues) = self.true_count else {
            return Ok(None);
        };
        if trues > rows || self.non_null.is_some_and(|count| trues > count) {
            return Err(corrupt("inconsistent ORC stripe true count"));
        }
        Ok(match self.non_null {
            Some(count) if count > 0 && (trues == 0 || trues == count) => {
                Some(Value::Boolean(trues != 0))
            }
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests;
