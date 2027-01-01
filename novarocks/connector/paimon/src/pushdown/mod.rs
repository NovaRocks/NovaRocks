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

//! Immutable scan choices. Dynamic partition feedback is local to planning.
mod predicate;
use crate::domain::{PaimonColumn as Key, PaimonReadView as Table};
use crate::recipe::{Recipe, invalid};
use novarocks_connector_types::ConnectorError as Error;
use paimon::spec::{Predicate, TableSchema};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Choices {
    pub(crate) narrow: bool,
    pub(crate) filter: Option<Predicate>,
    pub(crate) limit: Option<u64>,
}

pub(crate) fn append(schema: &TableSchema) -> bool {
    schema.primary_keys().is_empty() && !schema.core_options().deletion_vectors_enabled()
}

impl Choices {
    pub(crate) fn check(&self, schema: &TableSchema) -> Result<(), Error> {
        if self
            .filter
            .as_ref()
            .is_some_and(|p| !predicate::validate(schema, p))
            || self
                .limit
                .is_some_and(|n| n == 0 || usize::try_from(n).is_err())
            || ((self.filter.is_some() || self.limit.is_some()) && !append(schema))
            || (self.filter.is_some() && self.limit.is_some())
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Table {
    pub(crate) fn with_choices(&self, choices: Choices) -> Result<Self, Error> {
        Self::encode(Recipe {
            choices,
            ..self.recipe.as_ref().clone()
        })
    }
    /// Baseline from the identical frozen table and output bindings.
    #[cfg(feature = "testkit")]
    pub fn without_pushdown(&self) -> Result<Self, Error> {
        self.with_choices(Choices::default())
    }
    pub(crate) fn inputs(&self) -> Result<Vec<Key>, Error> {
        if !self.recipe.choices.narrow || self.projection().is_empty() {
            return self.columns();
        }
        let mut used = BTreeSet::new();
        Ok(self
            .keys()?
            .into_iter()
            .filter(|k| used.insert(k.field_id()))
            .collect())
    }
}
use novarocks_connector_api::connector::read_stack::{DynamicFilterSnapshot, adapter::*};
use novarocks_connector_types::{Constraint, TupleDomain, relation::*};
use paimon::ReadBuilder;

pub(crate) fn relation(
    inputs: &[RelationInput<'_, Table, Key>],
    proposal: &RelationProposal,
) -> RelationApplication<Table, Key> {
    let ([input], RelationOperation::Limit(n)) = (inputs, &proposal.operation) else {
        return Ok(None);
    };
    let table = input.table;
    let choices = &table.recipe.choices;
    if *n == 0
        || usize::try_from(*n).is_err()
        || choices.limit.is_some()
        || choices.narrow
        || choices.filter.is_some()
        || !append(&table.recipe.schema)
        || input.types != proposal.outputs
        || input.columns.len() != input.types.len()
        || table.columns()?.iter().ne(input.columns.iter().copied())
    {
        return Ok(None);
    }
    let hinted = table.with_choices(Choices {
        limit: Some(*n),
        ..choices.clone()
    })?;
    Ok(Some(AppliedRelation {
        table: hinted,
        columns: input.columns.iter().map(|c| (*c).clone()).collect(),
        types: input.types.to_vec(),
        estimate: input.estimate.clone(),
        guarantee: RelationGuarantee::Limit { guaranteed: false },
    }))
}

pub(crate) fn unrestricted(c: &Constraint<Key>) -> bool {
    c.summary().is_all() && c.expression().is_constant_true()
}

pub(crate) fn filter(
    table: &Table,
    offered: &Constraint<Key>,
    exact: impl FnOnce(&Predicate) -> Result<bool, Error>,
) -> TypedConnectorReadFilterResult<Table, Key> {
    let prior = &table.recipe.choices;
    // Unknown expressions may fail during evaluation. Do not change their
    // evaluation boundary, even when some summary columns are translatable.
    if !append(&table.recipe.schema)
        || !offered.expression().is_constant_true()
        || prior.limit.is_some()
        || prior.filter.is_some()
    {
        return Ok(None);
    }
    let Some((predicate, complete)) = predicate::translate(table, offered.summary(), None)? else {
        return Ok(None);
    };
    let remaining = if complete && exact(&predicate)? {
        Constraint::of_summary(TupleDomain::all())
    } else {
        offered.clone()
    };
    let accepted = table.with_choices(Choices {
        filter: Some(predicate),
        ..prior.clone()
    })?;
    Ok(Some(TypedConnectorReadFilterApplication::new(
        accepted, remaining, None,
    )))
}

#[derive(Default)]
pub(crate) struct PlanningHints {
    pub(crate) partitions: BTreeSet<Key>,
    allow_limit: bool,
}
impl PlanningHints {
    pub(crate) fn new(
        table: &Table,
        targets: &BTreeSet<Key>,
        complete: bool,
    ) -> Result<Self, Error> {
        let schema = &table.recipe.schema;
        let mut partitions = BTreeSet::new();
        if append(schema) {
            for key in table.columns()? {
                if targets.contains(&key) && schema.partition_keys().iter().any(|p| p == key.name())
                {
                    partitions.insert(key);
                }
            }
        }
        Ok(Self {
            partitions,
            allow_limit: complete && targets.is_empty(),
        })
    }
    pub(crate) fn select(
        &self,
        table: &Table,
        feedback: &DynamicFilterSnapshot<Key>,
    ) -> Result<(Option<Predicate>, Option<usize>), Error> {
        let choices = &table.recipe.choices;
        let mut filter = choices.filter.clone();
        if feedback.is_complete()
            && !self.partitions.is_empty()
            && let Some((dynamic, _)) =
                predicate::translate(table, feedback.current_predicate(), Some(&self.partitions))?
        {
            filter = Some(match filter {
                Some(original) => Predicate::and(vec![original, dynamic]),
                None => dynamic,
            });
        }
        let limit = if self.allow_limit
            && filter.is_none()
            && feedback.is_complete()
            && feedback.current_predicate().is_all()
        {
            choices.limit.and_then(|n| usize::try_from(n).ok())
        } else {
            None
        };
        Ok((filter, limit))
    }
}

pub(crate) fn configure(
    builder: &mut ReadBuilder<'_>,
    filter: Option<Predicate>,
    limit: Option<usize>,
) {
    // A single call preserves both static and dynamic partition conjuncts.
    if let Some(filter) = filter {
        builder.with_filter(filter);
    }
    if let Some(limit) = limit {
        builder.with_limit(limit);
    }
}

#[cfg(test)]
mod tests;
