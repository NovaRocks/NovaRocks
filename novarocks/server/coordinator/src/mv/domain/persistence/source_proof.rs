// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::BTreeMap;

use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_mv::persistence::{
    codec::{
        BoundFieldUse, BoundQueryPathStep, BoundSourceTreeNode, BoundUseLocation, ViewBindingFacts,
    },
    identity::FieldIdentity,
};
use novarocks_sql::planning::mv::{
    SqlMvFieldPath, SqlMvFieldSources, SqlMvFieldUse, SqlMvQueryPathStep, SqlMvUseLocation,
};

use crate::mv::domain::application::{MvApplicationError, MvApplicationErrorKind};

pub(super) type ObservedFieldPaths = BTreeMap<(u32, SqlMvFieldPath), Vec<FieldIdentity>>;

/// Facts frozen on the original view operation before observing its sources.
#[derive(Clone, Copy)]
pub(crate) struct MvViewBindingTarget {
    pub(crate) view_uuid: Option<[u8; 16]>,
    pub(crate) reset_operation_id: Option<[u8; 16]>,
}

pub(super) fn bind_field_uses(
    target: MvViewBindingTarget,
    uses: &[SqlMvFieldUse],
    observed_paths: &ObservedFieldPaths,
    context: &ConnectorRequestContext,
) -> Result<ViewBindingFacts, MvApplicationError> {
    let mut ordered = uses.iter().collect::<Vec<_>>();
    ordered.sort_unstable_by(|left, right| {
        (&left.query_path, left.location).cmp(&(&right.query_path, right.location))
    });
    let mut interner = SourceInterner {
        observed_paths,
        context,
        visited: BTreeMap::new(),
        interned: BTreeMap::new(),
        nodes: Vec::new(),
    };
    let uses = ordered
        .into_iter()
        .map(|use_| {
            Ok(BoundFieldUse {
                query_path: use_.query_path.iter().copied().map(query_step).collect(),
                location: use_location(use_.location),
                source_node: interner.bind(&use_.sources)?,
            })
        })
        .collect::<Result<_, MvApplicationError>>()?;
    Ok(ViewBindingFacts {
        unknown_sources: Vec::new(),
        policy_applied: false,
        view_uuid: target.view_uuid,
        reset_operation_id: target.reset_operation_id,
        uses,
        source_nodes: interner.nodes,
    })
}

struct SourceInterner<'a> {
    observed_paths: &'a ObservedFieldPaths,
    context: &'a ConnectorRequestContext,
    // SQL nodes share Arc allocations. This cache never enters storage.
    visited: BTreeMap<*const SqlMvFieldSources, u32>,
    interned: BTreeMap<BoundSourceTreeNode, u32>,
    nodes: Vec<BoundSourceTreeNode>,
}

impl SourceInterner<'_> {
    #[recursive::recursive]
    fn bind(&mut self, source: &SqlMvFieldSources) -> Result<u32, MvApplicationError> {
        self.context
            .original_operation_control()
            .check_active()
            .map_err(|error| {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            })?;
        let key = std::ptr::from_ref(source);
        if let Some(index) = self.visited.get(&key) {
            return Ok(*index);
        }
        let node = match source {
            SqlMvFieldSources::Empty => BoundSourceTreeNode::Empty,
            SqlMvFieldSources::Field { occurrence, path } => {
                let occurrence_id = occurrence.get();
                let field_id_path = self
                    .observed_paths
                    .get(&(occurrence_id, path.clone()))
                    .cloned()
                    .ok_or_else(|| {
                        invalid(format!(
                            "MV field use has no declaration in source occurrence {occurrence_id}"
                        ))
                    })?;
                BoundSourceTreeNode::Field {
                    occurrence_id,
                    field_id_path,
                }
            }
            SqlMvFieldSources::Arguments(children) => BoundSourceTreeNode::Arguments(
                children
                    .iter()
                    .map(|child| self.bind(child))
                    .collect::<Result<_, _>>()?,
            ),
            SqlMvFieldSources::UnionAll([left, right]) => {
                BoundSourceTreeNode::UnionAll([self.bind(left)?, self.bind(right)?])
            }
        };
        let index = match self.interned.get(&node) {
            Some(index) => *index,
            None => {
                let index = u32::try_from(self.nodes.len())
                    .map_err(|_| invalid("MV source node index exceeds its wire representation"))?;
                self.interned.insert(node.clone(), index);
                self.nodes.push(node);
                index
            }
        };
        self.visited.insert(key, index);
        Ok(index)
    }
}

fn query_step(step: SqlMvQueryPathStep) -> BoundQueryPathStep {
    use BoundQueryPathStep as Bound;
    use SqlMvQueryPathStep as Sql;
    match step {
        Sql::Cte(index) => Bound::Cte(index),
        Sql::UnionLeft => Bound::UnionLeft,
        Sql::UnionRight => Bound::UnionRight,
        Sql::From => Bound::From,
        Sql::JoinLeft => Bound::JoinLeft,
        Sql::JoinRight => Bound::JoinRight,
        Sql::ScalarSubquery(index) => Bound::ScalarSubquery(index),
        Sql::PredicateSubquery(index) => Bound::PredicateSubquery(index),
    }
}

fn use_location(location: SqlMvUseLocation) -> BoundUseLocation {
    use BoundUseLocation as Bound;
    use SqlMvUseLocation as Sql;
    match location {
        Sql::UnnestArgument(index) => Bound::UnnestArgument(index),
        Sql::ValuesItem(index) => Bound::ValuesItem(index),
        Sql::Output(index) => Bound::Output(index),
        Sql::Filter => Bound::Filter,
        Sql::GroupKey(index) => Bound::GroupKey(index),
        Sql::Having => Bound::Having,
        Sql::OrderBy(index) => Bound::OrderBy(index),
        Sql::JoinCondition => Bound::JoinCondition,
        Sql::ScalarProbe(index) => Bound::ScalarProbe(index),
        Sql::RelationMarkPredicate(index) => Bound::RelationMarkPredicate(index),
        Sql::PredicateProbe(index) => Bound::PredicateProbe(index),
    }
}

fn invalid(message: impl Into<String>) -> MvApplicationError {
    MvApplicationError::new(MvApplicationErrorKind::InvalidRequest, message)
}
