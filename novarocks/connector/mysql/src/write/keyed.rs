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

//! Original locator fields are separate from SQL-visible assignments.
use super::*;
use arrow_schema::{DataType, Field, Schema};
use keyed_dml::KeyedChange;
use novarocks_connector_types::{ConnectorRowMutationEffect as Effect, ConnectorWriteRouteId};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
pub(super) struct SignedTarget {
    pub remote: (String, String),
    pub data: Vec<ColumnFacts>,
    pub keyed: Keyed,
}

fn ordinal(index: usize) -> Result<u32> {
    u32::try_from(index).map_err(|_| invalid())
}
fn token(index: usize) -> ConnectorWriteFieldToken {
    ConnectorWriteFieldToken::from_bytes(Sha256::digest(index.to_be_bytes()).into())
}
impl Control {
    pub(super) fn sign(
        &self,
        request: ConnectorRowMutationPreparationRequest,
        table: &ConnectorTableMetadata,
        changes: &[KeyedChange],
    ) -> Result<ConnectorRowMutationPreparationOutcome> {
        request.validate(&self.catalog.key)?;
        if request.target_ref != ConnectorWriteTargetRef::main() || request.table != table.table {
            return Err(invalid());
        }
        let session = request
            .context
            .metadata_session(&self.catalog.key, self.catalog.runtime)?;
        if !self
            .catalog
            .config
            .non_transactional_merge(session.as_ref())?
        {
            return Err(Error::new(
                Kind::Unsupported,
                "MySQL row changes require non_transactional_merge",
            ));
        }
        let source = self.source(table)?;
        let keys = source.primary_key()?;
        let mut fields = table.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut identity = Vec::new();
        for (index, key) in keys.iter().enumerate() {
            let field = key.field();
            identity.push(ConnectorMutationSourceField::try_new_typed(
                token(index),
                field.clone(),
                ordinal(index)?,
                key.execution_type()?,
            )?);
            fields.push(Arc::new(field));
        }
        let n = keys.len();
        let width = table.schema().fields().len();
        let mut before = Vec::with_capacity(width);
        let mut after = Vec::with_capacity(width);
        for (i, (field, value)) in table
            .schema()
            .fields()
            .iter()
            .zip(table.execution_schema().bindings())
            .enumerate()
        {
            before.push(ConnectorMutationTargetField::try_new_typed(
                token(n + i),
                field.as_ref().clone(),
                ordinal(n + i)?,
                value.clone(),
            )?);
            let pos = n + width + i;
            after.push(ConnectorMutationTargetField::try_new_typed(
                token(pos),
                field.as_ref().clone().with_nullable(true),
                ordinal(pos)?,
                value.with_nullable(true).map_err(|_| invalid())?,
            )?);
        }
        let last = n + width * 2;
        let effect = ConnectorMutationEffectField::try_new(
            token(last),
            Field::new("action", DataType::Int8, false),
            ordinal(last)?,
        )?;
        let actions = changes
            .iter()
            .map(|change| match change {
                KeyedChange::Delete => Action::Delete,
                KeyedChange::Insert => Action::Insert,
                KeyedChange::Update(fields) => Action::Update(fields.clone()),
            })
            .collect();
        let target = SignedTarget {
            remote: source.remote.clone(),
            data: source
                .columns
                .iter()
                .map(|column| column.original.clone())
                .collect(),
            keyed: Keyed { keys, actions },
        };
        let base = ConnectorWriteBaseVersion::try_new(request.table.payload().clone())?;
        let contract = ConnectorMutationMatchContract::try_new(
            self.catalog.key.clone(),
            request.table.clone(),
            base.clone(),
            identity,
            before,
            after,
            effect,
        )?;
        Ok(ConnectorRowMutationPreparationOutcome::Prepared(
            ConnectorRowMutationPreparation::try_new(
                self.catalog.key.clone(),
                request.operation_id,
                request.table.clone(),
                request.table,
                Arc::new(Schema::new(fields)),
                request.target_ref,
                request.intent,
                base,
                contract,
                ConnectorRowMutationStrategy::PrimaryKey,
                None,
                serde_json::to_vec(&target).map_err(|_| invalid())?.into(),
            )?,
        ))
    }
}

impl Keyed {
    pub(super) fn inserts(&self) -> bool {
        self.actions.iter().any(|a| matches!(a, Action::Insert))
    }
    pub(super) fn modifies(&self) -> bool {
        self.actions.iter().any(|a| !matches!(a, Action::Insert))
    }
    pub(super) fn route(
        &self,
        input: &ConnectorWriteInputShape,
        cap: std::num::NonZeroU32,
    ) -> Result<stack::ConnectorWriteRouteFacts> {
        let mut effects = Vec::new();
        for action in &self.actions {
            let effect = match action {
                Action::Insert => Effect::Insert,
                Action::Delete => Effect::Delete,
                Action::Update(_) => Effect::Replace,
            };
            if !effects.contains(&effect) {
                effects.push(effect)
            }
        }
        let inputs = input
            .fields_iter()
            .enumerate()
            .map(|(index, f)| Ok(ConnectorMutationRouteInput::new(f.token(), ordinal(index)?)))
            .collect::<Result<Vec<_>>>()?;
        stack::ConnectorWriteRouteFacts::try_new(
            ConnectorWriteRouteId::from_bytes(Sha256::digest(b"primary key change").into()),
            effects,
            inputs,
            stack::ConnectorWriteRouteRequirements {
                colocation: stack::ConnectorWriteColocation::None,
                layout: stack::ConnectorWriteLayoutPreference::Spread(cap),
            },
        )
    }
}
