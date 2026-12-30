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

use super::*;
use crate::batch::{Batch, Column, Command, Visibility};
use crate::config::{DECIMALS, ROUNDING, TypeOptions, UNSUPPORTED, enum_value};
use novarocks_scalar_types::TemporalPrecision;
use stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorPreparedWriterFinish,
};

pub(super) struct Execution {
    pub(super) adapter: Adapter,
    pub(super) config: Arc<Config>,
}
impl Recipe {
    fn visibility(&self) -> Visibility {
        if self.transactional {
            Visibility::Transactional
        } else {
            Visibility::Immediate
        }
    }

    fn insert(&self, id: i64) -> Result<Command> {
        let (destination, sink_id, visibility) = match self.mode {
            Destination::Staged => (&self.stage, Some(id), Visibility::Private),
            Destination::Direct => (&self.target, None, self.visibility()),
            Destination::Rename => (&self.stage, None, Visibility::Private),
            Destination::NoInsert => return Err(invalid()),
        };
        let names = self
            .names
            .iter()
            .chain(sink_id.map(|_| &self.id))
            .map(|s| quote(s))
            .collect::<Vec<_>>();
        Ok(Command {
            sql: format!(
                "INSERT INTO {} ({}) VALUES ({})",
                table(&self.schema, destination),
                names.join(", "),
                vec!["?"; names.len()].join(", ")
            ),
            inputs: (0..self.names.len()).collect(),
            sink_id,
            visibility,
        })
    }

    fn commands(&self, id: i64) -> Result<Vec<Command>> {
        let Some(keyed) = &self.keyed else {
            return Ok(vec![self.insert(id)?]);
        };
        if keyed.keys.is_empty() || keyed.actions.is_empty() {
            return Err(invalid());
        }
        let target = table(&self.schema, &self.target);
        let predicate = keyed
            .keys
            .iter()
            .map(|key| key.predicate())
            .collect::<Vec<_>>()
            .join(" AND ");
        let key_start = self.names.len();
        keyed
            .actions
            .iter()
            .map(|action| {
                let (sql, mut inputs) = match action {
                    Action::Insert => return self.insert(id),
                    Action::Delete => (
                        format!("DELETE FROM {target} WHERE {predicate}"),
                        Vec::new(),
                    ),
                    Action::Update(fields) => {
                        let setters = fields
                            .iter()
                            .map(|&index| {
                                self.names
                                    .get(index)
                                    .map(|name| format!("{} = ?", quote(name)))
                                    .ok_or_else(invalid)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        if setters.is_empty() {
                            return Err(invalid());
                        }
                        (
                            format!(
                                "UPDATE {target} SET {} WHERE {predicate}",
                                setters.join(", ")
                            ),
                            fields.clone(),
                        )
                    }
                };
                // New assignments can change the key. Only the separate, original
                // key projection is used for the predicate, in MySQL key order.
                inputs.extend(key_start..key_start + keyed.keys.len());
                Ok(Command {
                    sql,
                    inputs,
                    sink_id: None,
                    visibility: self.visibility(),
                })
            })
            .collect()
    }
}
impl Input {
    fn bind(
        &self,
        config: &Config,
        options: TypeOptions,
        field: &arrow_schema::Field,
    ) -> Result<Column> {
        let precision = |p| TemporalPrecision::new(p).map_err(|_| invalid());
        Ok(Column::new(match self {
            Self::Existing(facts) => {
                return Ok(Column::existing(
                    facts
                        .bind(options, &config.forced, config.zero_to_null)
                        .map_err(|_| invalid())?
                        .ok_or_else(unsupported)?,
                ));
            }
            Self::Plain => ValueKind::Scalar(field.data_type().clone()),
            Self::Text => ValueKind::String,
            Self::Json => ValueKind::Nominal(ValueLogicalType::Json),
            Self::Binary => ValueKind::Binary,
            Self::Time(p) => ValueKind::Temporal(TemporalType::Time(precision(*p)?)),
            Self::DateTime(p) => ValueKind::Temporal(TemporalType::Timestamp(precision(*p)?)),
            Self::Instant(p) => {
                ValueKind::Temporal(TemporalType::TimestampWithTimeZone(precision(*p)?))
            }
        }))
    }
}
#[async_trait::async_trait]
impl stack::ConnectorWriteExecution for Execution {
    fn catalog_handle(&self) -> &CatalogHandle {
        self.adapter.binding().catalog_handle()
    }
    async fn open_writer(
        &self,
        r: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>> {
        let recipe = self.adapter.writer_handle(r.prepared.handle())?;
        let options = TypeOptions {
            decimals: enum_value(DECIMALS, &recipe.decimals).ok_or_else(invalid)?,
            rounding: enum_value(ROUNDING, &recipe.rounding).ok_or_else(invalid)?,
            unsupported: enum_value(UNSUPPORTED, &recipe.unsupported).ok_or_else(invalid)?,
            scale: recipe.scale,
        };
        let key_count = recipe.keyed.as_ref().map_or(0, |k| k.keys.len());
        let keyed = recipe.keyed.is_some();
        if recipe.columns.len() != recipe.names.len()
            || recipe.columns.len() + key_count + usize::from(keyed)
                != r.expected_schema.fields().len()
        {
            return Err(invalid());
        }
        let mut columns = recipe
            .columns
            .iter()
            .zip(r.expected_schema.fields())
            .map(|(input, field)| input.bind(&self.config, options, field))
            .collect::<Result<Vec<_>>>()?;
        columns.extend((0..key_count).map(|_| Column::old_key()));
        let id = uuid::Uuid::now_v7().as_u64_pair().1 as i64;
        let mut commands = recipe.commands(id)?;
        for command in &mut commands {
            command.sql = self
                .config
                .annotate(&command.sql, r.context.statement_session())
                .map_err(|_| invalid())?;
        }
        let batch = Batch::open(
            &self.config,
            r.context.login_override(self.catalog_handle()),
            commands,
            recipe.batch_size,
            keyed,
            columns,
            r.resources,
        )
        .await?;
        Ok(Box::new(Writer {
            batch: Some(batch),
            fragment: Some(self.adapter.wrap_commit_fragment(id)),
        }))
    }
}
struct Writer {
    batch: Option<Batch>,
    fragment: Option<ConnectorCommitFragment>,
}
struct Finish(Vec<ConnectorCommitFragment>);
impl ConnectorPreparedWriterFinish for Finish {
    fn fragments(&self) -> &[ConnectorCommitFragment] {
        &self.0
    }
    fn seal(self: Box<Self>) -> Vec<ConnectorCommitFragment> {
        self.0
    }
}
#[async_trait::async_trait]
impl ConnectorBatchWriter for Writer {
    async fn append(&mut self, batch: arrow_array::RecordBatch) -> Result<()> {
        self.batch.as_mut().ok_or_else(invalid)?.append(batch).await
    }
    async fn prepare_finish(&mut self) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>> {
        self.batch.take().ok_or_else(invalid)?.finish().await?;
        Ok(Box::new(Finish(vec![
            self.fragment.take().ok_or_else(invalid)?,
        ])))
    }
    async fn abort(&mut self) -> Result<()> {
        self.fragment.take();
        if let Some(batch) = self.batch.take() {
            batch.abort().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
