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

//! A writer owns one connection with a prepared statement per action.
//! Only a confirmed import or a direct destination batch publishes rows.
#[cfg(test)]
mod tests;
mod value;

use crate::{SessionOffset, Value, config::Config, connection::PreparedWrite, metadata::remote};
use arrow_array::{Array, Int64Array, RecordBatch};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources,
    write_stack::{ConnectorPendingWrite, ConnectorWriteEffects},
};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use novarocks_relational::write::BatchWindow;
use std::num::NonZeroUsize;
pub(crate) use value::Column;
use value::RowWork;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Visibility {
    Private,
    Transactional,
    Immediate,
}

pub(crate) struct Command {
    pub sql: String,
    pub inputs: Vec<usize>,
    pub sink_id: Option<i64>,
    pub visibility: Visibility,
}

impl Command {
    fn width(&self) -> usize {
        self.inputs.len() + usize::from(self.sink_id.is_some())
    }

    fn parameters(
        &self,
        columns: &[Column],
        batch: &RecordBatch,
        row: usize,
        offset: SessionOffset,
        work: &mut RowWork<'_>,
    ) -> Result<Vec<Value>, Error> {
        work.start(self.width())?;
        let mut params = Vec::with_capacity(self.width());
        for &index in &self.inputs {
            let column = columns.get(index).ok_or_else(invalid)?;
            params.push(column.parameter(batch.column(index).as_ref(), row, offset, work)?);
        }
        if let Some(id) = self.sink_id {
            params.push(Value::Int(id));
        }
        Ok(params)
    }
}

/// Each direct execution is observable before awaiting its response. Only
/// transaction-backed rows stay pending up to COMMIT. An interrupted future
/// leaves its outstanding range with the Task, independently of this writer.
#[derive(Default)]
struct Transaction {
    pending: Option<ConnectorPendingWrite>,
    affected: u64,
}
impl Transaction {
    fn sending(
        &mut self,
        visibility: Visibility,
        effects: Option<&ConnectorWriteEffects>,
    ) -> Result<Option<ConnectorPendingWrite>, Error> {
        if visibility == Visibility::Private {
            return Ok(None);
        }
        let effects = effects.ok_or_else(|| {
            Error::new(
                Kind::InvalidRequest,
                "Direct MySQL writes require a Task effect recorder",
            )
        })?;
        if visibility == Visibility::Immediate {
            return Ok(Some(effects.begin(1)));
        }
        if let Some(pending) = &mut self.pending {
            pending.extend(1);
        } else {
            self.pending = Some(effects.begin(1));
        }
        Ok(None)
    }

    fn executed(&mut self, immediate: Option<ConnectorPendingWrite>, affected: u64) {
        if let Some(row) = immediate {
            row.committed(affected);
        } else if self.pending.is_some() {
            self.affected = self.affected.saturating_add(affected);
        }
    }

    fn committed(&mut self) {
        if let Some(batch) = self.pending.take() {
            batch.committed(std::mem::take(&mut self.affected));
        }
    }

    fn rolled_back(&mut self) {
        if let Some(batch) = self.pending.take() {
            batch.rolled_back();
        }
        self.affected = 0;
    }
}

pub(crate) struct Batch {
    session: Option<PreparedWrite>,
    offset: SessionOffset,
    columns: Vec<Column>,
    commands: Vec<Command>,
    keyed: bool,
    active: Option<usize>,
    size: NonZeroUsize,
    window: BatchWindow,
    transaction: Transaction,
    resources: Option<ConnectorExecutionResources>,
}

fn invalid() -> Error {
    Error::new(Kind::InvalidRequest, "Invalid MySQL writer input")
}

fn action_index(actions: Option<&Int64Array>, row: usize) -> Result<usize, Error> {
    let Some(actions) = actions else { return Ok(0) };
    if actions.is_null(row) {
        return Err(invalid());
    }
    usize::try_from(actions.value(row))
        .ok()
        .and_then(|n| n.checked_sub(1))
        .ok_or_else(invalid)
}

impl Batch {
    pub(crate) async fn open(
        config: &Config,
        login: Option<&novarocks_connector_types::LoginOverride>,
        commands: Vec<Command>,
        batch_size: usize,
        keyed: bool,
        columns: Vec<Column>,
        resources: Option<ConnectorExecutionResources>,
    ) -> Result<Self, Error> {
        let size = NonZeroUsize::new(batch_size).ok_or_else(invalid)?;
        let endpoint = config
            .endpoint_for(login)
            .map_err(|_| Error::new(Kind::InvalidRequest, "Invalid MySQL connection settings"))?;
        let connection = if config.timeout.is_zero() {
            endpoint.write().await
        } else {
            tokio::time::timeout(config.timeout, endpoint.write())
                .await
                .map_err(|_| Error::new(Kind::DeadlineExceeded, "MySQL connection timed out"))?
        }
        .map_err(remote)?;
        let statements = commands
            .iter()
            .map(|command| (command.sql.as_str(), command.width()))
            .collect::<Vec<_>>();
        let session = connection
            .prepare_batch(&statements)
            .await
            .map_err(remote)?;
        Ok(Self {
            session: Some(session),
            offset: endpoint.offset,
            columns,
            commands,
            keyed,
            active: None,
            size,
            window: BatchWindow::new(size),
            transaction: Transaction::default(),
            resources,
        })
    }

    pub(crate) async fn append(&mut self, batch: RecordBatch) -> Result<(), Error> {
        // Only return the connection after a successful page. An error or
        // cancelled future must never let a subsequent finish commit its tail.
        let mut session = self.session.take().ok_or_else(invalid)?;
        if let Err(error) = self.append_page(&mut session, &batch).await {
            let _ = self.rollback(&mut session).await;
            return Err(error);
        }
        self.session = Some(session);
        Ok(())
    }

    async fn append_page(
        &mut self,
        session: &mut PreparedWrite,
        batch: &RecordBatch,
    ) -> Result<(), Error> {
        if batch.num_columns() != self.columns.len() + usize::from(self.keyed) {
            return Err(invalid());
        }
        let actions = if self.keyed {
            Some(
                batch
                    .column(self.columns.len())
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(invalid)?,
            )
        } else {
            None
        };
        for row in 0..batch.num_rows() {
            let index = action_index(actions, row)?;
            if index >= self.commands.len() {
                return Err(invalid());
            }
            if self.active.is_some_and(|current| current != index) {
                self.commit(session).await?;
            }
            let command = &self.commands[index];
            let mut work = RowWork::new(self.resources.as_ref());
            let params = command.parameters(&self.columns, batch, row, self.offset, &mut work)?;
            let immediate = self.transaction.sending(
                command.visibility,
                self.resources
                    .as_ref()
                    .and_then(ConnectorExecutionResources::write_effects),
            )?;
            self.active = Some(index);
            let affected = session.append(index, params).await.map_err(remote)?;
            self.transaction.executed(immediate, affected);
            drop(work);
            if self.window.appended() {
                self.commit(session).await?;
            }
        }
        Ok(())
    }

    async fn commit(&mut self, session: &mut PreparedWrite) -> Result<(), Error> {
        if let Some(resources) = &self.resources {
            resources.checkpoint()?;
        }
        session.commit().await.map_err(remote)?;
        self.transaction.committed();
        self.active = None;
        self.window = BatchWindow::new(self.size);
        Ok(())
    }

    async fn rollback(&mut self, session: &mut PreparedWrite) -> Result<(), Error> {
        if self.active.is_some() {
            session.rollback().await.map_err(remote)?;
            self.transaction.rolled_back();
            self.active = None;
        }
        Ok(())
    }

    pub(crate) async fn abort(mut self) -> Result<(), Error> {
        if let Some(mut session) = self.session.take() {
            self.rollback(&mut session).await?;
        }
        Ok(())
    }

    pub(crate) async fn finish(mut self) -> Result<(), Error> {
        let mut session = self.session.take().ok_or_else(invalid)?;
        if self.window.pending() != 0
            && let Err(error) = self.commit(&mut session).await
        {
            let _ = self.rollback(&mut session).await;
            return Err(error);
        }
        session.close().await;
        Ok(())
    }
}
