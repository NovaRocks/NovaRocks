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

//! Each backend writer owns one connection. A row uses the same prepared
//! statement throughout, so the parameter count is independent of batch size.
#[cfg(test)]
mod tests;
mod value;

use crate::{SessionOffset, Value, config::Config, connection::PreparedWrite, metadata::remote};
use arrow_array::RecordBatch;
use novarocks_connector_api::connector::ConnectorExecutionResources;
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
pub(crate) use value::Column;
use value::RowWork;

pub(crate) struct Batch {
    session: Option<PreparedWrite>,
    offset: SessionOffset,
    columns: Vec<Column>,
    sink_id: i64,
    window: BatchWindow,
    resources: Option<ConnectorExecutionResources>,
}

use novarocks_relational::write::BatchWindow;
fn closed() -> Error {
    Error::new(Kind::InvalidRequest, "MySQL batch writer is closed")
}

impl Batch {
    pub(crate) async fn open(
        config: &Config,
        sql: &str,
        batch_size: usize,
        sink_id: i64,
        columns: Vec<Column>,
        resources: Option<ConnectorExecutionResources>,
    ) -> Result<Self, Error> {
        let endpoint = config
            .endpoint()
            .map_err(|_| Error::new(Kind::InvalidRequest, "Invalid MySQL connection settings"))?;
        let connection = if config.timeout.is_zero() {
            endpoint.write().await
        } else {
            tokio::time::timeout(config.timeout, endpoint.write())
                .await
                .map_err(|_| Error::new(Kind::DeadlineExceeded, "MySQL connection timed out"))?
        }
        .map_err(remote)?;
        let session = connection
            .prepare_batch(sql, columns.len() + 1)
            .await
            .map_err(remote)?;
        Ok(Self {
            session: Some(session),
            offset: endpoint.offset,
            columns,
            sink_id,
            window: BatchWindow::new(std::num::NonZeroUsize::new(batch_size).ok_or_else(closed)?),
            resources,
        })
    }

    pub(crate) async fn append(&mut self, batch: RecordBatch) -> Result<(), Error> {
        // Only return the connection after a successful page. An error or
        // cancelled future must never let a subsequent finish commit its tail.
        let mut session = self.session.take().ok_or_else(closed)?;
        if batch.num_columns() != self.columns.len() {
            return Err(Error::new(
                Kind::InvalidRequest,
                "Wrong MySQL writer column count",
            ));
        }
        for row in 0..batch.num_rows() {
            let mut work = RowWork::new(self.resources.as_ref());
            let params = parameters(
                &self.columns,
                &batch,
                row,
                self.offset,
                self.sink_id,
                &mut work,
            )?;
            session.append(params).await.map_err(remote)?;
            if self.window.appended() {
                Self::commit(self.resources.as_ref(), &mut session).await?;
            }
        }
        self.session = Some(session);
        Ok(())
    }

    async fn commit(
        resources: Option<&ConnectorExecutionResources>,
        session: &mut PreparedWrite,
    ) -> Result<(), Error> {
        if let Some(resources) = resources {
            resources.checkpoint()?;
        }
        session.commit().await.map_err(remote)
    }

    pub(crate) async fn finish(&mut self) -> Result<(), Error> {
        let mut session = self.session.take().ok_or_else(closed)?;
        if self.window.pending() != 0 {
            Self::commit(self.resources.as_ref(), &mut session).await?;
        }
        session.close().await;
        Ok(())
    }
}

fn parameters(
    columns: &[Column],
    batch: &RecordBatch,
    row: usize,
    offset: SessionOffset,
    sink_id: i64,
    work: &mut RowWork<'_>,
) -> Result<Vec<Value>, Error> {
    work.start(columns.len() + 1)?;
    let mut params = Vec::with_capacity(columns.len() + 1);
    for (column, array) in columns.iter().zip(batch.columns()) {
        params.push(column.parameter(array.as_ref(), row, offset, work)?);
    }
    params.push(Value::Int(sink_id));
    Ok(params)
}
