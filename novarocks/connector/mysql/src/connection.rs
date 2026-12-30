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

use std::{fmt, ops::ControlFlow, sync::Arc};

use mysql_async::{Conn, OptsBuilder, SslOpts, Statement, prelude::Queryable};
use mysql_common::named_params::ParsedNamedParams;
use novarocks_secret::SecretValue;

use crate::{Column, Row, SessionOffset, Value};

#[derive(Clone)]
pub enum Tls {
    Disabled,
    Required,
    VerifyCa { ca_pem: Vec<u8> },
    VerifyIdentity { ca_pem: Vec<u8> },
}

/// Connection settings and credentials stay local to the initiating role.
/// Connections are never returned to a pool or shared between catalog generations.
#[derive(Clone)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: SecretValue,
    pub tls: Tls,
    pub offset: SessionOffset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Connect,
    Configure,
    Prepare,
    Read,
    Execute,
}

/// Do not include driver text: it can echo remote statements and credentials.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    Rejected {
        stage: Stage,
        code: u16,
        state: String,
    },
    NotExecuted(Stage),
    CertificateRejected,
    Interrupted,
    OutcomeUnknown,
    UnsupportedVersion,
    ChangedText,
    ParameterCount,
    UnexpectedResult,
    UnexpectedCommandResult,
    PreparedResultSet,
    InvalidTime,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MySQL operation failed: {self:?}")
    }
}

impl std::error::Error for Failure {}

fn classify(stage: Stage) -> impl FnOnce(mysql_async::Error) -> Failure {
    move |error| match error {
        mysql_async::Error::Server(err) => Failure::Rejected {
            stage,
            code: err.code,
            state: err.state,
        },
        mysql_async::Error::Io(mysql_async::IoError::Io(err))
            if stage == Stage::Connect
                && matches!(
                    err.get_ref()
                        .and_then(|inner| inner.downcast_ref::<rustls::Error>()),
                    Some(rustls::Error::InvalidCertificate(_))
                ) =>
        {
            Failure::CertificateRejected
        }
        _ => match stage {
            Stage::Execute => Failure::OutcomeUnknown,
            Stage::Read => Failure::Interrupted,
            _ => Failure::NotExecuted(stage),
        },
    }
}

impl Endpoint {
    async fn open(&self, access: &'static str) -> Result<Operation, Failure> {
        let ssl = match &self.tls {
            Tls::Disabled => None,
            Tls::Required => Some(
                SslOpts::default()
                    .with_danger_accept_invalid_certs(true)
                    .with_danger_skip_domain_validation(true),
            ),
            Tls::VerifyIdentity { ca_pem } | Tls::VerifyCa { ca_pem } => Some(
                SslOpts::default()
                    .with_danger_skip_domain_validation(matches!(self.tls, Tls::VerifyCa { .. }))
                    .with_disable_built_in_roots(true)
                    .with_root_certs(vec![ca_pem.clone().into()]),
            ),
        };
        let opts = OptsBuilder::default()
            .ip_or_hostname(&self.host)
            .tcp_port(self.port)
            .prefer_socket(false)
            .user(Some(&self.user))
            .pass(Some(self.password.expose_secret()))
            .ssl_opts(ssl)
            .client_found_rows(true)
            .stmt_cache_size(0);
        let mut conn = Conn::new(opts).await.map_err(classify(Stage::Connect))?;
        if !matches!(conn.server_version().0, 8 | 9) {
            return Err(Failure::UnsupportedVersion);
        }
        conn.query_drop(self.offset.sql())
            .await
            .map_err(classify(Stage::Configure))?;
        conn.query_drop(access)
            .await
            .map_err(classify(Stage::Configure))?;
        Ok(Operation {
            conn: Some(conn),
            may_have_rows: false,
        })
    }

    pub async fn read(&self) -> Result<Read, Failure> {
        self.open("SET SESSION TRANSACTION READ ONLY")
            .await
            .map(Read)
    }

    pub async fn write(&self) -> Result<Write, Failure> {
        self.open("SET SESSION TRANSACTION READ WRITE")
            .await
            .map(Write)
    }
}

struct Operation {
    conn: Option<Conn>,
    may_have_rows: bool,
}

fn check_text(sql: &str) -> Result<(), Failure> {
    let parsed = ParsedNamedParams::parse(sql.as_bytes()).map_err(|_| Failure::ChangedText)?;
    if parsed.query() != sql.as_bytes() {
        return Err(Failure::ChangedText);
    }
    Ok(())
}

impl Operation {
    async fn describe(mut self, sql: &str) -> Result<Arc<[Column]>, Failure> {
        let statement = self.prepare(sql, 0).await?;
        let columns = statement.columns();
        self.finish(statement).await;
        Ok(columns)
    }

    fn conn(&mut self) -> &mut Conn {
        self.conn
            .as_mut()
            .expect("only finish takes the connection")
    }

    async fn prepare(&mut self, sql: &str, count: usize) -> Result<Statement, Failure> {
        check_text(sql)?;
        let statement = self
            .conn()
            .prep(sql)
            .await
            .map_err(classify(Stage::Prepare))?;
        if usize::from(statement.num_params()) != count {
            return Err(Failure::ParameterCount);
        }
        Ok(statement)
    }

    /// A final OK or EOF is authoritative even if the subsequent QUIT fails.
    async fn finish(mut self, statement: Statement) {
        if let Some(mut conn) = self.conn.take() {
            let _ = conn.close(statement).await;
            let _ = conn.disconnect().await;
        }
    }
}

// Design: ADR-0453 (docs/adr/ADR-0453-compose-relations-inside-sql-connectors.md)
impl Drop for Operation {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else { return };
        // mysql_async 0.37.1 schedules a drain on Handle::try_current() even
        // without a pool. Drop the socket outside Tokio on interrupted reads.
        // The scoped thread owns only destruction and cannot outlive this call.
        if self.may_have_rows
            && !conn.is_disconnected()
            && tokio::runtime::Handle::try_current().is_ok()
        {
            std::thread::scope(|scope| {
                scope.spawn(move || drop(conn));
            });
        }
    }
}

pub struct Read(Operation);
pub struct Write(Operation);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadEnd {
    Eof,
    Stopped,
}

// MySQL may prepare a UNION text expression as MEDIUM_BLOB but execute
// it as BLOB. Width is in column_length. BLOB_FLAG and decimals are not
// part of the byte-string value; preserve the actual metadata on the row.
fn same_output(prepared: &Column, actual: &Column) -> bool {
    use crate::ColumnType::*;
    // COUNT(*) can lose BINARY_FLAG at execution. Integer decoding uses
    // signedness, never a string comparison mode.
    if prepared.column_type() == MYSQL_TYPE_LONGLONG && actual.column_type() == MYSQL_TYPE_LONGLONG
    {
        let integer = |c: &Column| {
            c.clone()
                .with_flags(c.flags() - crate::ColumnFlags::BINARY_FLAG)
        };
        return integer(prepared) == integer(actual);
    }
    let blob = |column: &Column| {
        matches!(
            column.column_type(),
            MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB
        )
    };
    if !blob(prepared) || !blob(actual) {
        return prepared == actual;
    }
    let flags = |c: &Column| c.flags() - crate::ColumnFlags::BLOB_FLAG;
    prepared.name_ref() == actual.name_ref()
        && prepared.column_length() == actual.column_length()
        && prepared.character_set() == actual.character_set()
        && flags(prepared) == flags(actual)
}

impl Read {
    pub(crate) async fn describe_in_place(&mut self, sql: &str) -> Result<Arc<[Column]>, Failure> {
        let statement = self.0.prepare(sql, 0).await?;
        let columns = statement.columns();
        self.0
            .conn()
            .close(statement)
            .await
            .map_err(classify(Stage::Prepare))?;
        Ok(columns)
    }
    pub fn connection_id(&mut self) -> u32 {
        self.0.conn().id()
    }

    pub async fn describe(self, sql: &str) -> Result<Arc<[Column]>, Failure> {
        self.0.describe(sql).await
    }

    /// The caller controls backpressure and cancellation by polling this future.
    /// A row carries the actual execution metadata, including aliases and flags.
    pub async fn stream<F: Future<Output = ControlFlow<()>>>(
        self,
        sql: &str,
        params: Vec<Value>,
        mut consume: impl FnMut(Row) -> F,
    ) -> Result<ReadEnd, Failure> {
        use futures::StreamExt;
        let rows = self.rows(sql, params, |_| Ok(()));
        futures::pin_mut!(rows);
        while let Some(row) = rows.next().await {
            if consume(row?).await.is_break() {
                return Ok(ReadEnd::Stopped);
            }
        }
        Ok(ReadEnd::Eof)
    }

    /// Validate the execution header before fetching, even for an empty result.
    /// Dropping this stream also drops the unfinished operation.
    pub(crate) fn rows(
        mut self,
        sql: &str,
        params: Vec<Value>,
        check: impl FnOnce(&[Column]) -> Result<(), Failure>,
    ) -> impl futures::Stream<Item = Result<Row, Failure>> {
        async_stream::try_stream! {
        let statement = self.0.prepare(sql, params.len()).await?;
        if statement.num_columns() == 0 {
            Err(Failure::UnexpectedResult)?;
        }
        let expected = statement.columns();
        self.0.may_have_rows = true;
        {
            let mut result = self
                .0
                .conn()
                .exec_iter(&statement, params)
                .await
                .map_err(classify(Stage::Read))?;
            if result.columns_ref().len() != expected.len()
                || !expected
                    .iter()
                    .zip(result.columns_ref())
                    .all(|(p, a)| same_output(p, a))
            {
                Err(Failure::UnexpectedResult)?;
            }
            check(result.columns_ref())?;
            while let Some(row) = result.next().await.map_err(classify(Stage::Read))? {
                yield row;
            }
            if !result.is_empty() {
                Err(Failure::UnexpectedResult)?;
            }
        }
        self.0.finish(statement).await;
        }
    }
}

impl Write {
    pub async fn describe(self, sql: &str) -> Result<Arc<[Column]>, Failure> {
        self.0.describe(sql).await
    }

    /// Only COM_STMT_PREPARE/EXECUTE sees untrusted statement text. MySQL
    /// rejects a second command before executing either one.
    pub async fn command(self, sql: &str, params: Vec<Value>) -> Result<u64, Failure> {
        self.observed_command(sql, params, None).await
    }
    pub(crate) async fn observed_command(
        self,
        sql: &str,
        params: Vec<Value>,
        progress: Option<&novarocks_connector_api::connector::ConnectorPublication>,
    ) -> Result<u64, Failure> {
        self.send_command(sql, params, None, progress).await
    }
    pub(crate) async fn send_command(
        mut self,
        sql: &str,
        params: Vec<Value>,
        sent: Option<&std::sync::atomic::AtomicBool>,
        progress: Option<&novarocks_connector_api::connector::ConnectorPublication>,
    ) -> Result<u64, Failure> {
        let statement = self.0.prepare(sql, params.len()).await?;
        if statement.num_columns() != 0 {
            return Err(Failure::PreparedResultSet);
        }
        if progress.is_some_and(|p| p.authorize().is_err()) {
            return Err(Failure::NotExecuted(Stage::Execute));
        }
        if let Some(sent) = sent {
            sent.store(true, std::sync::atomic::Ordering::Release);
        }
        let count = self.execute(&statement, params).await?;
        if let Some(progress) = progress {
            progress.observe(
                Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted),
                false,
                true,
            )
        }
        // The server has already committed. Closing this one-use socket can
        // never change an acknowledged command into an unknown outcome.
        if sent.is_some() {
            let _ = futures::FutureExt::now_or_never(self.0.finish(statement));
        } else {
            self.0.finish(statement).await;
        }
        Ok(count)
    }

    async fn execute(&mut self, statement: &Statement, params: Vec<Value>) -> Result<u64, Failure> {
        self.0.may_have_rows = true;
        let result = self
            .0
            .conn()
            .exec_iter(statement, params)
            .await
            .map_err(classify(Stage::Execute))?;
        if !result.columns_ref().is_empty() || !result.is_empty() {
            return Err(Failure::UnexpectedCommandResult);
        }
        Ok(result.affected_rows())
    }

    pub(crate) async fn prepare_batch(
        mut self,
        commands: &[(&str, usize)],
    ) -> Result<PreparedWrite, Failure> {
        let mut statements = Vec::with_capacity(commands.len());
        for &(sql, width) in commands {
            let statement = self.0.prepare(sql, width).await?;
            if statement.num_columns() != 0 {
                return Err(Failure::PreparedResultSet);
            }
            statements.push(statement);
        }
        self.0
            .conn()
            .query_drop("SET SESSION autocommit = 0")
            .await
            .map_err(classify(Stage::Configure))?;
        Ok(PreparedWrite {
            write: self,
            statements,
            can_rollback: true,
        })
    }
}

/// One unpooled writer session. Each action has its own parameter order.
pub(crate) struct PreparedWrite {
    write: Write,
    statements: Vec<Statement>,
    can_rollback: bool,
}

impl PreparedWrite {
    pub(crate) async fn append(
        &mut self,
        action: usize,
        params: Vec<Value>,
    ) -> Result<u64, Failure> {
        let statement = self.statements.get(action).ok_or(Failure::ParameterCount)?;
        let result = self.write.execute(statement, params).await;
        self.can_rollback = matches!(result, Ok(_) | Err(Failure::Rejected { .. }));
        result
    }

    pub(crate) async fn commit(&mut self) -> Result<(), Failure> {
        // A subsequent successful ROLLBACK cannot settle a lost COMMIT.
        self.can_rollback = false;
        self.write
            .0
            .conn()
            .query_drop("COMMIT")
            .await
            .map_err(classify(Stage::Execute))?;
        self.can_rollback = true;
        Ok(())
    }

    pub(crate) async fn rollback(&mut self) -> Result<(), Failure> {
        if !self.can_rollback {
            return Err(Failure::OutcomeUnknown);
        }
        self.write
            .0
            .conn()
            .query_drop("ROLLBACK")
            .await
            .map_err(classify(Stage::Execute))
    }

    pub(crate) async fn close(mut self) {
        if let Some(mut conn) = self.write.0.conn.take() {
            for statement in self.statements {
                let _ = conn.close(statement).await;
            }
            let _ = conn.disconnect().await;
        }
    }
}

#[cfg(test)]
mod tests;
