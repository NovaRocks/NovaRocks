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

//! Complete commands and row changes share a pinned target, not a file snapshot.
use super::{
    ConnectorRequestContext, ConnectorRowMutationPreparationOutcome,
    ConnectorRowMutationPreparationRequest, ConnectorTableMetadata,
};
use futures::future::BoxFuture;
use novarocks_connector_types::{ConnectorError, Domain};

pub enum CommandValue {
    Null,
    Integer(i64),
    Text(String),
    Binary(Vec<u8>),
    Boolean(bool),
    Decimal(String),
}

/// A conjunction over the complete TRUE set of a bound predicate.
pub struct CommandFilter(pub Vec<(String, Domain)>);

pub enum TableCommand {
    Truncate,
    Delete(CommandFilter),
    Update(Vec<(String, CommandValue)>, CommandFilter),
}

/// A refusal precedes all sends. An error never authorizes a second path.
pub enum CommandChoice {
    RowLevel,
    Counted(u64),
    NoCount,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyedChange {
    Insert,
    Delete,
    Update(Vec<usize>),
}

pub trait ConnectorKeyedDml: Send + Sync {
    fn command<'a>(
        &'a self,
        table: &'a ConnectorTableMetadata,
        command: TableCommand,
        context: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<CommandChoice, ConnectorError>>;

    fn prepare_keyed(
        &self,
        request: ConnectorRowMutationPreparationRequest,
        table: &ConnectorTableMetadata,
        changes: &[KeyedChange],
    ) -> Result<ConnectorRowMutationPreparationOutcome, ConnectorError>;
}
