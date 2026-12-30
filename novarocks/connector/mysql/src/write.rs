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

//! FE owns destination admission, confirmed imports and publication. Workers bind the selected actions.
mod codec;
mod command;
mod control;
mod ctas;
mod execution;
mod keyed;
mod stage;
use crate::{
    Dialect, MySql,
    columns::ColumnFacts,
    config::Config,
    metadata::{Catalog, remote},
};
pub use codec::WriteCompiler;
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{write_stack as stack, *};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, ConnectorError as Error, ConnectorErrorKind as Kind,
    ConnectorMutationOperationId, ConnectorName, ConnectorTableHandle, ConnectorTableIdentity,
    ConnectorWriteBinding, ConnectorWriteFieldBinding, ConnectorWriteFieldToken,
    ConnectorWriteInputShape, DdlPropertyDeclaration, DdlPropertyValue, LakePublicationDisposition,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey, WriteTargetOrdinal,
};
use novarocks_scalar_types::{TemporalType, ValueKind, ValueLogicalType};
use serde::{Deserialize, Serialize};
use stack::{TypedConnectorWriteRuntime, WriteRuntimeAdapter};
use stage::Stage;
pub(crate) use stage::create as execute_ddl;
use std::sync::{Arc, Mutex};

type Result<T> = std::result::Result<T, Error>;
fn invalid() -> Error {
    Error::new(Kind::InvalidRequest, "Invalid MySQL write binding")
}
fn unsupported() -> Error {
    Error::new(Kind::Unsupported, "Unsupported MySQL write operation")
}
fn quote(s: &str) -> String {
    MySql::quote(s)
}
fn table(schema: &str, name: &str) -> String {
    format!("{}.{}", quote(schema), quote(name))
}

struct Runtime(ConnectorWriteBinding);
type Adapter = WriteRuntimeAdapter<Runtime>;
fn adapter(handle: &CatalogHandle) -> Adapter {
    WriteRuntimeAdapter::new(Arc::new(Runtime(ConnectorWriteBinding::new(
        handle.clone(),
        ConnectorName::parse(crate::CONNECTOR_NAME).expect("static connector"),
    ))))
}
impl TypedConnectorWriteRuntime for Runtime {
    type CommitSession = Session;
    type WriterHandle = Recipe;
    type CommitFragment = i64;
    fn binding(&self) -> &ConnectorWriteBinding {
        &self.0
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
enum Input {
    Existing(Box<ColumnFacts>),
    Plain,
    Json,
    Text,
    Binary,
    Time(u8),
    DateTime(u8),
    Instant(u8),
}
impl Input {
    fn new(kind: &ValueKind) -> Result<Self> {
        Ok(match kind {
            ValueKind::Scalar(_) => Self::Plain,
            ValueKind::Nominal(ValueLogicalType::Json) => Self::Json,
            ValueKind::String | ValueKind::BoundedCharacter(_) => Self::Text,
            ValueKind::Binary => Self::Binary,
            ValueKind::Temporal(TemporalType::Time(p)) => Self::Time(p.digits()),
            ValueKind::Temporal(TemporalType::Timestamp(p)) => Self::DateTime(p.digits()),
            ValueKind::Temporal(TemporalType::TimestampWithTimeZone(p)) => {
                Self::Instant(p.digits())
            }
            _ => return Err(unsupported()),
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recipe {
    target: String,
    mode: Destination,
    transactional: bool,
    keyed: Option<Keyed>,
    schema: String,
    stage: String,
    id: String,
    names: Vec<String>,
    columns: Vec<Input>,
    batch_size: usize,
    decimals: String,
    scale: u8,
    rounding: String,
    unsupported: String,
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Destination {
    Staged,
    Direct,
    Rename,
    NoInsert,
}

#[derive(Clone, Serialize, Deserialize)]
struct Keyed {
    keys: Vec<crate::discovery::PrimaryKey>,
    actions: Vec<Action>,
}

#[derive(Clone, Serialize, Deserialize)]
enum Action {
    Insert,
    Delete,
    Update(Vec<usize>),
}

impl std::fmt::Debug for Recipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlWriter")
            .field("columns", &self.columns.len())
            .finish_non_exhaustive()
    }
}
struct Session {
    mode: Destination,
    keyed: Option<ConnectorRowMutationPreparationIdentity>,
    stage: Stage,
    ctas: bool,
    receipts: Mutex<Receipts>,
    staged: std::sync::atomic::AtomicBool,
}
impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MySqlWriteSession")
    }
}
#[derive(Default)]
struct Receipts {
    query: Option<stack::ConnectorWriteQueryIdentity>,
    fragments: Vec<stack::ConnectorCommitFragment>,
    confirmed: bool,
}
#[derive(Clone)]
pub(crate) struct Control {
    active: Arc<Mutex<std::collections::HashSet<ConnectorMutationOperationId>>>,
    adapter: Adapter,
    catalog: Arc<Catalog>,
    ddl: Arc<crate::ddl::Mutation>,
    descriptor: CatalogConnectorBinding,
}
impl Control {
    pub(crate) fn new(
        handle: &CatalogHandle,
        catalog: Arc<Catalog>,
        ddl: Arc<crate::ddl::Mutation>,
    ) -> Arc<Self> {
        let adapter = adapter(handle);
        Arc::new(Self {
            active: Default::default(),
            descriptor: adapter.binding().catalog_binding(),
            adapter,
            catalog,
            ddl,
        })
    }
    pub(crate) fn binding(self: &Arc<Self>) -> ConnectorControlWriteBinding {
        let codec = Arc::new(codec::Codec(self.adapter.clone()));
        ConnectorControlWriteBinding::new(self.clone(), self.clone(), codec.clone(), codec)
    }
}
pub(crate) fn execution(
    handle: &CatalogHandle,
    config: Arc<Config>,
) -> ConnectorExecutionWriteBinding {
    let adapter = adapter(handle);
    let codec = Arc::new(codec::Codec(adapter.clone()));
    ConnectorExecutionWriteBinding::new(
        Arc::new(execution::Execution { adapter, config }),
        codec.clone(),
        codec,
    )
}
