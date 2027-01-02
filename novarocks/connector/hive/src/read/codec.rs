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

//! The wire payload contains only selected fields and statement-local facts.
use super::{Key, Runtime, Split, Table, pages::ParquetExecution};
use novarocks_connector_api::{
    ConnectorReadProgramCompiler,
    connector::{
        ConnectorReadWireDecoder, ConnectorReadWireEncoder,
        read_stack::{adapter::ReadRuntimeAdapter, *},
    },
};
use novarocks_connector_types::{
    ConnectorCodecCategory as Category, ConnectorCodecError as Error,
    ConnectorCodecErrorKind as Kind, ConnectorEncodedPayload as Payload, ConnectorEnvelopeHeader,
    ConnectorFieldPath, ConnectorReadBinding, ConnectorReadDistribution, ConnectorReadRelationKind,
    ConnectorReadRelationPayload, ConnectorReadRelationRecipeDraft, ConnectorReadSplitCategory,
    ConnectorReadSplitPayload, FrozenConnectorRead, PureConnectorCompileError,
};
use novarocks_scalar_types::{CompilePhase, PureCompileControl, ValueTypeStorageLifetime};
use serde::{Serialize, de::DeserializeOwned};

pub(crate) struct Codec(pub(crate) ReadRuntimeAdapter<Runtime>);
fn invalid() -> Error {
    Error::new(
        ConnectorFieldPath::root("hive_read"),
        Kind::InvalidValue,
        "Invalid Hive read payload",
    )
}
fn domain(error: novarocks_connector_types::ConnectorError) -> Error {
    Error::from_domain(ConnectorFieldPath::root("hive_read"), error)
}
impl Codec {
    fn encode<T: Serialize>(&self, category: Category, value: &T) -> Result<Payload, Error> {
        let b = self.0.binding();
        let header = ConnectorEnvelopeHeader::new(
            b.connector_name().clone(),
            b.catalog_handle().clone(),
            category,
        );
        Ok(Payload::new(
            header,
            serde_json::to_vec(value).map_err(|_| invalid())?.into(),
        ))
    }
}
fn decode<T: DeserializeOwned>(
    b: &ConnectorReadBinding,
    payload: &Payload,
    category: Category,
    control: &dyn PureCompileControl,
) -> Result<T, Error> {
    payload.header().validate_expected::<Error>(
        b.connector_name(),
        b.catalog_handle(),
        category,
    )?;
    control
        .checkpoint(CompilePhase::ConnectorValidation, 0)
        .map_err(interrupted)?;
    let value = serde_json::from_slice(payload.payload()).map_err(|_| invalid())?;
    control
        .checkpoint(CompilePhase::ConnectorValidation, 1)
        .map_err(interrupted)?;
    Ok(value)
}
fn interrupted(e: novarocks_scalar_types::CompileControlError) -> Error {
    Error::new(
        ConnectorFieldPath::root("hive_read"),
        Kind::CompileControl(e),
        "Hive read compilation stopped",
    )
}
fn verify_kind(kind: ConnectorReadRelationKind) -> Result<(), Error> {
    if kind != ConnectorReadRelationKind::Table {
        return Err(invalid());
    }
    Ok(())
}
fn relation(
    b: &ConnectorReadBinding,
    r: &ConnectorReadRelationPayload,
    control: &dyn PureCompileControl,
) -> Result<(Table, ParquetExecution), Error> {
    if b.connector_name().as_str() != crate::CONNECTOR_NAME {
        return Err(invalid());
    }
    decode::<()>(b, r.view(), Category::ReadView, control)?;
    let (t, execution): (Table, ParquetExecution) =
        decode(b, r.table(), Category::ReadTable, control)?;
    execution.validate().map_err(domain)?;
    verify_kind(r.kind())?;
    Ok((t, execution))
}
impl ConnectorReadWireEncoder for Codec {
    fn owner(&self) -> &str {
        self.0.binding().catalog_handle().catalog_name().as_str()
    }
    fn encode_relation_payload(
        &self,
        r: &ConnectorReadRelation,
    ) -> Result<ConnectorReadRelationPayload, Error> {
        let table = self.0.table(r.table()).map_err(domain)?;
        let execution = self
            .0
            .read_execution(r)
            .map_err(domain)?
            .ok_or_else(invalid)?;
        verify_kind(r.kind())?;
        Ok(ConnectorReadRelationPayload::new(
            r.kind(),
            self.encode(Category::ReadTable, &(table, execution))?,
            self.encode_transaction_payload(r.transaction())?,
        ))
    }
    fn encode_column_payload(&self, c: &ConnectorReadColumnHandle) -> Result<Payload, Error> {
        self.encode(Category::ReadColumn, self.0.column(c).map_err(domain)?)
    }
    fn encode_transaction_payload(
        &self,
        t: &ConnectorReadTransactionHandle,
    ) -> Result<Payload, Error> {
        self.encode(Category::ReadView, self.0.transaction(t).map_err(domain)?)
    }
    fn encode_split_payload(
        &self,
        s: &ConnectorReadSplit,
    ) -> Result<ConnectorReadSplitPayload, Error> {
        Ok(ConnectorReadSplitPayload::new(
            ConnectorReadSplitCategory::Data,
            self.encode(Category::ReadSplit, self.0.split(s).map_err(domain)?)?,
        ))
    }
}
impl ConnectorReadWireDecoder for Codec {
    fn owner(&self) -> &str {
        self.0.binding().catalog_handle().catalog_name().as_str()
    }
    fn decode_relation_payload(
        &self,
        r: &ConnectorReadRelationPayload,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelation, Error> {
        let (t, execution) = relation(self.0.binding(), r, control)?;
        let decoded =
            ConnectorReadRelation::new(r.kind(), self.0.wrap_table(t), self.0.wrap_transaction(()));
        self.0
            .bind_read_execution(decoded, execution)
            .map_err(domain)
    }
    fn decode_column_payload(
        &self,
        c: &Payload,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadColumnHandle, Error> {
        Ok(self
            .0
            .wrap_column(decode(self.0.binding(), c, Category::ReadColumn, control)?))
    }
    fn decode_transaction_payload(
        &self,
        t: &Payload,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadTransactionHandle, Error> {
        decode::<()>(self.0.binding(), t, Category::ReadView, control)?;
        Ok(self.0.wrap_transaction(()))
    }
    fn decode_split_payload(
        &self,
        s: &ConnectorReadSplitPayload,
        facts: &ConnectorReadSplitFacts,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadSplit, Error> {
        if s.category() != ConnectorReadSplitCategory::Data {
            return Err(invalid());
        }
        let split = decode::<Split>(
            self.0.binding(),
            s.connector_payload(),
            Category::ReadSplit,
            control,
        )?;
        let valid = match &split {
            Split::File(file) => {
                file.length != 0
                    && file
                        .start
                        .checked_add(file.length)
                        .is_some_and(|end| end <= file.size)
            }
            Split::Metadata(batch) => batch.valid(),
        };
        if !valid {
            return Err(invalid());
        }
        let wrapped = self.0.wrap_split(split);
        if wrapped.facts() != facts {
            return Err(invalid());
        }
        Ok(wrapped)
    }
}

pub struct ReadCompiler;
type Failure = PureConnectorCompileError<Error>;
fn lift(error: Error) -> Failure {
    match error.compile_control_error() {
        Some(e) => Failure::Control(e.clone()),
        None => Failure::Connector(error),
    }
}
impl ConnectorReadProgramCompiler for ReadCompiler {
    type Error = Error;
    fn compile_private(
        &self,
        frozen: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, Failure> {
        let draft = frozen.scan().recipe();
        let b = draft.binding();
        let (table, _) = relation(b, draft.relation(), control).map_err(lift)?;
        let keys = table.keys();
        if keys.len() != draft.columns().len() {
            return Err(lift(invalid()));
        }
        for (key, payload) in keys.iter().zip(draft.columns()) {
            if &decode::<Key>(b, payload, Category::ReadColumn, control).map_err(lift)? != key {
                return Err(lift(invalid()));
            }
        }
        let expected = table.facts().map_err(domain).map_err(lift)?;
        let public = frozen.public_facts();
        let facts = public.source();
        if public.metadata_kind().is_some()
            || facts.input_version() != expected.input_version()
            || facts.selection_digest() != expected.selection_digest()
            || facts.artifact_coverage() != expected.artifact_coverage()
            || facts.coverage_evidence() != expected.coverage_evidence()
            || !facts.properties().ordering().is_empty()
            || !matches!(
                facts.properties().distribution(),
                ConnectorReadDistribution::Unconstrained
            )
        {
            return Err(lift(invalid()));
        }
        let mut request = |_| Ok(());
        let mut work = |_: usize| control.checkpoint(CompilePhase::ConnectorValidation, 1);
        let mut creation = ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
        let schema = table.schema(&mut creation).map_err(|error| match error {
            PureConnectorCompileError::Control(e) => Failure::Control(e),
            PureConnectorCompileError::Connector(e) => Failure::Connector(domain(e)),
        })?;
        if public.execution_schema() != schema.execution_schema()
            || public.source_schema_facts() != schema.source_schema_facts()
        {
            return Err(lift(invalid()));
        }
        control.checkpoint(CompilePhase::ConnectorValidation, 1)?;
        Ok(draft.clone())
    }
}
