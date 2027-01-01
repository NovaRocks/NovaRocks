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
use crate::{
    domain::{PaimonColumn as Key, PaimonReadView as Table},
    read::Runtime,
    wire::read::PaimonReadWireCodec as Private,
};
use novarocks_connector_api::connector::{
    ConnectorDecodeContext, ConnectorPrivateDecoder, ConnectorPrivateEncoder,
};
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
use novarocks_connector_types::{ConnectorDecodeLedger, ConnectorDecodeLimits};
use novarocks_scalar_types::{CompilePhase, PureCompileControl, ValueTypeStorageLifetime};

pub(crate) struct Codec(pub(crate) ReadRuntimeAdapter<Runtime>);
fn invalid() -> Error {
    Error::new(
        ConnectorFieldPath::root("paimon_read"),
        Kind::InvalidValue,
        "Invalid Paimon read payload",
    )
}
fn domain(error: novarocks_connector_types::ConnectorError) -> Error {
    Error::from_domain(ConnectorFieldPath::root("paimon_read"), error)
}
fn payload(b: &ConnectorReadBinding, category: Category, body: bytes::Bytes) -> Payload {
    Payload::new(
        ConnectorEnvelopeHeader::new(
            b.connector_name().clone(),
            b.catalog_handle().clone(),
            category,
        ),
        body,
    )
}
fn decode<T>(
    b: &ConnectorReadBinding,
    p: &Payload,
    category: Category,
    control: &dyn PureCompileControl,
    f: impl FnOnce(&[u8], &mut ConnectorDecodeContext<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    p.header()
        .validate_expected::<Error>(b.connector_name(), b.catalog_handle(), category)?;
    let n = p.payload().len().max(1);
    let element = size_of::<paimon::spec::DataFileMeta>().max(size_of::<paimon::spec::DataField>());
    let retained = n
        .checked_mul(element)
        .and_then(|n| n.checked_add(size_of::<crate::recipe::Recipe>()))
        .ok_or_else(invalid)?;
    let mut ledger = ConnectorDecodeLedger::new(ConnectorDecodeLimits::try_new(
        n,
        retained,
        n,
        n,
        novarocks_connector_types::MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH,
    )?);
    let mut ctx = ConnectorDecodeContext::try_new_for_compile(p.header(), &mut ledger, control)?;
    let result = f(p.payload(), &mut ctx);
    ctx.flush_compile_control()?;
    result
}
fn decode_column(
    b: &ConnectorReadBinding,
    p: &Payload,
    c: &dyn PureCompileControl,
) -> Result<Key, Error> {
    decode(b, p, Category::ReadColumn, c, |raw, ctx| {
        Private.decode_private(raw, ctx)
    })
}
fn decode_view(
    b: &ConnectorReadBinding,
    p: &Payload,
    c: &dyn PureCompileControl,
) -> Result<(), Error> {
    decode(b, p, Category::ReadView, c, |raw, ctx| {
        ctx.observe_compile_step()?;
        if raw == b"PAI2" {
            Ok(())
        } else {
            Err(invalid())
        }
    })
}
fn relation(
    b: &ConnectorReadBinding,
    r: &ConnectorReadRelationPayload,
    control: &dyn PureCompileControl,
) -> Result<Table, Error> {
    if b.connector_name().as_str() != crate::CONNECTOR_NAME {
        return Err(invalid());
    }
    if r.kind() != ConnectorReadRelationKind::Table {
        return Err(invalid());
    }
    decode_view(b, r.view(), control)?;
    let t: Table = decode(b, r.table(), Category::ReadTable, control, |raw, ctx| {
        Private.decode_private(raw, ctx)
    })?;
    t.columns().map_err(domain)?;
    Ok(t)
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
        if r.kind() != ConnectorReadRelationKind::Table {
            return Err(invalid());
        }
        Ok(ConnectorReadRelationPayload::new(
            r.kind(),
            payload(
                self.0.binding(),
                Category::ReadTable,
                Private.encode_private(table)?,
            ),
            self.encode_transaction_payload(r.transaction())?,
        ))
    }
    fn encode_column_payload(&self, c: &ConnectorReadColumnHandle) -> Result<Payload, Error> {
        Ok(payload(
            self.0.binding(),
            Category::ReadColumn,
            Private.encode_private(self.0.column(c).map_err(domain)?)?,
        ))
    }
    fn encode_transaction_payload(
        &self,
        t: &ConnectorReadTransactionHandle,
    ) -> Result<Payload, Error> {
        self.0.transaction(t).map_err(domain)?;
        Ok(payload(
            self.0.binding(),
            Category::ReadView,
            bytes::Bytes::from_static(b"PAI2"),
        ))
    }
    fn encode_split_payload(
        &self,
        s: &ConnectorReadSplit,
    ) -> Result<ConnectorReadSplitPayload, Error> {
        Ok(ConnectorReadSplitPayload::new(
            ConnectorReadSplitCategory::Data,
            payload(
                self.0.binding(),
                Category::ReadSplit,
                Private.encode_private(self.0.split(s).map_err(domain)?)?,
            ),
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
        let t = relation(self.0.binding(), r, control)?;
        Ok(ConnectorReadRelation::new(
            r.kind(),
            self.0.wrap_table(t),
            self.0.wrap_transaction(()),
        ))
    }
    fn decode_column_payload(
        &self,
        c: &Payload,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadColumnHandle, Error> {
        Ok(self
            .0
            .wrap_column(decode_column(self.0.binding(), c, control)?))
    }
    fn decode_transaction_payload(
        &self,
        t: &Payload,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadTransactionHandle, Error> {
        decode_view(self.0.binding(), t, control)?;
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
        Ok(self.0.wrap_split(decode(
            self.0.binding(),
            s.connector_payload(),
            Category::ReadSplit,
            control,
            |raw, ctx| Private.decode_split_private(raw, facts, ctx),
        )?))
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
        let table = relation(b, draft.relation(), control).map_err(lift)?;
        let keys = table.keys().map_err(domain).map_err(lift)?;
        if keys.len() != draft.columns().len() {
            return Err(lift(invalid()));
        }
        for (key, payload) in keys.iter().zip(draft.columns()) {
            if &decode_column(b, payload, control).map_err(lift)? != key {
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
