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

use super::{Adapter, Recipe};
use novarocks_connector_api::{
    ConnectorWriteRecipeCompiler,
    connector::{
        ConnectorPayloadRetentionGuard, ConnectorWriteFragmentWireDecoder,
        ConnectorWriteFragmentWireEncoder, ConnectorWriteHandleWireDecoder,
        ConnectorWriteHandleWireEncoder,
        write_stack::{ConnectorCommitFragment, ConnectorWriterHandle},
    },
};
use novarocks_connector_types::{
    ConnectorCodecCategory as Category, ConnectorCodecError as Error, ConnectorCodecErrorKind,
    ConnectorEncodedPayload as Payload, ConnectorEnvelopeHeader, ConnectorFieldPath,
    ConnectorWriteBinding, ConnectorWriteRecipeDraft, PureConnectorCompileError as Failure,
};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
pub(super) struct Codec(pub(super) Adapter);
fn invalid() -> Error {
    Error::new(
        ConnectorFieldPath::root("mysql_write"),
        ConnectorCodecErrorKind::InvalidValue,
        "Invalid MySQL writer payload",
    )
}
fn domain(error: super::Error) -> Error {
    Error::from_domain(ConnectorFieldPath::root("mysql_write"), error)
}
impl Codec {
    fn header(&self, c: Category) -> ConnectorEnvelopeHeader {
        let b = self.0.binding();
        ConnectorEnvelopeHeader::new(b.connector_name().clone(), b.catalog_handle().clone(), c)
    }
}
fn decode(b: &ConnectorWriteBinding, p: &Payload) -> Result<Recipe, Error> {
    p.header().validate_expected::<Error>(
        b.connector_name(),
        b.catalog_handle(),
        Category::WriteHandle,
    )?;
    let r: Recipe = serde_json::from_slice(p.payload()).map_err(|_| invalid())?;
    if r.names.len() != r.columns.len()
        || r.names.is_empty()
        || r.batch_size == 0
        || !r.stage.starts_with("nr_stage_")
    {
        return Err(invalid());
    }
    Ok(r)
}
impl ConnectorWriteHandleWireEncoder for Codec {
    fn owner(&self) -> &str {
        self.0.binding().catalog_handle().catalog_name().as_str()
    }
    fn encode_writer_handle_payload(&self, h: &ConnectorWriterHandle) -> Result<Payload, Error> {
        let r = self.0.writer_handle(h).map_err(domain)?;
        Ok(Payload::new(
            self.header(Category::WriteHandle),
            serde_json::to_vec(r).map_err(|_| invalid())?.into(),
        ))
    }
}
impl ConnectorWriteHandleWireDecoder for Codec {
    fn owner(&self) -> &str {
        self.0.binding().catalog_handle().catalog_name().as_str()
    }
    fn decode_writer_handle_payload(&self, p: &Payload) -> Result<ConnectorWriterHandle, Error> {
        Ok(self.0.wrap_writer_handle(decode(self.0.binding(), p)?))
    }
}
impl ConnectorWriteFragmentWireEncoder for Codec {
    fn owner(&self) -> &str {
        self.0.binding().catalog_handle().catalog_name().as_str()
    }
    fn encode_commit_fragment_payload(
        &self,
        f: &ConnectorCommitFragment,
    ) -> Result<Payload, Error> {
        let id = self.0.commit_fragment(f).map_err(domain)?;
        Ok(Payload::new(
            self.header(Category::CommitFragment),
            novarocks_relational::write::encode_sink_id(*id)
                .to_vec()
                .into(),
        ))
    }
}
impl ConnectorWriteFragmentWireDecoder for Codec {
    fn owner(&self) -> &str {
        self.0.binding().catalog_handle().catalog_name().as_str()
    }
    fn decode_commit_fragment_payload(
        &self,
        p: &Payload,
        author: &ConnectorPayloadRetentionGuard,
    ) -> Result<ConnectorCommitFragment, Error> {
        let b = self.0.binding();
        p.header().validate_expected::<Error>(
            b.connector_name(),
            b.catalog_handle(),
            Category::CommitFragment,
        )?;
        let id = novarocks_relational::write::decode_sink_id(p.payload()).ok_or_else(invalid)?;
        Ok(self.0.wrap_measured_commit_fragment(
            id,
            8,
            author.reserve_owned_bytes(8).map_err(domain)?,
        ))
    }
}
pub struct WriteCompiler;
impl ConnectorWriteRecipeCompiler for WriteCompiler {
    type Error = Error;
    fn compile_private(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipeDraft, Failure<Error>> {
        control
            .checkpoint(CompilePhase::ConnectorValidation, 0)
            .map_err(Failure::Control)?;
        let recipe = decode(draft.binding(), draft.payload()).map_err(Failure::Connector)?;
        let width = recipe.names.len() + recipe.keyed.as_ref().map_or(0, |k| k.keys.len() + 1);
        if draft.input().fields_iter().count() != width
            || !draft
                .input()
                .fields_iter()
                .take(recipe.names.len())
                .map(|f| f.field().name().to_lowercase())
                .eq(recipe.names.iter().map(|s| s.to_lowercase()))
        {
            return Err(Failure::Connector(invalid()));
        }
        control
            .checkpoint(CompilePhase::ConnectorValidation, 1)
            .map_err(Failure::Control)?;
        Ok(draft.clone())
    }
}
