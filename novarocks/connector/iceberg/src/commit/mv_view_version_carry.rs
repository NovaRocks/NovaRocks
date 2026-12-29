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

use crate::commit::model::OperationIntent;
use crate::commit::slot_change::{
    carry_records_and_closure, document_error, result_publication_carrier,
};
use crate::commit::staging::{PreparedChange, Preparer, StagedView};
use crate::document_storage::{observation, refresh_state};
use crate::iceberg::spec::Operation;
use crate::iceberg::{Error, ErrorKind, NamespaceIdent, Result, TableUpdate};
use novarocks_connector_api::connector::{
    ConnectorMvVersionCarry, ConnectorMvViewVersionChange, ConnectorProcessLocalPayload,
    DocumentIdentity,
};
use novarocks_connector_types::{ConnectorCommittedVersion, ConnectorStorageTableIdentifier};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId, LocalConnectorBindingKey,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) const VERSION_CARRY_WITNESS: &str = "novarocks.mv.view-version-carry.v1";

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ViewVersionConfirmation {
    view_uuid: [u8; 16],
    storage_table: ConnectorStorageTableIdentifier,
    template_version_id: i32,
    committed_version_id: i32,
    operation: ConnectorMutationOperationId,
}

impl ViewVersionConfirmation {
    pub(crate) fn capture(
        owner: LocalConnectorBindingKey,
        view_uuid: [u8; 16],
        storage_table: ConnectorStorageTableIdentifier,
        template_version_id: i32,
        committed_version_id: i32,
        operation: ConnectorMutationOperationId,
    ) -> ConnectorMvViewVersionChange {
        let proof = Self {
            view_uuid,
            storage_table: storage_table.clone(),
            template_version_id,
            committed_version_id,
            operation,
        };
        ConnectorMvViewVersionChange::new(
            view_uuid,
            storage_table,
            template_version_id,
            committed_version_id,
            operation,
            ConnectorProcessLocalPayload::new(owner, Arc::new(proof)),
        )
    }

    pub(crate) fn check(
        change: &ConnectorMvViewVersionChange,
        owner: &LocalConnectorBindingKey,
    ) -> std::result::Result<(), ConnectorError> {
        change.confirmation().validate_owner(owner)?;
        let expected = change
            .confirmation()
            .value::<Self>(owner.catalog_name.as_str())?;
        if change.view_uuid != expected.view_uuid
            || change.storage_table != expected.storage_table
            || change.template_version_id != expected.template_version_id
            || change.committed_version_id != expected.committed_version_id
            || change.view_operation_id != expected.operation
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg MV carry differs from its confirmed view version",
            ));
        }
        Ok(())
    }
}

pub(crate) struct VersionCarryPreparer {
    pub(crate) expected_metadata: ConnectorCommittedVersion,
    pub(crate) carry: ConnectorMvVersionCarry,
}

#[async_trait::async_trait]
impl Preparer for VersionCarryPreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> Result<PreparedChange> {
        let metadata = view.metadata();
        let active = || view.artifacts().check_active();
        active()?;
        let conflict = |message| Error::new(ErrorKind::CatalogCommitConflicts, message);
        let parent = metadata
            .current_snapshot()
            .ok_or_else(|| conflict("MV view version carry has no original parent"))?;
        let expected_location =
            observation::metadata_location(&self.expected_metadata).map_err(document_error)?;
        let actual =
            observation::committed_version_from_metadata(metadata, Some(&expected_location))
                .map_err(document_error)?;
        if actual != self.expected_metadata {
            return Err(conflict("MV view version carry's original parent changed"));
        }
        let storage = &self.carry.view.storage_table;
        let namespace =
            NamespaceIdent::from_vec(storage.namespace.iter().map(ToString::to_string).collect())
                .map_err(|error| {
                Error::new(
                    ErrorKind::DataInvalid,
                    "Invalid storage namespace for MV version carry",
                )
                .with_source(error)
            })?;
        if intent.target().ident.namespace() != &namespace
            || intent.target().ident.name() != storage.name.as_ref()
        {
            return Err(conflict(
                "MV view version carry targets another storage table",
            ));
        }
        let carrier = result_publication_carrier(metadata, active)?
            .ok_or_else(|| conflict("MV view version carry has no applicable publication"))?;
        if carrier.snapshot != self.carry.publication_snapshot
            || carrier.publication != self.carry.publication
            || refresh_state::decode(carrier.standard).map_err(document_error)?
                != self.carry.refresh_state
        {
            return Err(conflict(
                "MV view version carry's publication or template version changed",
            ));
        }
        let updated =
            refresh_state::replace_version(carrier.standard, self.carry.view.committed_version_id)
                .map_err(document_error)?;
        let mut carried = carry_records_and_closure(metadata, active)?;
        use crate::document_storage::keyed::{keys, record};
        carried.summary.insert(
            keys::record_key(&carrier.publication.owner, &carrier.publication.name),
            record::encode_record(&carrier.publication).map_err(document_error)?,
        );
        carried
            .summary
            .insert(refresh_state::SUMMARY_KEY.into(), updated.clone());
        let snapshot_id = view.stage_snapshot_id()?;
        let mut witness = Sha256::new();
        witness.update(b"novarocks.iceberg.mv.view-version-carry.v1\0");
        witness.update(view.artifacts().attempt_token().operation().to_bytes());
        witness.update(self.carry.view.view_operation_id.to_bytes());
        witness.update(self.carry.view.view_uuid);
        witness.update(metadata.uuid().as_bytes());
        witness.update(parent.snapshot_id().to_be_bytes());
        witness.update(snapshot_id.to_be_bytes());
        witness.update(updated.as_bytes());
        carried.summary.insert(
            VERSION_CARRY_WITNESS.into(),
            DocumentIdentity::from_bytes(witness.finalize().into()).to_hex(),
        );
        let manifests =
            crate::manifest::load_manifest_list(parent, view.artifacts().file_io(), metadata)
                .await?
                .entries()
                .to_vec();
        active()?;
        let mut change = crate::commit::overwrite::prepare_snapshot_change(
            view,
            intent,
            snapshot_id,
            Operation::Append,
            manifests,
            carried.summary,
            false,
        )
        .await?;
        if !carried.properties.is_empty() {
            change.updates.push(TableUpdate::SetProperties {
                updates: carried.properties,
            });
        }
        Ok(change)
    }
}
