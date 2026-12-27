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

use crate::*;
use arrow_schema::{DataType, Field, Schema};
use novarocks_scalar_types::ValueLogicalType;
use uuid::Uuid;

/// A nonempty group snapshot makes lost identity visible in request fixtures.
pub fn statement_operation_identity() -> OperationIdentity {
    OperationIdentity::Statement(
        ConnectorIdentity::new("test-user", vec!["test-group".into()]).unwrap(),
    )
}

pub fn source() -> ConnectorReadStaticFacts<ScanColumnId> {
    ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![]).unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )
    .unwrap()
}
pub fn public() -> ConnectorReadPublicFacts {
    ConnectorReadPublicFacts::try_new(
        source(),
        None,
        Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        vec![ValueLogicalType::Physical],
    )
    .unwrap()
}

/// Generates a fresh identity for one test control runtime.
pub fn connector_control_runtime_id() -> ConnectorControlRuntimeId {
    ConnectorControlRuntimeId::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh identity for one test connector binding.
pub fn local_connector_binding_epoch() -> LocalConnectorBindingEpoch {
    LocalConnectorBindingEpoch::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh identity for one test credential acquisition owner.
pub fn credential_acquisition_owner_id() -> CredentialAcquisitionOwnerId {
    CredentialAcquisitionOwnerId::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh identity for one test seed grant.
pub fn vended_s3_seed_grant_id() -> VendedS3SeedGrantId {
    VendedS3SeedGrantId::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh identity for one test write operation.
pub fn connector_write_operation_id() -> ConnectorWriteOperationId {
    ConnectorWriteOperationId::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh identity for one test mutation operation.
pub fn connector_mutation_operation_id() -> ConnectorMutationOperationId {
    ConnectorMutationOperationId::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh identity for one test cleanup operation.
pub fn connector_cleanup_operation_id() -> ConnectorCleanupOperationId {
    ConnectorCleanupOperationId::from_bytes(Uuid::now_v7().into_bytes())
}

/// Generates a fresh UUIDv7 through the publication identity validator.
pub fn lake_publication_id() -> LakePublicationId {
    LakePublicationId::try_from_uuid(Uuid::now_v7())
        .expect("a freshly generated UUIDv7 is a valid lake publication ID")
}
