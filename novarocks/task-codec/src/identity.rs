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

//! Task protocol identity codec.

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::task_execution::identity::{
    AdmissionEpochCapability, AdmissionTicketId, ParticipationRef, TaskIdentity, TaskOperationId,
};
use novarocks_execution_types::{StageId, TaskId};
use novarocks_proto::novarocks;

use novarocks_proto_codec::lifecycle::identity::{
    decode_query_execution_id, encode_query_execution_id,
};
use novarocks_proto_codec::{FieldPath, ProtocolError};

use crate::{invalid, missing};

/// Every process identity, operation identity, and opaque admission nonce on
/// this wire is exactly 16 bytes. Each typed decoder applies its own semantic
/// validation after this width check.
fn decode_identity_bytes(value: &[u8], path: FieldPath) -> Result<[u8; 16], ProtocolError> {
    value
        .try_into()
        .map_err(|_| invalid(path, "identity must be exactly 16 bytes"))
}

/// Decodes a coordinator process incarnation fence.
pub fn decode_coordinator_process_id(
    src: &novarocks::CoordinatorProcessId,
    path: FieldPath,
) -> Result<CoordinatorProcessId, ProtocolError> {
    let bytes = decode_identity_bytes(&src.value, path.clone().field("value"))?;
    CoordinatorProcessId::try_from_bytes(bytes)
        .map_err(|error| invalid(path.field("value"), error.to_string()))
}

pub fn encode_coordinator_process_id(
    value: CoordinatorProcessId,
) -> novarocks::CoordinatorProcessId {
    novarocks::CoordinatorProcessId {
        value: value.to_bytes().to_vec(),
    }
}

/// Decodes an operation identity.
pub fn decode_task_operation_id(
    src: &novarocks::TaskOperationId,
    path: FieldPath,
) -> Result<TaskOperationId, ProtocolError> {
    let bytes = decode_identity_bytes(&src.value, path.clone().field("value"))?;
    TaskOperationId::try_from_bytes(bytes)
        .map_err(|error| invalid(path.field("value"), error.to_string()))
}

pub fn encode_task_operation_id(value: TaskOperationId) -> novarocks::TaskOperationId {
    novarocks::TaskOperationId {
        value: value.to_bytes().to_vec(),
    }
}

/// Decodes an opaque worker admission ticket identity.
pub fn decode_admission_ticket_id(
    src: &novarocks::AdmissionTicketId,
    path: FieldPath,
) -> Result<AdmissionTicketId, ProtocolError> {
    let bytes = decode_identity_bytes(&src.value, path.clone().field("value"))?;
    AdmissionTicketId::try_from_bytes(bytes)
        .map_err(|error| invalid(path.field("value"), error.to_string()))
}

pub fn encode_admission_ticket_id(value: AdmissionTicketId) -> novarocks::AdmissionTicketId {
    novarocks::AdmissionTicketId {
        value: value.to_bytes().to_vec(),
    }
}

/// Decodes the opaque worker admission issuance epoch.
pub fn decode_admission_epoch_capability(
    src: &novarocks::AdmissionEpochCapability,
    path: FieldPath,
) -> Result<AdmissionEpochCapability, ProtocolError> {
    let bytes = decode_identity_bytes(&src.value, path.clone().field("value"))?;
    AdmissionEpochCapability::try_from_bytes(bytes)
        .map_err(|error| invalid(path.field("value"), error.to_string()))
}

pub fn encode_admission_epoch_capability(
    value: AdmissionEpochCapability,
) -> novarocks::AdmissionEpochCapability {
    novarocks::AdmissionEpochCapability {
        value: value.to_bytes().to_vec(),
    }
}

fn decode_worker_process_id(
    src: &novarocks::WorkerProcessId,
    path: FieldPath,
) -> Result<WorkerProcessId, ProtocolError> {
    let bytes = decode_identity_bytes(&src.value, path.clone().field("value"))?;
    WorkerProcessId::try_from_bytes(bytes)
        .map_err(|error| invalid(path.field("value"), error.to_string()))
}

fn encode_worker_process_id(value: WorkerProcessId) -> novarocks::WorkerProcessId {
    novarocks::WorkerProcessId {
        value: value.to_bytes().to_vec(),
    }
}

/// Decodes the indivisible wire identity of one task.
pub fn decode_task_identity(
    src: &novarocks::TaskIdentity,
    path: FieldPath,
) -> Result<TaskIdentity, ProtocolError> {
    let execution = src.query_execution_id.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("query_execution_id"),
            "task identity requires a query execution id",
        )
    })?;
    let execution = decode_query_execution_id(execution)?;
    let stage_id = StageId::new(src.stage_id)
        .map_err(|error| invalid(path.clone().field("stage_id"), error.to_string()))?;
    let task_id = TaskId::new(src.task_id)
        .map_err(|error| invalid(path.clone().field("task_id"), error.to_string()))?;
    let backend = src.worker_process_id.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("worker_process_id"),
            "task identity requires a backend process id",
        )
    })?;
    let backend = decode_worker_process_id(backend, path.field("worker_process_id"))?;
    Ok(TaskIdentity::new(execution, stage_id, task_id, backend))
}

pub fn encode_task_identity(value: TaskIdentity) -> novarocks::TaskIdentity {
    novarocks::TaskIdentity {
        query_execution_id: Some(encode_query_execution_id(value.query_execution_id())),
        stage_id: value.stage_id().get(),
        task_id: value.task_id().get(),
        worker_process_id: Some(encode_worker_process_id(value.worker_process_id())),
    }
}

/// Decodes an exact query context reference.
pub fn decode_participation_ref(
    src: &novarocks::ParticipationRef,
    path: FieldPath,
) -> Result<ParticipationRef, ProtocolError> {
    let execution = src.query_execution_id.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("query_execution_id"),
            "participation requires a query execution id",
        )
    })?;
    let execution = decode_query_execution_id(execution)?;
    let coordinator = src.coordinator_process_id.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("coordinator_process_id"),
            "participation requires a coordinator process id",
        )
    })?;
    let coordinator =
        decode_coordinator_process_id(coordinator, path.clone().field("coordinator_process_id"))?;
    let backend = src.worker_process_id.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("worker_process_id"),
            "participation requires a backend process id",
        )
    })?;
    let backend = decode_worker_process_id(backend, path.field("worker_process_id"))?;
    Ok(ParticipationRef::new(execution, coordinator, backend))
}

pub fn encode_participation_ref(value: ParticipationRef) -> novarocks::ParticipationRef {
    novarocks::ParticipationRef {
        query_execution_id: Some(encode_query_execution_id(value.query_execution_id())),
        coordinator_process_id: Some(encode_coordinator_process_id(
            value.coordinator_process_id(),
        )),
        worker_process_id: Some(encode_worker_process_id(value.worker_process_id())),
    }
}
