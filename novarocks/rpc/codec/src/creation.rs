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

//! Exact operation pricing for one shared fragment package and one deployment.
pub mod size;
use novarocks_execution_types::task_execution::operation::{
    MaxWait, OperationEnvelope, OperationKind,
};
use prost::encoding::{encoded_len_varint, key_len};

/// The exact encoded size of one create operation built from frozen
/// carriers, computed from their lengths without touching either.
///
/// The envelope contains a fixed-width operation id and a variable-width wait.
pub fn create_task_operation_encoded_len(
    envelope: OperationEnvelope,
    fragment_package_len: usize,
    deployment_len: usize,
) -> usize {
    create_operation_len(envelope.max_wait(), fragment_package_len, deployment_len)
}

/// Exact quote for a Create whose operation identity will be issued by Core.
pub fn default_create_task_operation_encoded_len(
    fragment_package_len: usize,
    deployment_len: usize,
) -> usize {
    create_operation_len(
        MaxWait::default_for(OperationKind::CreateTask),
        fragment_package_len,
        deployment_len,
    )
}

fn create_operation_len(
    max_wait: MaxWait,
    fragment_package_len: usize,
    deployment_len: usize,
) -> usize {
    let id = bytes_field_len(1, std::mem::size_of::<[u8; 16]>());
    let envelope = message_field_len(1, id) + size::uint(2, max_wait.get().as_millis() as u64);
    let create = bytes_field_len(6, fragment_package_len) + bytes_field_len(7, deployment_len);
    message_field_len(1, envelope) + message_field_len(2, create)
}

fn bytes_field_len(tag: u32, len: usize) -> usize {
    // A proto3 singular bytes field is omitted when empty.
    if len == 0 {
        0
    } else {
        key_len(tag) + encoded_len_varint(len as u64) + len
    }
}

fn message_field_len(tag: u32, len: usize) -> usize {
    key_len(tag) + encoded_len_varint(len as u64) + len
}
