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

//! Pure exchange identity, sequence and normal-close projection.

use crate::{FieldPath, ProtocolError};
use novarocks_execution_types::exchange_flow::ExchangeStreamIdentity;
use novarocks_execution_types::{ExchangeSource, FragmentNodeId};
use novarocks_proto::novarocks as wire;

use crate::identity::{decode_task_identity, encode_task_identity};
use crate::{invalid, missing};

pub fn decode_stream(
    value: &wire::ExchangeStreamIdentity,
    path: FieldPath,
) -> Result<ExchangeStreamIdentity, ProtocolError> {
    let source = decode_task_identity(
        value.source_task.as_ref().ok_or_else(|| {
            missing(
                path.field("source_task"),
                "exchange source Task is required",
            )
        })?,
        path.field("source_task"),
    )?;
    let destination = decode_task_identity(
        value.destination_task.as_ref().ok_or_else(|| {
            missing(
                path.field("destination_task"),
                "exchange destination Task is required",
            )
        })?,
        path.field("destination_task"),
    )?;
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(source, value.sender_ordinal),
        destination,
        FragmentNodeId::new(value.destination_node_id),
    )
    .map_err(|error| invalid(path, error.to_string()))
}

pub fn encode_stream(value: ExchangeStreamIdentity) -> wire::ExchangeStreamIdentity {
    wire::ExchangeStreamIdentity {
        source_task: Some(encode_task_identity(value.source().task())),
        sender_ordinal: value.source().sender_ordinal(),
        destination_task: Some(encode_task_identity(value.destination())),
        destination_node_id: value.destination_node().get(),
    }
}
