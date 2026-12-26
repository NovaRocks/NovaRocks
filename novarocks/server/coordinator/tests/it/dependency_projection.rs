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

//! Exercise codec callbacks with original result receipts and typed refusals.
use novarocks_query::cancellation::deadlines::{StatementContext, StatementService};
use novarocks_query::statement_error::StatementError;
use novarocks_query_results::ResultPayloadBytes;

mod binding;
mod constant;
mod types;

fn owner() -> StatementService {
    StatementService::test_ready(Default::default())
}

fn stock(
    held: &mut Option<ResultPayloadBytes>,
    service: &StatementService,
    statement: &StatementContext,
    bytes: usize,
) -> Result<(), StatementError> {
    if !statement.place().belongs_to(&service.admission) {
        return Err(StatementError::Conflict);
    }
    let bytes = u64::try_from(bytes).unwrap();
    let receipt = held.get_or_insert(statement.results().preparation().track_payload_bytes(0)?);
    receipt.try_grow(bytes.saturating_sub(receipt.bytes()))?;
    Ok(())
}
