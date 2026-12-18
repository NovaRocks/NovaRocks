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

//! The existing Apply reply grammar's allocation bounds, before prost.

use super::{ResourcePreflightError, ScanResult, Value, checked_increment, finish, for_fields};
use crate::domain::{MAX_DOMAIN_UPDATES, MAX_OPEN_EDGES};
use crate::lifecycle::terminal::QUERY_TERMINAL_PROFILE_SECTION_MAX_ENTRIES;

/// Reuses the production batch, domain and terminal-profile
/// limits. Malformed protobuf is still interpreted only by prost. Repeated
/// singular messages share counters because prost merges their repeated fields.
pub fn check_operation_reply(
    raw: &[u8],
    expected_receipts: usize,
    response_max_encoded_bytes: usize,
) -> Result<(), ResourcePreflightError> {
    if raw.len() > response_max_encoded_bytes {
        return Err(ResourcePreflightError(
            "operation reply exceeds RPC decoded-message limit",
        ));
    }
    let mut receipts = 0;
    let mut header = None;
    finish(for_fields(raw, |field, value| {
        if let Value::Bytes(receipt) = value {
            let mut item = AckCounts::default();
            let ack = match field {
                1 => {
                    checked_increment(
                        &mut receipts,
                        expected_receipts,
                        "operation reply exceeds batch item bound",
                    )?;
                    &mut item
                }
                2 => {
                    // Repeated encodings merge into the same header acknowledgement.
                    if header.is_none() {
                        checked_increment(
                            &mut receipts,
                            expected_receipts,
                            "operation reply exceeds batch item bound",
                        )?;
                    }
                    header.get_or_insert_with(AckCounts::default)
                }
                _ => return Ok(()),
            };
            for_fields(receipt, |field, value| {
                if let (2, Value::Bytes(verdict)) = (field, value) {
                    ack.verdict(verdict)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }))
}

#[derive(Default)]
struct AckCounts {
    create_domains: usize,
    create_nodes: usize,
    cancel_nodes: usize,
    update_domains: usize,
    node_execution_domains: usize,
}
impl AckCounts {
    fn verdict(&mut self, raw: &[u8]) -> ScanResult {
        for_fields(raw, |field, value| {
            let Value::Bytes(ack) = value else {
                return Ok(());
            };
            match field {
                5 => {
                    task_ack(ack, &mut self.create_domains)?;
                    for_fields(ack, |field, value| {
                        if let (3, Value::Bytes(status)) = (field, value) {
                            status_progress(status, &mut self.create_nodes)?;
                        }
                        Ok(())
                    })
                }
                9 => status_progress(ack, &mut self.cancel_nodes),
                6 => task_ack(ack, &mut self.update_domains),
                7 => for_fields(ack, |field, value| {
                    if let (4, Value::Bytes(_)) = (field, value) {
                        // The actual typed context decoder uses the same 256
                        // bound as task domains; its older IDL comment says 16.
                        checked_increment(
                            &mut self.node_execution_domains,
                            MAX_DOMAIN_UPDATES,
                            "node execution acknowledgement exceeds domain bound",
                        )?;
                    }
                    Ok(())
                }),
                _ => Ok(()),
            }
        })
    }
}
pub fn check_final_node_execution_reply(
    raw: &[u8],
    limit: usize,
) -> Result<(), ResourcePreflightError> {
    if raw.len() > limit {
        return Err(ResourcePreflightError(
            "final node execution reply exceeds RPC decoded-message limit",
        ));
    }
    let mut sections = [0; 4];
    finish(for_fields(raw, |field, value| {
        if let (2, Value::Bytes(raw)) = (field, value) {
            for_fields(raw, |field, value| {
                if let (1, Value::Bytes(profile)) = (field, value) {
                    for_fields(profile, |field, value| {
                        if (2..=5).contains(&field) && matches!(value, Value::Bytes(_)) {
                            checked_increment(
                                &mut sections[(field - 2) as usize],
                                QUERY_TERMINAL_PROFILE_SECTION_MAX_ENTRIES,
                                "terminal profile exceeds section bound",
                            )?;
                        }
                        Ok(())
                    })?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }))
}
fn status_progress(raw: &[u8], nodes: &mut usize) -> ScanResult {
    for_fields(raw, |field, value| {
        if let (12, Value::Bytes(_)) = (field, value) {
            checked_increment(
                nodes,
                novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES,
                "split progress exceeds fragment node bound",
            )?;
        }
        Ok(())
    })
}

fn task_ack(raw: &[u8], domains: &mut usize) -> ScanResult {
    for_fields(raw, |field, value| {
        if let (2, Value::Bytes(domain)) = (field, value) {
            checked_increment(
                domains,
                MAX_DOMAIN_UPDATES,
                "task acknowledgement exceeds domain bound",
            )?;
            let mut edges = 0;
            for_fields(domain, |field, value| {
                let (3, Value::Bytes(open)) = (field, value) else {
                    return Ok(());
                };
                for_fields(open, |field, value| {
                    if field == 1 {
                        match value {
                            Value::Varint(_) => checked_increment(
                                &mut edges,
                                MAX_OPEN_EDGES,
                                "edge acknowledgement exceeds edge bound",
                            )?,
                            Value::Bytes(packed) => {
                                let mut cursor = super::Cursor::new(packed);
                                while !cursor.is_empty() {
                                    cursor.varint()?;
                                    checked_increment(
                                        &mut edges,
                                        MAX_OPEN_EDGES,
                                        "edge acknowledgement exceeds edge bound",
                                    )?;
                                }
                            }
                            _ => {}
                        }
                    }
                    Ok(())
                })
            })?;
            Ok(())
        } else {
            Ok(())
        }
    })
}
