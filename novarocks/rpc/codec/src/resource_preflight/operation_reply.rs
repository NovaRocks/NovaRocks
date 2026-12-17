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
    finish(for_fields(raw, |field, value| {
        if let (1, Value::Bytes(receipt)) = (field, value) {
            checked_increment(
                &mut receipts,
                expected_receipts,
                "operation reply exceeds batch item bound",
            )?;
            let mut ack = AckCounts::default();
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
    participation_domains: usize,
    profile_sections: [usize; 4],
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
                            &mut self.participation_domains,
                            MAX_DOMAIN_UPDATES,
                            "participation acknowledgement exceeds domain bound",
                        )?;
                    }
                    Ok(())
                }),
                8 => for_fields(ack, |field, value| {
                    if let (5, Value::Bytes(telemetry)) = (field, value) {
                        self.telemetry(telemetry)?;
                    }
                    Ok(())
                }),
                _ => Ok(()),
            }
        })
    }
    fn telemetry(&mut self, raw: &[u8]) -> ScanResult {
        for_fields(raw, |field, value| {
            if let (1, Value::Bytes(profile)) = (field, value) {
                for_fields(profile, |field, value| {
                    if (2..=5).contains(&field) && matches!(value, Value::Bytes(_)) {
                        checked_increment(
                            &mut self.profile_sections[(field - 2) as usize],
                            QUERY_TERMINAL_PROFILE_SECTION_MAX_ENTRIES,
                            "terminal profile exceeds section bound",
                        )?;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })
    }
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
                            Value::Varint => checked_increment(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TransportBudget;
    use novarocks_proto::novarocks as wire;
    use prost::Message;

    #[test]
    fn split_receipt_keeps_all_nodes_in_one_domain() {
        use crate::FieldPath;
        use novarocks_execution_types::task_execution::operation::TaskDomainReceipt;

        let domain = wire::TaskDomainReceipt {
            receipt: Some(wire::task_domain_receipt::Receipt::SplitAssignment(
                wire::TaskSplitAssignmentReceipt {
                    nodes: (0..1_025)
                        .map(|plan_node_id| wire::TaskSplitPlanNodeReceipt {
                            plan_node_id,
                            accepted_through_sequence: 1,
                            ..Default::default()
                        })
                        .collect(),
                },
            )),
            progression: wire::AcceptedDomainProgression::Apply as i32,
        };
        let reply = wire::ApplyTaskOperationsResponse {
            receipts: vec![wire::TaskOperationReceipt {
                result: Some(wire::task_operation_receipt::Result::Verdict(
                    wire::TaskOperationVerdict {
                        ack: Some(wire::task_operation_verdict::Ack::UpdateTask(
                            wire::UpdateTaskAck {
                                accepted_domains: vec![domain.clone()],
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }],
        };
        check_operation_reply(
            &reply.encode_to_vec(),
            1,
            TransportBudget::DEFAULT
                .message_limits()
                .ordinary_response_max_bytes,
        )
        .unwrap();
        let bound = reply.encoded_len() - 1;
        assert!(check_operation_reply(&reply.encode_to_vec(), 1, bound).is_err());

        let decoded =
            crate::operation::decode_task_domain_receipt(&domain, FieldPath::root("domain"))
                .unwrap();
        assert!(
            matches!(decoded, TaskDomainReceipt::SplitAssignment { nodes, .. } if nodes.len() == 1_025)
        );
    }

    #[test]
    fn repeated_singular_ack_messages_share_the_original_domain_bound() {
        // Two occurrences of the same oneof message are merged by prost.
        // Each is below the bound; the actual decoded union exceeds it.
        let ack = wire::UpdateTaskAck {
            accepted_domains: vec![wire::TaskDomainReceipt::default(); MAX_DOMAIN_UPDATES / 2 + 1],
            ..Default::default()
        }
        .encode_to_vec();
        fn message(field: u8, payload: &[u8]) -> Vec<u8> {
            let mut out = vec![field << 3 | 2];
            let mut length = payload.len();
            while length >= 128 {
                out.push((length as u8) | 128);
                length >>= 7;
            }
            out.push(length as u8);
            out.extend_from_slice(payload);
            out
        }
        let mut verdict = message(6, &ack);
        verdict.extend(message(6, &ack));
        let raw = message(1, &message(2, &verdict));
        let decoded = wire::ApplyTaskOperationsResponse::decode(raw.as_slice()).unwrap();
        let Some(wire::task_operation_receipt::Result::Verdict(verdict)) =
            &decoded.receipts[0].result
        else {
            panic!("verdict");
        };
        let Some(wire::task_operation_verdict::Ack::UpdateTask(ack)) = &verdict.ack else {
            panic!("update");
        };
        assert_eq!(ack.accepted_domains.len(), MAX_DOMAIN_UPDATES + 2);
        assert!(
            check_operation_reply(
                &raw,
                TransportBudget::DEFAULT.max_batch_items(),
                TransportBudget::DEFAULT
                    .message_limits()
                    .ordinary_response_max_bytes
            )
            .is_err()
        );
    }
}
