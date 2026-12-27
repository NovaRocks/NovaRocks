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

use super::*;

#[test]
fn retained_end_witness_requires_every_original_sender_and_receiver_driver() {
    let mut receipts = EndReceipts {
        sender_count: Some(3),
        source_dop: [("s1".into(), 1), ("s2".into(), 2)].into(),
        destination_dop: [("r1".into(), 1), ("r2".into(), 2)].into(),
        receipts: [
            ("r1".into(), [(0, "end".into())].into()),
            ("r2".into(), [(0, "end".into())].into()),
        ]
        .into(),
    };
    assert!(!receipts.is_complete());
    receipts.source_dop.insert("s3".into(), 1);
    assert!(!receipts.is_complete());
    receipts
        .receipts
        .get_mut("r2")
        .unwrap()
        .insert(1, "end".into());
    assert!(receipts.is_complete());
}

#[test]
fn local_memory_limit_ingress_preserves_signed_allocation_target_and_growth() {
    let raised = json!({"allocated_bytes":-264,"committed_bytes":null,"requested":1152,"required_growth":896});
    check_ingress_memory_request("allocated=-264 requested=1152 required_growth=896", &raised)
        .unwrap();
    for bad in [
        "allocated=-264 requested=896 required_growth=1152",
        "allocated=264 requested=1152 required_growth=896",
        "allocated=-264 requested=1152",
        "allocated=-264 requested=896 required_growth=896",
    ] {
        assert!(check_ingress_memory_request(bad, &raised).is_err());
    }
    let report =
        json!({"allocated_bytes":800,"committed_bytes":800,"requested":512,"required_growth":null});
    check_ingress_memory_request("allocated=800 requested=512", &report).unwrap();
    assert!(
        check_ingress_memory_request("allocated=800 requested=512 required_growth=512", &report)
            .is_err()
    );
    assert!(
        check_ingress_memory_request("allocated=800 requested=512 required_growth=bad", &report)
            .is_err()
    );
}
