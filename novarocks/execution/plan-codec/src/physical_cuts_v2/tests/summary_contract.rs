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

use super::super::*;
#[test]
fn exchange_payload_port_delivery_and_counter_presence_have_no_defaults() {
    assert!(raw_inbound_payload(None).is_err());
    assert!(raw_outbound_payload(None).is_err());
    for value in [0, -1, i32::MAX] {
        assert!(read_source_port(value).is_err());
        assert!(read_delivery(value).is_err());
    }
    let columns = wire::SummaryColumns {
        kind: 1,
        value_ids: vec![0, u32::MAX, 7],
    };
    assert_eq!(
        crate::physical_summary_v2::decode_columns_shape(&columns)
            .unwrap()
            .values(),
        [
            p::ValueId::new(0),
            p::ValueId::new(u32::MAX),
            p::ValueId::new(7)
        ]
    );
    assert!(
        crate::physical_summary_v2::decode_columns_shape(&wire::SummaryColumns {
            kind: 1,
            value_ids: vec![0, 7],
        })
        .is_err()
    );
    assert!(read_source_port(2).is_err());
    assert_eq!(
        read_source_port(3).unwrap(),
        p::FragmentOutputPort::Summary(p::SummaryKind::WriteCounts)
    );
    assert_eq!(
        read_source_port(4).unwrap(),
        p::FragmentOutputPort::Summary(p::SummaryKind::DeleteVerification)
    );
    struct Control;
    impl novarocks_scalar_types::PureCompileControl for Control {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let mut work =
        CompileCheckpoints::try_new(&Control, novarocks_scalar_types::CompilePhase::Decode)
            .unwrap();
    assert!(
        decode_summary(
            &wire::SummaryCut {
                source: None,
                destination: None
            },
            &mut work
        )
        .is_err()
    );
}
