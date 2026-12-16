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

use super::retired_fetch_result_status;

#[test]
fn legacy_fragment_result_fetch_is_rejected_before_buffer_lookup() {
    let status = retired_fetch_result_status();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    assert_eq!(
        status.message(),
        "FetchResult is retired; use FetchRootResult"
    );
}

/// Saturate the Data listener's actual blocking pool. Demand, its grant
/// callback and replay must finish before that pool can deliver the unit.
#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn exchange_registration_and_grants_progress_while_data_is_blocked() {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::Int64Array;
    use bytes::Bytes;
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution::runtime::exchange::ExchangePopResult;
    use novarocks_execution::runtime::task::io::ExchangeReceiverPort;
    use novarocks_execution_types::ExchangeDeliveryRequirement;
    use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict;
    use novarocks_rpc_codec::{FieldPath, exchange_unit_codec as codec};
    use tokio_util::sync::CancellationToken;

    use crate::exchange_grant_subscription::tests::{
        backlog, delivery, facts, real_unit_receiver_fixture, real_unit_schema, single_batch,
        start_real_unit_receiver_service, subscription, unit_range,
    };
    use crate::worker_task_execution::execution_host::tests::encode_declared_exchange_unit;

    let fixture = real_unit_receiver_fixture(ExchangeDeliveryRequirement::MustDrain);
    let stream = fixture.stream;
    let receiver = fixture.port.receiver_pin(fixture.key, 1).unwrap();
    let chunk = Chunk::try_new_with_columns(
        real_unit_schema(fixture.factory.as_ref(), arrow::datatypes::DataType::Int64),
        vec![Arc::new(Int64Array::from(vec![7, 42]))],
    )
    .unwrap();
    let payload = Bytes::from(encode_declared_exchange_unit(&chunk));
    let unit = unit_range(1, 0, payload.len() as u64);
    let (mut data, mut control, client, _capabilities) = start_real_unit_receiver_service(
        stream,
        fixture.port.clone(),
        fixture.descriptor.clone(),
        1,
    );
    let (entered, occupied) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let job = super::serve_blocking_on(&data.runtime_handle(), None, move || {
        entered.send(()).unwrap();
        // Dropping the sender on failure unblocks the listener's join.
        let _ = blocked.recv();
    });
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        occupied.await.unwrap();
        let subscription = subscription(stream, 1);
        let mut live = client
            .subscribe_exchange_grants_async(
                codec::encode_grant_subscription(subscription),
                Duration::from_secs(2),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let path = || FieldPath::root("blocked_data");
        let initial = live.message().await.unwrap().unwrap();
        assert_eq!(
            codec::decode_grant_batch(&initial, subscription, path())
                .unwrap()
                .states[0]
                .facts,
            facts(0, 0)
        );
        assert!(live.message().await.unwrap().unwrap().snapshot_complete);

        // The sender can lose the original reply after registration. Replay
        // the exact same backlog, including its already-granted unit.
        let demand = codec::encode_demand_request(
            &[codec::DecodedExchangeDemandEntry {
                stream,
                operation: codec::ExchangeDemandOperation::Backlog(backlog(unit)),
            }],
            path(),
        )
        .unwrap();
        for _ in 0..2 {
            let reply = client
                .register_exchange_demand_async(
                    demand.clone(),
                    Duration::from_secs(2),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let state = codec::decode_demand_response(&reply, &[stream], path()).unwrap();
            assert_eq!(state[0].outcome, Ok(facts(0, unit.wire_bytes)));
        }
        let delta = live.message().await.unwrap().unwrap();
        let credit = codec::decode_grant_batch(&delta, subscription, path()).unwrap();
        assert_eq!(credit.states[0].stream, stream);
        assert_eq!(credit.states[0].facts, facts(0, unit.wire_bytes));
        let flow = fixture
            .execution
            .exchange_registry()
            .try_flow_snapshot()
            .unwrap();
        assert_eq!(flow.granted_not_received_bytes, unit.wire_bytes);
        assert!(!job.is_finished());
        release.send(()).unwrap();
        job.await.unwrap();

        let reply = client
            .deliver_exchange_unit_async(
                codec::encode_delivery_request(delivery(stream, unit, payload)),
                Duration::from_secs(2),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            codec::decode_delivery_response(&reply, stream, single_batch(unit), path()).unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed {
                verdict: ExchangeAdmissionVerdict::Applied,
                facts: facts(1, unit.wire_bytes),
            }
        );
        let Some(ExchangePopResult::Chunk(chunk)) = receiver.consume_unit_for_fixture(1).unwrap()
        else {
            panic!("the granted unit must reach the receiver");
        };
        assert_eq!(
            chunk.columns()[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some(7), Some(42)]
        );
        assert!(receiver.consume_unit_for_fixture(1).unwrap().is_none());
    })
    .await;
    drop(release);
    fixture.port.cancel(fixture.key);
    data.stop().unwrap();
    control.stop().unwrap();
    result.expect("blocked Data Exchange test exceeded the failure watchdog");
}
