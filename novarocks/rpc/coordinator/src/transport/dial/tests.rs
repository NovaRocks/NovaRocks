// SPDX-License-Identifier: Apache-2.0

//! Hold the actual TLS dial result at the private publication boundary.
//! An expired job must return its physical admission before the next probe.

use super::*;
use crate::transport::cold_dial::{ControlPeer, ObservationPeer, bookmark, wait_for_open_idle};
use novarocks_proto::novarocks as wire;
use novarocks_rpc_transport::rpc_lane::coordinator_lane_connections;

#[tokio::test]
async fn completed_control_handshake_delivered_late_releases_io_and_the_original_slot() {
    let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
    let key = client.channel_key(RpcMethod::GetMemoryInfo).unwrap();
    let ChannelRoute::Dial(selection) = peer.calls.channel_route(&key).unwrap() else {
        panic!("cold slot");
    };
    let job = selection.job.unwrap();
    let mut server = Box::pin(async {
        let (socket, _) = peer.listener.accept().await.unwrap();
        peer.serve(socket, &[]).await;
    });
    let connection = tokio::select! {
        _ = &mut server => unreachable!(),
        result = dial(&job, DialInputs::from(&peer.calls), peer.calls.dial_executor(&key)) => result.unwrap(),
        _ = tokio::time::sleep_until(job.deadline) => panic!("control TLS dial did not start"),
    };
    let admission = peer.calls.transport_admission();
    let live = admission.coordinator_outgoing_snapshot().unwrap();
    assert_eq!((live.control_connections, live.control_handshakes), (1, 0));
    tokio::time::pause();
    tokio::time::advance(job.deadline.saturating_duration_since(DialDeadline::now())).await;
    job.finish(Ok(connection));
    tokio::time::resume();
    let error = selection.wait.acquire(&peer.calls).await.err().unwrap();
    assert!(matches!(
        error,
        ChannelAcquisitionError::RetryableNetwork(_)
    ));
    assert!(!error.observed_connection_loss());
    assert_eq!(peer.calls.cached_connections(&key), 0);
    let until = DialDeadline::now() + Duration::from_secs(5);
    wait_for_open_idle(admission, until).await;
    drop(server);
    let fresh = async {
        let (socket, _) = peer.listener.accept().await.unwrap();
        peer.serve(socket, &[RpcMethod::Heartbeat]).await;
    };
    tokio::select! {
        _ = fresh => unreachable!(),
        result = tokio::time::timeout_at(until, peer.probe()) => drop(result.unwrap()),
    }
    peer.drain().await;
}

/// Four subscribers stop reading on one connection. Neither their full stream
/// windows nor their many buffered small frames may block or close it.
#[tokio::test]
async fn stalled_subscriptions_leave_their_shared_connection_usable() {
    let full_window = wire::TaskStatusStreamEvent {
        event: Some(wire::task_status_stream_event::Event::TaskStatus(
            wire::TaskStatus {
                identity: Some(wire::TaskIdentity {
                    worker_process_id: Some(wire::WorkerProcessId {
                        value: vec![7; 300 * 1024],
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    for (event, backlog) in [(full_window, 1), (bookmark(1), 1000)] {
        ObservationPeer::run(async |runtime, peer| {
            let key = peer
                .client
                .channel_key(RpcMethod::SubscribeTaskStatus)
                .unwrap();
            let mut streams = Vec::new();
            for _ in 0..5 {
                streams.push(peer.open().await);
                // Return the rotation to the first connection of the pool.
                for _ in 1..coordinator_lane_connections(key.lane) {
                    runtime.select_slot(&key).unwrap();
                }
            }
            let connection = streams[0].connection;
            assert!(streams.iter().all(|s| s.connection == connection));
            let mut reading = streams.pop().unwrap();
            for stalled in &streams {
                for _ in 0..backlog {
                    stalled.events.send(event.clone()).await.unwrap();
                }
                // The server took the last event out of its queue.
                drop(stalled.events.reserve().await.unwrap());
            }
            reading.advance(2).await;
            for stalled in &mut streams {
                for _ in 0..backlog {
                    assert_eq!(stalled.status.message().await.unwrap(), Some(event.clone()));
                }
            }
        })
        .await;
    }
}
