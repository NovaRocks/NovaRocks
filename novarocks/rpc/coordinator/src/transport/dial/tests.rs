// SPDX-License-Identifier: Apache-2.0

//! Hold the actual TLS dial result at the private publication boundary.
//! An expired job must return its physical admission before the next probe.

use super::*;
use crate::transport::cold_dial::{ControlPeer, wait_for_open_idle};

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
