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

//! Five idle RPCs share one reception order without consuming the sixth reader's credit.

use super::super::{Inbox, Message, Reception};
use crate::{
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback, transport::Client,
    },
    task_execution::{
        clock::ProcessMonotonicClock,
        subscription::read_record::{FrameContent, SubscriptionEvent},
        tests::start,
    },
};
use novarocks_attempt::{
    input::{ObservationEvent, ObservationFact},
    observation::SubscriptionRequest,
};
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::NodeExecutionRef;
use novarocks_rpc_codec::operation::{
    CoveredObservationBookmark, CoveredStatusStreamEvent, CoveredStatusStreamFact,
    encode_revision_status_event,
};
use std::{
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout;

#[tokio::test]
async fn six_real_streams_remain_independent_with_one_outstanding_frame_each() {
    let base = *start().plan.headers.keys().next().unwrap();
    let mut data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let reception = Reception::new(Arc::new(ProcessMonotonicClock::new()), move |event| {
        sender.emit(Message::Subscription(event))
    });
    let mut peers = Vec::new();
    let mut readers = Vec::new();
    for i in 1..=6 {
        let peer = Loopback::start().await;
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let node_execution = NodeExecutionRef::new(
            base.query_execution_id(),
            base.coordinator_process_id(),
            process,
        );
        let frames = if i == 6 {
            (1..=8)
                .map(|sequence| {
                    encode_revision_status_event(&CoveredStatusStreamEvent {
                        fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                            generation: 1,
                            sequence,
                            covered_prefix: 0,
                            source_cut: sequence,
                        }),
                        source_revision: None,
                    })
                    .unwrap()
                })
                .collect()
        } else {
            Vec::new()
        };
        peer.expect_covered_frames_then_hold(frames);
        let client = Client::for_backend(peer.descriptor(process), data.clone());
        let reader = reception.prepare(
            AttemptActionId::new(NonZeroU64::new(i).unwrap()),
            &SubscriptionRequest {
                node_execution,
                generation: NonZeroU64::MIN,
                resume: 0,
            },
        );
        readers.push((reader.key(), tokio::spawn(reader.run(client))));
        peers.push(peer);
    }
    timeout(Duration::from_secs(8), async {
        let mut opens = 0;
        let mut applied = 0;
        let mut reserved = false;
        while opens < 6 || applied < 8 {
            inbox.ready().await;
            inbox.mark_batch();
            let mut credit = None;
            while let Some(Message::Subscription(event)) = inbox.next_in_batch() {
                match event {
                    SubscriptionEvent::Progress(phase) => {
                        opens += usize::from(phase.opened_at.is_some())
                    }
                    SubscriptionEvent::Position(key) => {
                        assert_eq!(key, readers[5].0);
                        assert!(!reserved && credit.is_none());
                        reserved = true;
                    }
                    SubscriptionEvent::Content(content) => {
                        assert!(reserved);
                        reserved = false;
                        let FrameContent::Observation {
                            observation,
                            permit: Some(permit),
                            ..
                        } = *content
                        else {
                            panic!("expected bookmark")
                        };
                        applied += 1;
                        assert!(matches!(observation.event,ObservationEvent::Fact{
                            fact:ObservationFact::Bookmark{sequence,..},..
                        } if sequence==applied));
                        credit = Some(permit);
                    }
                    SubscriptionEvent::RootControl(_) => unreachable!(),
                }
            }
            if let Some(permit) = credit {
                tokio::task::yield_now().await;
                let key = readers[5].0;
                assert!(
                    reception
                        .confirm(
                            key,
                            novarocks_coordination_types::AttemptRequestToken::new(NonZeroU64::MIN)
                        )
                        .unwrap()
                        .reading_paused
                );
                reception.resume(key);
                permit.release();
            }
        }
    })
    .await
    .unwrap();
    reception.close_all();
    for (_, reader) in readers {
        reader.await.unwrap();
    }
    for peer in &peers {
        peer.close_held_subscriptions();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    data.drain_original_apply_until(deadline).await.unwrap();
    data.drain_original_rpc_until(deadline).await.unwrap();
    data.shutdown_connector_io_until(deadline).await.unwrap();
    for mut peer in peers {
        assert!(peer.settle().await);
    }
}
