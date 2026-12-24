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

//! Observe the reader's private ordering, pause, error and exit handoffs.

mod failure;
mod fixtures;
mod frames;
mod opening;
mod read_record;
mod silence;
mod wire_identity;

use super::read_record::{Reception, StreamKey};
use novarocks_attempt::input::ObservationEvent;
use std::{sync::Arc, task::Poll};

impl super::failure::OriginalSubscriptionFailure {
    pub(crate) fn reset_for_test(
        effect: novarocks_coordination_types::AttemptActionId,
        key: StreamKey,
    ) -> (Self, ObservationEvent) {
        use novarocks_coordinator_rpc::subscription::{SubscriptionFailure, SubscriptionStatus};
        let status = tonic::Status::from_error(Box::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )));
        let original = Self::new(
            effect,
            key,
            super::failure::SubscriptionError::Rpc(SubscriptionFailure::Read(
                SubscriptionStatus::from_status_for_test(status),
            )),
        );
        let event = ObservationEvent::Failed(original.projection());
        (original, event)
    }
}

impl Reception {
    pub(crate) fn open_for_test(self: &Arc<Self>, key: StreamKey) {
        let request = fixtures::request(key.node_execution, key.generation.get());
        let reader = self.prepare(
            novarocks_coordination_types::AttemptActionId::new(key.generation),
            &request,
        );
        assert_eq!(reader.key(), key);
        assert!(
            self.poll_open(key, || Poll::Ready(Ok::<_, ()>(())))
                .is_ready()
        );
    }

    pub(crate) fn poll_for_test(
        &self,
        key: StreamKey,
        poll: impl FnOnce() -> Poll<()>,
    ) -> Poll<()> {
        self.poll_frame(key, poll)
    }

    pub(crate) fn silence_for_test(&self, key: StreamKey) {
        let original = Box::new(super::failure::OriginalSubscriptionFailure::new(
            novarocks_coordination_types::AttemptActionId::new(key.generation),
            key,
            super::failure::SubscriptionError::Silence,
        ));
        assert!(
            self.finish(
                key,
                ObservationEvent::Failed(original.projection()),
                Some(original)
            )
            .is_none()
        );
    }

    pub(crate) fn fill_for_test(
        &self,
        key: StreamKey,
        event: ObservationEvent,
    ) -> Option<tokio::sync::oneshot::Receiver<()>> {
        self.finish(key, event, None)
    }
}
