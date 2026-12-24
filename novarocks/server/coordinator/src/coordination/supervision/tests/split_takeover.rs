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

//! The writer fails while a source is away in a job. An open interrupted the
//! same way is in `attempt_initialization/tests/scope_opening.rs`.

use super::*;
use crate::fixtures::recipe::split::SplitWake;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_failed_writer_leaves_every_source_closed_once() {
    for moment in [SplitWake::InFetch, SplitWake::NotReady, SplitWake::InClose] {
        let mut rig = Rig::new().await;
        let split = Arc::new(OriginalSplitObservation::default());
        split.wake.set(moment).unwrap();
        let held = match moment {
            SplitWake::InFetch => Some(split.call.clone()),
            SplitWake::InClose => {
                split.call.release();
                Some(split.close_call.clone())
            }
            // Its result reaches the inbox of a writer that is already gone.
            SplitWake::NotReady => None,
        };
        let _release = held.as_ref().map(|gate| gate.release_guard());
        let mut c = rig.start(Some(split.clone())).await;
        rig.worker(&c);
        rig.peer.defer_single_root_terminal().unwrap();
        // The statement hears of the failure while the connector still has
        // the call.
        let error = c.outcome(&[Fault::SplitWoken]).await.unwrap_err();
        assert!(error.execution_failure().is_some(), "{moment:?} {error:?}");
        if let Some(gate) = held {
            assert_eq!(split.drops.load(Ordering::Acquire), 0, "{moment:?}");
            gate.release();
        }
        rig.finish(c, Retired::BySupervisor).await;
        assert_eq!(split.closes.load(Ordering::Acquire), 1, "{moment:?}");
        assert_eq!(split.drops.load(Ordering::Acquire), 1, "{moment:?}");

        rig.peer.forget_single_root();
        let mut sibling = rig.start(None).await;
        rig.worker(&sibling);
        sibling.outcome(&[]).await.unwrap();
        rig.finish(sibling, Retired::ByWriter).await;
        rig.drain(false).await;
    }
}
