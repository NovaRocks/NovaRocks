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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn interrupted_supervision_retains_the_open_source_and_other_queries_complete() {
    let mut rig = Rig::new().await;
    let split = Arc::new(OriginalSplitObservation::default());
    let mut c = rig.start(Some(split.clone())).await;
    assert!(
        c.outcome(&[Fault::Activated, Fault::Supervisor])
            .await
            .is_err()
    );
    assert!(c.slot().slot.exit.wait().await.is_err());
    rig.finish(c, Retired::Unproven).await;
    assert_eq!(split.closes.load(Ordering::Acquire), 0);
    assert_eq!(split.drops.load(Ordering::Acquire), 0);
    let mut sibling = rig.start(None).await;
    rig.worker(&sibling);
    sibling.outcome(&[]).await.unwrap();
    rig.finish(sibling, Retired::ByWriter).await;
    rig.drain(true).await;
}
