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
async fn a_blocked_activation_and_a_failed_writer_do_not_interrupt_another_query() {
    let mut rig = Rig::new().await;
    let mut blocked = rig.start(None).await;
    let mut sibling = rig.start(None).await;
    rig.worker(&sibling);
    sibling.outcome(&[]).await.unwrap();
    rig.finish(sibling, Retired::ByWriter).await;
    assert_eq!(
        rig.process.running.remaining(),
        [blocked.slot().activation.execution()]
    );
    assert!(blocked.outcome(&[Fault::Bootstrap]).await.is_err());
    rig.finish(blocked, Retired::BySupervisor).await;
    rig.drain(false).await;
}
