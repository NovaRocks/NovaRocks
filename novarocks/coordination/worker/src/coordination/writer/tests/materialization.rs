// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;

#[tokio::test(start_paused = true)]
async fn closing_during_materialization_signals_the_original_job_and_waits_for_its_exit() {
    let (mut f, initial) = Fixture::pending(false);
    f.host.pause_materialization.store(true, Ordering::Release);
    f.writer.turn().unwrap();
    f.host.materializing.notified().await;
    let abort = f.abort();
    let result = f.writer.turn();
    let before = f.host.releases.load(Ordering::SeqCst);
    f.host.materialize.release();
    result.unwrap();
    assert!(abort.await.is_ok());
    assert_eq!(before, 0);
    f.until(|w| w.release_published).await;
    assert!(f.host.observed_stop.load(Ordering::Acquire));
    assert!(
        matches!(initial.await,Ok(Reply::Control(body)) if matches!(body.as_ref(),
        WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::NodeExecutionTerminalReceipt))
    );
    f.shutdown().await;
}
