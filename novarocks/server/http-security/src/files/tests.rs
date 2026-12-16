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

//! Observe the service's private tracker after one request stops waiting.
use super::*;
use futures::FutureExt;
use std::sync::mpsc;
use tokio::sync::oneshot;

#[tokio::test]
async fn closing_joins_abandoned_file_work_and_refuses_new_reads() {
    let files = FileTasks::new();
    let (started, running) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let mut request = Box::pin(files.run(move || {
        started.send(()).unwrap();
        wait.recv().unwrap();
    }));
    assert!(request.as_mut().now_or_never().is_none());
    running.await.unwrap();
    drop(request);
    assert_eq!(files.reads.lock().unwrap().len(), 1);
    let mut closing = Box::pin(files.shutdown());
    assert!(closing.as_mut().now_or_never().is_none());
    assert_eq!(
        files.run(|| 17).await,
        Err(AuthenticationError::Unavailable)
    );
    release.send(()).unwrap();
    closing.await;
    assert!(files.reads.lock().unwrap().is_empty());
}
