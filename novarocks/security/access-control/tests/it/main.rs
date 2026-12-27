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

use novarocks_access_control::*;
use novarocks_access_control_testkit::{Call, TestPolicy};
use std::sync::Arc;

#[tokio::test]
async fn independent_checks_and_batches_wait_for_their_own_decisions() {
    let policy = Arc::new(TestPolicy::default());
    let subject = AccessSubject::new("reader", vec!["finance".into()]).unwrap();
    let access = StatementAccess {
        subject: subject.clone(),
        policy: policy.clone(),
    };
    let action = SystemAction::ViewQueryOwnedBy("owner".into());
    let batch = Columns::from([
        (TableName::new("s", "orders"), Names::from(["id".into()])),
        (TableName::new("s", "invoices"), Names::new()),
    ]);
    for failure in [
        AccessError::Denied("view".into()),
        AccessError::SourceUnavailable("source".into()),
        AccessError::NotSupported("operation".into()),
    ] {
        let (entered, release) = policy.suspend(Call::System(action.clone()));
        let (result, ()) = tokio::join!(access.check_system(action.clone()), async {
            entered.await.unwrap();
            assert_eq!(
                access
                    .policy
                    .filter_columns(&subject, "lake", batch.clone())
                    .await
                    .unwrap(),
                batch
            );
            release.send(Err(failure.clone())).unwrap();
        });
        assert_eq!(result, Err(failure));
    }
    assert_eq!(
        policy.calls()[1],
        (subject, Call::Columns("lake".into(), batch))
    );
}
