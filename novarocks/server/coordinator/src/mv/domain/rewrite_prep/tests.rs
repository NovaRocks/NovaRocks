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

use novarocks_access_control::{AccessError, AccessSubject, StatementAccess};
use novarocks_access_control_testkit::TestPolicy;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_sql::compiler::AccessRecord;
use std::sync::Arc;

#[tokio::test]
async fn only_authorized_unrestricted_reads_consult_the_rewrite_index() {
    let stop = novarocks_resource_api::stop::StopSource::new();
    let policy = Arc::new(TestPolicy::default());
    let access = StatementAccess {
        subject: AccessSubject::new("alice", vec![]).unwrap(),
        policy: policy.clone(),
    };
    let relation = AccessRecord {
        context: Default::default(),
        span: novarocks_sql_parser::SYNTHETIC,
        target: novarocks_sql::compiler::AccessTarget::Relation(
            novarocks_sql::compiler::RelationRead {
                relation: TableIdentity::new("lake_b", "sales", "orders"),
                columns: ["amount".to_owned()].into(),
                branch: None,
            },
        ),
    };
    for authorized in [true, false] {
        policy.decide(move |_, _| {
            if authorized {
                Ok(())
            } else {
                Err(AccessError::Denied("amount".into()))
            }
        });
        for restricted in [true, false] {
            let mut calls = 0;
            let checked = crate::query_execution::completion_facts::check_access_record(
                &stop.view(),
                &access,
                &relation,
            )
            .await;
            let hits = checked.map(|()| {
                super::discover_candidates(restricted, || {
                    calls += 1;
                    Vec::new()
                })
            });
            assert_eq!(hits.is_ok(), authorized);
            assert_eq!(calls, usize::from(authorized && !restricted));
        }
    }
}
