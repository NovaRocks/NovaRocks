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
use novarocks_access_control::{AccessError, AccessSubject, TableName};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_resource_api::stop::StopSource;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql_parser::Span;

fn access(policy: &Arc<TestPolicy>, user: &str) -> StatementAccess {
    StatementAccess {
        subject: AccessSubject::new(user, vec![]).unwrap(),
        policy: policy.clone(),
    }
}

fn execute() -> Call {
    Call::Catalog(
        "ice".into(),
        CatalogAction::ExecuteFunction {
            schema: "system".into(),
            function: "table_changes".into(),
        },
    )
}

#[tokio::test]
async fn denied_execution_never_evaluates_arguments_or_observes_the_target() {
    let stop = StopSource::new().view();
    let policy = Arc::new(TestPolicy::default());
    let access = access(&policy, "reader");
    let (entered, release) = policy.suspend(execute());
    let mut arguments = 0;
    let mut observations = 0;
    let span = Span::new(21, 54);
    let result = authorize_description::<()>(&stop, &access, "ice", span, async {
        arguments += 1;
        observations += 1;
        Err(SqlCompileError::InvalidRequest("argument failure".into()))
    });
    let (result, ()) = tokio::join!(result, async {
        entered.await.unwrap();
        release
            .send(Err(AccessError::Denied("Cannot execute function".into())))
            .unwrap();
    });
    let Err(SqlCompileError::Analyze(error)) = result else {
        panic!("expected permission denial")
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::PermissionDenied);
    assert_eq!(error.span(), Some(span));
    assert_eq!((arguments, observations), (0, 0));
    assert_eq!(policy.calls(), vec![(access.subject, execute())]);
}

#[tokio::test]
async fn reused_description_still_checks_every_endpoint_name_for_each_caller() {
    let stop = StopSource::new().view();
    let policy = Arc::new(TestPolicy::default());
    let span = Span::new(21, 54);
    let read = AccessRecord {
        context: Default::default(),
        span,
        target: novarocks_sql::compiler::AccessTarget::Relation(
            novarocks_sql::compiler::RelationRead {
                relation: TableIdentity::new("ice", "db", "events"),
                branch: None,
                columns: [
                    "id",
                    "_change_type",
                    "_change_version_id",
                    "_change_timestamp",
                    "_change_ordinal",
                ]
                .map(String::from)
                .into(),
            },
        ),
    };
    let select = Call::Catalog(
        "ice".into(),
        CatalogAction::SelectFromColumns {
            table: TableName::new("db", "events"),
            branch: None,
            columns: read.relation().unwrap().columns.clone(),
        },
    );
    policy.decide(|subject, call| {
        if subject.user().as_ref() == "limited"
            && let Call::Catalog(_, CatalogAction::SelectFromColumns { columns, .. }) = call
            && columns.contains("_change_timestamp")
        {
            return Err(AccessError::Denied("Cannot read event timestamp".into()));
        }
        Ok(())
    });
    let mut expected = Vec::new();
    let mut arguments = 0;
    let mut observations = 0;
    let mut cached = None;
    for user in ["reader", "limited"] {
        let access = access(&policy, user);
        let result = authorize_description(&stop, &access, "ice", span, async {
            let fact = cached.get_or_insert_with(|| {
                arguments += 1;
                observations += 1;
                read.clone()
            });
            Ok(((), fact.clone()))
        })
        .await;
        assert_eq!(result.is_ok(), user == "reader");
        expected.push((access.subject.clone(), execute()));
        expected.push((access.subject, select.clone()));
    }
    assert_eq!(policy.calls(), expected);
    assert_eq!((arguments, observations), (1, 1));
}

#[tokio::test]
async fn original_cancellation_stops_a_suspended_function_check() {
    let policy = Arc::new(TestPolicy::default());
    let access = access(&policy, "reader");
    let (entered, release) = policy.suspend(execute());
    let stop = StopSource::new();
    let token = stop.view();
    let operation = authorize_description::<()>(&token, &access, "ice", Span::new(21, 54), async {
        panic!("cancelled call cannot observe a table")
    });
    let (result, ()) = tokio::join!(operation, async {
        entered.await.unwrap();
        stop.request_stop();
    });
    assert!(matches!(result, Err(SqlCompileError::Cancelled)));
    assert!(release.send(Ok(())).is_err());
}
