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

//! Drive the HTTP registry with an execution supplied by the coordinator test.
//! The statement uses the session and client claim created by this registration.
use crate::{
    entry::{QueryEntry, QueryResultsResponse},
    registry::TrinoQueryRegistry,
    request::{ParsedStatementRequest, QueryTextLimit, StatementBody},
};
use novarocks_query::{
    cancellation::QueryCancellationReason,
    identity::StatementIdentity,
    protocol_delivery::{QuerySessionOutput, StreamingStatementResult},
    session::{
        QuerySession, QuerySessionFactory, QuerySessionStatement, StatementAdmission,
        StatementOutputShape, StatementSessionRequest,
    },
    session_control::{QueryControlService, QuerySessionLease, SessionIdentity, SessionToken},
    session_error::QueryServiceError,
    session_value::StatementSessionError,
    statement_kind::StatementKind,
};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;

pub struct RegisteredStream {
    entry: Arc<QueryEntry>,
    registry: Arc<TrinoQueryRegistry>,
    access: novarocks_access_control::StatementAccess,
    control: QueryControlService,
}

type Start = (SessionToken, oneshot::Sender<StreamingStatementResult>);

struct Factory {
    control: QueryControlService,
    start: Mutex<Option<oneshot::Sender<Start>>>,
}
struct Session {
    control: QueryControlService,
    lease: Mutex<Option<QuerySessionLease>>,
    start: Mutex<Option<oneshot::Sender<Start>>>,
}

impl QuerySessionFactory for Factory {
    fn check_client_registration(&self) -> Result<(), QueryServiceError> {
        Ok(())
    }
    fn open_statement_session(
        &self,
        request: StatementSessionRequest,
    ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
        request.admission().publish(StatementAdmission {
            kind: StatementKind::Query,
            shape: StatementOutputShape::ResultSet,
        });
        let (id, principal, _, claim) = request.into_parts_with_client_query_claim();
        let lease = self
            .control
            .register_claimed_session(
                SessionIdentity::client_statement(id, principal),
                claim.unwrap(),
            )
            .unwrap();
        Ok(Arc::new(Session {
            control: self.control.clone(),
            lease: Mutex::new(Some(lease)),
            start: Mutex::new(self.start.lock().unwrap().take()),
        }))
    }
    fn cancel_all(&self, reason: QueryCancellationReason) {
        self.control.cancel_all(reason);
    }
}

#[async_trait::async_trait]
impl QuerySession for Session {
    async fn execute_statement(
        &self,
        _sql: &str,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        let token = self.lease.lock().unwrap().as_ref().unwrap().token();
        let (tx, rx) = oneshot::channel();
        assert!(
            self.start
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send((token, tx))
                .is_ok()
        );
        Ok(QuerySessionStatement::output_owned(
            QuerySessionOutput::StreamingQuery(Box::new(rx.await.unwrap())),
            StatementKind::Query,
        ))
    }
    fn cancel_current(&self, reason: QueryCancellationReason) {
        let token = self.lease.lock().unwrap().as_ref().unwrap().token();
        self.control.cancel_session_statement(token, reason);
    }
    fn close(&self) {
        self.lease.lock().unwrap().take();
    }
}

fn json(page: &QueryResultsResponse) -> Value {
    let bytes: Vec<u8> = page
        .chunks
        .iter()
        .flat_map(|part| part.iter().copied())
        .collect();
    serde_json::from_slice(&bytes).unwrap()
}

impl RegisteredStream {
    pub async fn open(
        control: QueryControlService,
        policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
    ) -> (
        Self,
        SessionToken,
        oneshot::Sender<StreamingStatementResult>,
    ) {
        let (tx, rx) = oneshot::channel();
        let factory = Factory {
            control: control.clone(),
            start: Mutex::new(Some(tx)),
        };
        let registry = TrinoQueryRegistry::new(
            tokio::runtime::Handle::current(),
            Arc::new(factory),
            control.clone(),
            Duration::from_secs(60),
            crate::QueryInfoPage::Details,
        );
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("x-trino-user", axum::http::HeaderValue::from_static("root"));
        let request = ParsedStatementRequest::parse_with_identity(
            &headers,
            StatementBody::Complete("SELECT 7".into()),
            None,
            StatementIdentity::declared("root").unwrap(),
            policy.clone(),
            QueryTextLimit::default(),
        )
        .unwrap();
        let first = json(&registry.register(request, "http://localhost:8080".into()));
        let mut uri = first["nextUri"].as_str().unwrap().rsplit('/');
        let token = uri.next().unwrap().parse().unwrap();
        let slug = uri.next().unwrap();
        let entry = registry.lookup(uri.next().unwrap(), slug, token).unwrap();
        // The observer can own the entry lock on the first poll. Keep
        // driving GET until the real session has received its claim.
        let (session, deliver) = tokio::select! {
            ready = rx => ready.unwrap(),
            _ = registry.get(&entry, token) => panic!("initial GET ended before the stream"),
        };
        let access = novarocks_access_control::StatementAccess {
            subject: novarocks_access_control::AccessSubject::new("root", vec![]).unwrap(),
            policy,
        };
        (
            Self {
                entry,
                registry,
                access,
                control,
            },
            session,
            deliver,
        )
    }
    pub async fn wait_for_buffered_end(&self) {
        loop {
            let changed = self.entry.progress.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let production = self.entry.production.lock().unwrap();
                assert!(!production.closed);
                if production.stream.as_ref().is_some_and(|s| s.finished) {
                    assert!(production.pipeline.as_ref().unwrap().has_rows());
                    return;
                }
            }
            changed.await;
        }
    }
    pub async fn page(&self, token: u64) -> Value {
        json(&self.registry.get(&self.entry, token).await.unwrap())
    }
    pub async fn detail(&self) -> Value {
        let response = crate::query_detail::response(
            &self.control,
            &self.access,
            self.entry.id.as_str(),
            false,
        )
        .await;
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
    pub async fn finish(self) {
        self.registry.finalize_at(tokio::time::Instant::now()).await;
    }
}
