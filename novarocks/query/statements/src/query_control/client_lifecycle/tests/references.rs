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
use crate::cancellation::QueryCancellationView;
use novarocks_sql::compiler::{FunctionReference, RelationReference, StatementReferences};

fn references(table: &str, user: Option<&str>) -> StatementReferences {
    StatementReferences {
        relations: [None, user.map(Arc::from)]
            .into_iter()
            .map(|user| RelationReference {
                catalog: "lake".into(),
                schema: "db".into(),
                table: table.into(),
                user,
                direct: true,
            })
            .collect(),
        functions: [FunctionReference {
            name: "max".into(),
            user: None,
        }]
        .into(),
    }
}

/// Publish through the original cancellation view, as every author does.
fn settled(
    publish: Option<StatementReferences>,
    conclusion: ClientQueryConclusion,
) -> Option<StatementReferences> {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let owner = fixture.begin(session.token()).unwrap();
    let view = QueryCancellationView::for_statement(registration.decision().unwrap(), None);
    let facts = registration.facts().unwrap();
    assert!(facts.references().is_none(), "nothing is described early");
    if let Some(references) = publish {
        view.publish_references(references);
        let first = facts.references().cloned();
        assert!(first.is_some());
        view.publish_references(self::references("retry", None));
        assert_eq!(facts.references().cloned(), first);
    }
    drop((view, owner, session));
    fixture
        .service
        .settle_client_query(&registration, conclusion, fixture.at(10))
        .unwrap();
    facts.references().cloned()
}

#[test]
fn the_first_authorized_analysis_describes_the_statement() {
    let found = settled(Some(references("t", Some("etl"))), user_canceled()).unwrap();
    let users: Vec<_> = found.relations.iter().map(|r| r.user.as_deref()).collect();
    assert_eq!(users, [Some("etl"), Some("root")]);
    // A definer with the submitter's name is the same reference.
    let found = settled(
        Some(references("t", Some("root"))),
        ClientQueryConclusion::Finished,
    )
    .unwrap();
    assert_eq!(found.relations.len(), 1);
    assert_eq!(
        found.functions.first().unwrap().user.as_deref(),
        Some("root")
    );
}

#[test]
fn an_undescribed_statement_read_nothing_only_when_it_succeeded() {
    assert_eq!(
        settled(None, ClientQueryConclusion::Finished),
        Some(StatementReferences::default())
    );
    assert_eq!(settled(None, user_canceled()), None);
}
