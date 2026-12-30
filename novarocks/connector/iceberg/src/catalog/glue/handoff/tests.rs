// SPDX-License-Identifier: Apache-2.0
use super::super::tests::install;
use super::*;
use crate::testkit::http::{Reply, Script, TestServer};
use serde_json::{Value, json};

#[tokio::test]
async fn duplicate_and_lost_create_have_distinct_evidence_even_with_identical_input() {
    let server = TestServer::start(Script::new().on_sequence("POST","/",vec![
        Reply::json(400,&json!({"__type":"AlreadyExistsException"})),
        Reply::CloseAfterRequest,
        Reply::json(200,&json!({"Table":{"Name":"b","Parameters":{"table_type":"ICEBERG","metadata_location":"m7"}}})),
    ]));
    let client = install(&server, "3").await.unwrap();
    let create = Action::create(
        CatalogTableName::new("db", "b"),
        TableInput::builder()
            .name("b")
            .parameters("metadata_location", "m7")
            .build()
            .unwrap(),
    );
    assert!(matches!(
        publication::rejected(create.issue(&client).await.unwrap_err()),
        Evidence::Rejected { .. }
    ));
    let lost = create.issue(&client).await.unwrap_err();
    assert_eq!(server.requests().len(), 2);
    assert_eq!(
        observed(
            &client.get_table("db", "b").await,
            create.pointer.as_deref()
        ),
        "same pointer"
    );
    assert!(matches!(
        publication::rejected(lost),
        Evidence::Unknown { .. }
    ));
    for request in server.requests() {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["CatalogId"], "123456789012");
        assert_eq!(body["DatabaseName"], "db");
    }
}

#[tokio::test]
async fn no_second_delete_after_possible_removal_or_failed_readback() {
    for response in [
        Reply::json(
            200,
            &json!({"Table":{"Name":"a","Parameters":{"table_type":"ICEBERG","metadata_location":"m8"}}}),
        ),
        Reply::json(400, &json!({"__type":"AccessDeniedException"})),
    ] {
        let server = TestServer::start(Script::new().on_sequence(
            "POST",
            "/",
            vec![
                Reply::json(400, &json!({"__type":"ThrottlingException"})),
                Reply::CloseAfterRequest,
                response,
            ],
        ));
        let client = install(&server, "3").await.unwrap();
        let delete = Action::remove(CatalogTableName::new("db", "a"), Some("m7".into()));
        let lost = delete.issue(&client).await.unwrap_err();
        assert_eq!(server.requests().len(), 2);
        let result = client.get_table("db", "a").await;
        assert_eq!(
            observed(&result, Some("m7")),
            if result.is_ok() {
                "different or unverified object"
            } else {
                "unavailable"
            }
        );
        assert!(matches!(
            publication::rejected(lost),
            Evidence::Unknown { .. }
        ));
        assert_eq!(server.requests().len(), 3);
    }
}
