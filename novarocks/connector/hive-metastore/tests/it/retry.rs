// SPDX-License-Identifier: Apache-2.0

use super::{
    failover::{configured, found, listener, trace},
    *,
};
use novarocks_hive_metastore::Event;

const RETRIES: &str = "hive.metastore.thrift.client.max-retries";
const MIN: &str = "hive.metastore.thrift.client.min-backoff-delay";
const LIMIT: &str = "hive.metastore.thrift.client.max-retry-time";
const LOOKUP: Method = Method::GetTableRequest;

fn transient() -> Call {
    call(
        "get_table_req",
        get_table_args(),
        field(STRUCT, 1, row([string(1, "service failure")])),
    )
}

#[tokio::test]
async fn a_retry_uses_the_new_order_only_after_the_business_round_ends() {
    let (a, first) = listener().await;
    let (b, second) = listener().await;
    let (client, log) = configured(
        &format!("{first},{second}"),
        &[(RETRIES, "1"), (MIN, "0ms")],
    );
    let ctx = request(&StopSource::new());
    let (result, (), ()) = tokio::join!(
        client.table(&ctx, "sales", "orders"),
        serve(&a, vec![vec![transient()]]),
        serve(&b, vec![vec![found()]])
    );
    assert!(result.unwrap().is_some());
    let expected = [(1, first, LOOKUP), (2, second, LOOKUP)];
    assert_eq!(trace(&log, Event::Candidate), expected);
    assert_eq!(trace(&log, Event::Sent), expected);
}

#[tokio::test]
async fn compatibility_selection_does_not_reset_the_retry_count() {
    let (a, uri) = listener().await;
    let (client, log) = configured(&uri, &[(RETRIES, "1"), (MIN, "0ms")]);
    let ctx = request(&StopSource::new());
    let script = vec![
        vec![transient()],
        vec![unsupported("get_table_req", get_table_args())],
        vec![call(
            "get_table",
            row(target()),
            field(STRUCT, 1, row([string(1, "service failure")])),
        )],
    ];
    let (result, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), serve(&a, script));
    assert_eq!(result.unwrap_err().kind, ErrorKind::Metastore);
    assert_eq!(
        trace(&log, Event::Sent),
        [
            (1, uri.clone(), LOOKUP),
            (2, uri.clone(), LOOKUP),
            (2, uri, Method::GetTable)
        ]
    );
}

#[tokio::test]
async fn missing_objects_and_field_exceptions_stop_on_the_first_reply() {
    let (a, uri) = listener().await;
    let (client, log) = configured(&uri, &[(RETRIES, "2"), (MIN, "0ms")]);
    let ctx = request(&StopSource::new());
    let [db, table] = target();
    let script = vec![
        vec![missing("get_table_req", get_table_args(), 2)],
        vec![missing(
            "get_partition",
            row([db, table, field(LIST, 3, strings(&["007"]))]),
            2,
        )],
        vec![missing("get_fields", row(target()), 1)],
        vec![missing("get_fields", row(target()), 2)],
        vec![missing("get_fields", row(target()), 3)],
    ];
    let read = async {
        assert!(
            client
                .table(&ctx, "sales", "orders")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            client
                .partition(&ctx, "sales", "orders", &["007".to_owned()])
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            client
                .fields(&ctx, "sales", "orders")
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Metastore
        );
        for _ in 0..2 {
            assert!(
                client
                    .fields(&ctx, "sales", "orders")
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    };
    tokio::join!(read, serve(&a, script));
    let sends = trace(&log, Event::Sent);
    assert_eq!(sends.len(), 5);
    assert!(sends.iter().all(|(round, _, _)| *round == 1));
}

#[tokio::test]
async fn cumulative_retry_limit_does_not_short_circuit_an_in_flight_read() {
    let (a, uri) = listener().await;
    let (client, log) = configured(&uri, &[(RETRIES, "1"), (MIN, "0ms"), (LIMIT, "1ms")]);
    let ctx = request(&StopSource::new());
    for rpc in [found(), transient()] {
        let success = rpc.response == found().response;
        let slow = async {
            let (mut stream, _) = a.accept().await.unwrap();
            receive(&mut stream, rpc.method, 1, rpc.args).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            stream
                .write_all(&[header(rpc.method, 2, 1), rpc.response].concat())
                .await
                .unwrap();
        };
        let (r, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), slow);
        if success {
            assert!(r.unwrap().is_some());
        } else {
            assert_eq!(r.unwrap_err().kind, ErrorKind::Metastore);
        }
    }
    assert_eq!(
        trace(&log, Event::Sent),
        [(1, uri.clone(), LOOKUP), (1, uri, LOOKUP)]
    );
}

#[tokio::test]
async fn cancellation_or_a_shortened_deadline_wakes_backoff_without_another_socket() {
    use novarocks_connector_api::connector::ConnectorDeadline;
    for cancel in [true, false] {
        let (a, uri) = listener().await;
        let (client, log) = configured(
            &uri,
            &[
                (RETRIES, "1"),
                (MIN, "10s"),
                ("hive.metastore.thrift.client.max-backoff-delay", "10s"),
            ],
        );
        let stop = StopSource::new();
        let deadline = ConnectorDeadline::new(Instant::now() + Duration::from_secs(20));
        let ctx = ConnectorRequestContext::try_new_with_query_deadline(
            &deadline,
            stop.view(),
            OperationIdentity::Background,
        )
        .unwrap();
        let interrupt = async {
            serve(&a, vec![vec![transient()]]).await;
            tokio::time::sleep(Duration::from_millis(25)).await;
            if cancel {
                stop.request_stop();
            } else {
                assert!(deadline.shorten(Instant::now()));
            }
        };
        let (r, ()) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(5),
                client.table(&ctx, "sales", "orders")
            ),
            interrupt
        );
        assert_eq!(
            r.unwrap().unwrap_err().kind,
            if cancel {
                ErrorKind::Cancelled
            } else {
                ErrorKind::Deadline
            }
        );
        assert_eq!(trace(&log, Event::Candidate), [(1, uri, LOOKUP)]);
    }
}

#[tokio::test]
async fn exhausted_setup_enters_the_outer_budget_before_trying_another_connection() {
    let (a, uri) = listener().await;
    let (client, log) = configured(
        &uri,
        &[
            (RETRIES, "1"),
            (MIN, "0ms"),
            ("hive.metastore.username", "service"),
        ],
    );
    let ctx = request(&StopSource::new());
    let script = vec![
        vec![unsupported("set_ugi", identity())],
        vec![
            call("set_ugi", identity(), field(LIST, 0, strings(&["service"]))),
            found(),
        ],
    ];
    let (result, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), serve(&a, script));
    assert!(result.unwrap().is_some());
    assert_eq!(
        trace(&log, Event::Sent),
        [
            (1, uri.clone(), Method::SetUgi),
            (2, uri.clone(), Method::SetUgi),
            (2, uri, LOOKUP)
        ]
    );
}
