// SPDX-License-Identifier: Apache-2.0

//! A loopback peer built from the released field numbers. It shares no
//! generated types, name encoding or replies with the client under test.

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
use novarocks_hive_metastore::{Bounds, Client, ErrorKind, Method, Values, partition_values};
use novarocks_resource_api::stop::StopSource;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const STRING: u8 = 11;
const STRUCT: u8 = 12;
const LIST: u8 = 15;

fn i32_bytes(value: i32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

fn text(value: &str) -> Vec<u8> {
    [i32_bytes(value.len() as i32), value.as_bytes().to_vec()].concat()
}

fn field(kind: u8, id: u8, data: Vec<u8>) -> Vec<u8> {
    [vec![kind, 0, id], data].concat()
}

fn string(id: u8, value: &str) -> Vec<u8> {
    field(STRING, id, text(value))
}

fn row<const N: usize>(fields: [Vec<u8>; N]) -> Vec<u8> {
    [fields.concat(), vec![0]].concat()
}

fn list(kind: u8, values: Vec<Vec<u8>>) -> Vec<u8> {
    [vec![kind], i32_bytes(values.len() as i32), values.concat()].concat()
}

fn strings(values: &[&str]) -> Vec<u8> {
    list(STRING, values.iter().map(|s| text(s)).collect())
}

fn header(method: &str, kind: u8, seq: i32) -> Vec<u8> {
    [vec![0x80, 1, 0, kind], text(method), i32_bytes(seq)].concat()
}

struct Call {
    method: &'static str,
    args: Vec<u8>,
    response: Vec<u8>,
    message_kind: u8,
}

fn call(method: &'static str, args: Vec<u8>, response: Vec<u8>) -> Call {
    Call {
        method,
        args,
        response: row([response]),
        message_kind: 2,
    }
}

fn missing(method: &'static str, args: Vec<u8>, id: u8) -> Call {
    call(
        method,
        args,
        field(STRUCT, id, row([string(1, "object missing")])),
    )
}

fn unsupported(method: &'static str, args: Vec<u8>) -> Call {
    Call {
        method,
        args,
        response: row([string(1, "unknown method"), field(8, 2, i32_bytes(1))]),
        message_kind: 3,
    }
}

async fn receive(
    socket: &mut (impl tokio::io::AsyncRead + Unpin),
    method: &str,
    seq: i32,
    args: Vec<u8>,
) {
    let expected = [header(method, 1, seq), args].concat();
    let mut seen = vec![0; expected.len()];
    tokio::time::timeout(Duration::from_secs(5), socket.read_exact(&mut seen))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seen, expected, "{method}");
}

async fn serve(listener: &TcpListener, connections: Vec<Vec<Call>>) {
    for connection in connections {
        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        for (index, rpc) in connection.into_iter().enumerate() {
            let seq = index as i32 + 1;
            receive(&mut socket, rpc.method, seq, rpc.args).await;
            socket
                .write_all(&header(rpc.method, rpc.message_kind, seq))
                .await
                .unwrap();
            socket.write_all(&rpc.response).await.unwrap();
        }
        // No extra business call is permitted after initialization failure.
        let mut extra = [0u8; 1];
        assert_eq!(socket.read(&mut extra).await.unwrap(), 0);
    }
}

async fn fixture(catalog: Option<&str>, user: Option<&str>) -> (Client, TcpListener) {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("thrift://{}", peer.local_addr().unwrap());
    let client = Client::from_properties(|key| match key {
        "hive.metastore.uri" => Some(uri.as_str()),
        "hive.metastore.username" => user,
        "hive.metastore.thrift.catalog-name" => catalog,
        "hive.metastore.thrift.client.max-retries" => Some("0"),
        _ => None,
    })
    .unwrap();
    (client, peer)
}

fn request(stop: &StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        stop.view(),
        OperationIdentity::Statement(
            ConnectorIdentity::new("reader", vec!["sql-group".to_owned()]).unwrap(),
        ),
    )
    .unwrap()
}

fn identity() -> Vec<u8> {
    row([string(1, "service"), field(LIST, 2, strings(&[]))])
}

#[tokio::test]
async fn fixed_user_initializes_the_same_connection_without_sql_groups() {
    let (client, peer) = fixture(Some("warehouse"), Some("service")).await;
    let ctx = request(&StopSource::new());
    let script = vec![vec![
        call("set_ugi", identity(), field(LIST, 0, strings(&["service"]))),
        call(
            "get_databases",
            row([string(1, "@warehouse#")]),
            field(LIST, 0, strings(&["sales"])),
        ),
    ]];
    let (answer, ()) = tokio::join!(client.databases(&ctx), serve(&peer, script));
    assert_eq!(answer.unwrap(), ["sales"]);
}

#[tokio::test]
async fn empty_and_unset_users_send_the_default_listing_directly() {
    for user in [None, Some("")] {
        let (client, peer) = fixture(None, user).await;
        let ctx = request(&StopSource::new());
        let script = vec![vec![call(
            "get_all_databases",
            row([]),
            field(LIST, 0, strings(&[])),
        )]];
        let (answer, ()) = tokio::join!(client.databases(&ctx), serve(&peer, script));
        assert!(answer.unwrap().is_empty());
    }
}

#[tokio::test]
async fn unknown_initialization_does_not_send_business_or_select_legacy_method() {
    let (client, peer) = fixture(Some("warehouse"), Some("service")).await;
    let ctx = request(&StopSource::new());
    let script = vec![vec![unsupported("set_ugi", identity())]];
    let (answer, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), serve(&peer, script));
    let error = answer.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Connect);
    let error = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<novarocks_hive_metastore::MetastoreError>()
        .unwrap();
    assert_eq!(
        (error.method, error.kind),
        (Method::SetUgi, ErrorKind::UnknownMethod)
    );
}

fn get_table_args() -> Vec<u8> {
    let capability = row([field(LIST, 1, list(8, vec![i32_bytes(2)]))]);
    row([field(
        STRUCT,
        1,
        row([
            string(1, "sales"),
            string(2, "orders"),
            field(STRUCT, 3, capability),
            string(4, "warehouse"),
        ]),
    )])
}

fn table(catalog: &str) -> Vec<u8> {
    let properties = [
        vec![STRING, STRING],
        i32_bytes(1),
        text("metadata_location"),
        text("s3a://bucket/table/v2.json"),
    ]
    .concat();
    row([
        string(1, "orders"),
        string(2, "sales"),
        field(STRUCT, 7, row([string(2, "s3a://bucket/table")])),
        field(13, 9, properties),
        string(12, "EXTERNAL_TABLE"),
        string(17, catalog),
    ])
}

fn target() -> [Vec<u8>; 2] {
    [string(1, "@warehouse#sales"), string(2, "orders")]
}

#[tokio::test]
async fn only_unknown_method_selects_qualified_legacy_read_and_retains_it_per_client() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let ctx = request(&StopSource::new());
    let script = vec![
        vec![unsupported("get_table_req", get_table_args())],
        vec![call(
            "get_table",
            row(target()),
            field(STRUCT, 0, table("warehouse")),
        )],
        vec![missing("get_table", row(target()), 2)],
    ];
    let reader = async {
        let table = client
            .table(&ctx, "sales", "orders")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            table.storage.unwrap().location.as_deref(),
            Some("s3a://bucket/table")
        );
        assert_eq!(
            table.parameters.unwrap()["metadata_location"],
            "s3a://bucket/table/v2.json"
        );
        assert!(
            client
                .table(&ctx, "sales", "orders")
                .await
                .unwrap()
                .is_none()
        );
    };
    tokio::join!(reader, serve(&peer, script));
}

#[tokio::test]
async fn service_denial_wrong_catalog_and_missing_table_are_distinct() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let ctx = request(&StopSource::new());
    let script = vec![
        vec![call(
            "get_table_req",
            get_table_args(),
            field(STRUCT, 1, row([string(1, "permission denied")])),
        )],
        vec![call(
            "get_table_req",
            get_table_args(),
            field(STRUCT, 0, row([field(STRUCT, 1, table("hive"))])),
        )],
        vec![missing("get_table_req", get_table_args(), 2)],
    ];
    let reader = async {
        for kind in [ErrorKind::Metastore, ErrorKind::InvalidResponse] {
            let err = client.table(&ctx, "sales", "orders").await.unwrap_err();
            assert_eq!((err.method, err.kind), (Method::GetTableRequest, kind));
        }
        assert!(
            client
                .table(&ctx, "sales", "orders")
                .await
                .unwrap()
                .is_none()
        );
    };
    tokio::join!(reader, serve(&peer, script));
}

fn partition(values: &[&str], location: &str) -> Vec<u8> {
    row([
        field(LIST, 1, strings(values)),
        string(2, "sales"),
        string(3, "orders"),
        field(STRUCT, 6, row([string(2, location)])),
        string(9, "warehouse"),
    ])
}

#[tokio::test]
async fn raw_names_are_paired_by_ordered_values_and_missing_partitions_are_not_fabricated() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let ctx = request(&StopSource::new());
    let raw = ["p=007/k=a%2Fb", "p=7/k=a%2Fb", "p=8/k=z"];
    let values = ["007", "a/b"];
    let [db, name] = target();
    let batch = row([db.clone(), name.clone(), field(LIST, 3, strings(&raw))]);
    let single = row([db, name, field(LIST, 3, strings(&values))]);
    let data = partition(&values, "s3a://second/run-17");
    let records = list(
        STRUCT,
        vec![partition(&["7", "a/b"], "s3a://first/old"), data.clone()],
    );
    let script = vec![
        vec![call(
            "get_partitions_by_names",
            batch,
            field(LIST, 0, records),
        )],
        vec![call(
            "get_partition",
            single.clone(),
            field(STRUCT, 0, data),
        )],
        vec![missing("get_partition", single, 2)],
    ];
    let reader = async {
        let raw = raw.map(str::to_owned);
        let batch = client
            .partitions_by_names(&ctx, "sales", "orders", &raw)
            .await
            .unwrap()
            .unwrap();
        let values = values.map(str::to_owned);
        let one = client
            .partition(&ctx, "sales", "orders", &values)
            .await
            .unwrap();
        assert_eq!(batch[&raw[0]], one);
        assert_eq!(
            one.unwrap().storage.unwrap().location.as_deref(),
            Some("s3a://second/run-17")
        );
        assert_eq!(batch[&raw[1]].as_ref().unwrap().values[0], "7");
        assert_eq!(batch[&raw[2]], None);
        assert!(
            client
                .partition(&ctx, "sales", "orders", &values)
                .await
                .unwrap()
                .is_none()
        );
    };
    tokio::join!(reader, serve(&peer, script));
}

#[test]
fn hive_path_escapes_are_not_form_or_url_decoding() {
    assert_eq!(
        partition_values("k=中+a%3Db/d=%25%ZZ%2f").unwrap(),
        ["中+a=b", "%%ZZ/"]
    );
}

fn stats_request(partitions: bool) -> Vec<u8> {
    let mut fields = vec![
        string(1, "sales"),
        string(2, "orders"),
        field(LIST, 3, strings(&["amount", "user_id"])),
    ];
    if partitions {
        fields.push(field(LIST, 4, strings(&["p=007", "p=7"])));
    }
    let catalog_id = if partitions { 5 } else { 4 };
    fields.push(string(catalog_id, "warehouse"));
    fields.push(string(catalog_id + 2, "hive"));
    fields.push(vec![0]);
    row([field(STRUCT, 1, fields.concat())])
}

fn amounts(low: i64) -> Vec<u8> {
    let bound = row([
        field(10, 1, low.to_be_bytes().to_vec()),
        field(10, 3, 0_i64.to_be_bytes().to_vec()),
        field(10, 4, 1_i64.to_be_bytes().to_vec()),
    ]);
    list(
        STRUCT,
        vec![row([
            string(1, "amount"),
            string(2, "bigint"),
            field(STRUCT, 3, row([field(STRUCT, 2, bound)])),
        ])],
    )
}

#[tokio::test]
async fn both_statistics_requests_use_named_catalog_and_keep_gaps_unknown() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let ctx = request(&StopSource::new());
    let method = "get_table_statistics_req";
    let map = [vec![STRING, LIST], i32_bytes(1), text("p=7"), amounts(50)].concat();
    let script = vec![
        vec![call(
            method,
            stats_request(false),
            field(STRUCT, 0, row([field(LIST, 1, amounts(30))])),
        )],
        vec![call(
            "get_partitions_statistics_req",
            stats_request(true),
            field(STRUCT, 0, row([field(13, 1, map)])),
        )],
        vec![call(
            method,
            stats_request(false),
            field(STRUCT, 0, row([field(LIST, 1, list(STRUCT, vec![]))])),
        )],
        vec![missing(method, stats_request(false), 1)],
    ];
    let columns = || vec!["amount".to_owned(), "user_id".to_owned()];
    let reader = async {
        let stats = client
            .table_statistics(&ctx, "sales", "orders", columns())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stats.data["amount"].values,
            Values::Long(Bounds {
                low: Some(30),
                high: None
            })
        );
        assert!(!stats.data.contains_key("user_id"));
        let stats = client
            .partition_statistics(
                &ctx,
                "sales",
                "orders",
                columns(),
                vec!["p=007".into(), "p=7".into()],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stats.data["p=7"]["amount"].values,
            Values::Long(Bounds {
                low: Some(50),
                high: None
            })
        );
        assert!(!stats.data.contains_key("p=007"));
        assert!(
            client
                .table_statistics(&ctx, "sales", "orders", columns())
                .await
                .unwrap()
                .unwrap()
                .data
                .is_empty()
        );
        assert!(
            client
                .table_statistics(&ctx, "sales", "orders", columns())
                .await
                .unwrap()
                .is_none()
        );
    };
    tokio::join!(reader, serve(&peer, script));
}

#[tokio::test]
async fn cancelling_a_pending_reply_closes_the_socket_and_stops_the_next_call() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let stop = StopSource::new();
    let ctx = request(&stop);
    let cancel = async {
        let (mut socket, _) = peer.accept().await.unwrap();
        receive(&mut socket, "get_table_req", 1, get_table_args()).await;
        stop.request_stop();
        let mut extra = [0; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), socket.read(&mut extra))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    };
    let (result, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), cancel);
    assert_eq!(result.unwrap_err().kind, ErrorKind::Cancelled);
    assert_eq!(
        client.databases(&ctx).await.unwrap_err().kind,
        ErrorKind::Cancelled
    );
}

#[tokio::test]
async fn shortening_a_deadline_stops_the_original_read_without_legacy_replay() {
    use novarocks_connector_api::connector::ConnectorDeadline;
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let deadline = ConnectorDeadline::new(Instant::now() + Duration::from_secs(10));
    let ctx = ConnectorRequestContext::try_new_with_query_deadline(
        &deadline,
        StopSource::new().view(),
        OperationIdentity::Background,
    )
    .unwrap();
    let expire = async {
        let (mut socket, _) = peer.accept().await.unwrap();
        receive(&mut socket, "get_table_req", 1, get_table_args()).await;
        assert!(deadline.shorten(Instant::now()));
        assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
    };
    let (result, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), expire);
    let error = result.unwrap_err();
    assert_eq!(
        (error.kind, error.method),
        (ErrorKind::Deadline, Method::GetTableRequest)
    );
}

#[tokio::test]
async fn database_and_table_listings_keep_the_literal_database_and_catalog() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let ctx = request(&StopSource::new());
    let summary = |db| {
        row([
            string(1, db),
            string(2, "orders"),
            string(3, "EXTERNAL_TABLE"),
        ])
    };
    let script = vec![
        vec![call(
            "get_database",
            row([string(1, "@warehouse#sales")]),
            field(
                STRUCT,
                0,
                row([
                    string(1, "sales"),
                    string(3, "s3a://warehouse/sales"),
                    string(8, "warehouse"),
                ]),
            ),
        )],
        vec![call(
            "get_table_meta",
            row([
                string(1, "@warehouse#x*y"),
                string(2, "*"),
                field(LIST, 3, strings(&[])),
            ]),
            field(LIST, 0, list(STRUCT, vec![summary("xay"), summary("x|y")])),
        )],
        vec![call(
            "get_fields",
            row(target()),
            field(
                LIST,
                0,
                list(
                    STRUCT,
                    vec![row([string(1, "amount"), string(2, "bigint")])],
                ),
            ),
        )],
    ];
    let reads = async {
        let db = client.database(&ctx, "sales").await.unwrap().unwrap();
        assert_eq!(db.location.as_deref(), Some("s3a://warehouse/sales"));
        let tables = client.tables(&ctx, "x|y").await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].database, "x|y");
        assert_eq!(tables[0].catalog, None);
        let fields = client
            .fields(&ctx, "sales", "orders")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fields[0].hive_type.as_deref(), Some("bigint"));
    };
    tokio::join!(reads, serve(&peer, script));
}

#[tokio::test]
async fn partial_names_preserve_empty_wildcards_and_distinguish_missing_tables() {
    let (client, peer) = fixture(Some("warehouse"), None).await;
    let ctx = request(&StopSource::new());
    let all = || {
        let [db, table] = target();
        row([db, table, field(6, 3, vec![255, 255])])
    };
    let [db, table] = target();
    let script = vec![
        vec![call(
            "get_partition_names",
            all(),
            field(LIST, 0, strings(&["a=007/b=x"])),
        )],
        vec![call(
            "get_partition_names_ps",
            row([
                db,
                table,
                field(LIST, 3, strings(&["007", ""])),
                field(6, 4, vec![255, 255]),
            ]),
            field(LIST, 0, strings(&[])),
        )],
        vec![missing("get_partition_names", all(), 1)],
    ];
    let reads = async {
        assert_eq!(
            client
                .partition_names(&ctx, "sales", "orders", None)
                .await
                .unwrap()
                .unwrap(),
            ["a=007/b=x"]
        );
        assert_eq!(
            client
                .partition_names(
                    &ctx,
                    "sales",
                    "orders",
                    Some(vec!["007".into(), String::new()])
                )
                .await
                .unwrap(),
            Some(vec![])
        );
        assert!(
            client
                .partition_names(&ctx, "sales", "orders", None)
                .await
                .unwrap()
                .is_none()
        );
    };
    tokio::join!(reads, serve(&peer, script));
}

mod admission;
mod failover;
mod retry;
mod tls;
