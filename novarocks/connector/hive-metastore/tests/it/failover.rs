// SPDX-License-Identifier: Apache-2.0

use super::{admission::Admissions, *};
use novarocks_hive_metastore::{Event, Observation};
use std::sync::{Arc, Mutex};

type Log = Arc<Mutex<Vec<Observation>>>;

pub(super) fn configured(uris: &str, overrides: &[(&str, &str)]) -> (Client, Log) {
    let log = Log::default();
    let observed = log.clone();
    let client = Client::from_properties(|key| {
        overrides
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| *v)
            .or(match key {
                "hive.metastore.uri" => Some(uris),
                "hive.metastore.thrift.catalog-name" => Some("warehouse"),
                "hive.metastore.thrift.client.max-retries" => Some("0"),
                _ => None,
            })
    })
    .unwrap()
    .with_observer(move |event| observed.lock().unwrap().push(event));
    (client, log)
}

pub(super) fn trace(log: &Log, event: Event) -> Vec<(u32, String, Method)> {
    log.lock()
        .unwrap()
        .iter()
        .filter(|e| e.event == event)
        .map(|e| (e.round, e.endpoint.as_str().to_owned(), e.method))
        .collect()
}

pub(super) async fn listener() -> (TcpListener, String) {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("thrift://{}", socket.local_addr().unwrap());
    (socket, uri)
}

pub(super) fn found() -> Call {
    call(
        "get_table_req",
        get_table_args(),
        field(STRUCT, 0, row([field(STRUCT, 1, table("warehouse"))])),
    )
}

fn initialized() -> Call {
    call("set_ugi", identity(), field(LIST, 0, strings(&["service"])))
}

const USER: (&str, &str) = ("hive.metastore.username", "service");
const LOOKUP: Method = Method::GetTableRequest;

#[tokio::test]
async fn refused_first_address_requires_independent_admission_before_dialling_second() {
    let (a, first) = listener().await;
    let (b, second) = listener().await;
    drop(a);
    let uris = format!("{first},{second}");
    let denied = Arc::new(Admissions {
        deny: Some(second.clone()),
        ..Default::default()
    });
    let ctx = request(&StopSource::new()).with_io_admission(denied.clone());
    let (client, log) = configured(&uris, &[("hive.metastore.thrift.client.max-retries", "1")]);
    let error = client.table(&ctx, "sales", "orders").await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::PermissionDenied);
    assert_eq!(
        *denied.seen.lock().unwrap(),
        [first.clone(), second.clone()]
    );
    assert!(trace(&log, Event::Sent).is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(25), b.accept())
            .await
            .is_err()
    );

    let port = Arc::new(Admissions::default());
    let ctx = request(&StopSource::new()).with_io_admission(port.clone());
    let (client, log) = configured(&uris, &[]);
    let (result, ()) = tokio::join!(
        client.table(&ctx, "sales", "orders"),
        serve(&b, vec![vec![found()]])
    );
    assert!(result.unwrap().is_some());
    assert_eq!(*port.seen.lock().unwrap(), [first, second.clone()]);
    assert_eq!(trace(&log, Event::Sent), [(1, second, LOOKUP)]);
}

#[tokio::test]
async fn failed_identity_initialization_switches_once_and_health_belongs_to_the_installation() {
    let (a, first) = listener().await;
    let (b, second) = listener().await;
    let uris = format!("{first},{second}");
    let (client, log) = configured(&uris, &[USER]);
    let (fresh, independent) = configured(&uris, &[USER]);
    let ctx = request(&StopSource::new());
    let script = vec![vec![initialized(), found()]];
    let (r, (), ()) = tokio::join!(
        client.table(&ctx, "sales", "orders"),
        serve(&a, vec![vec![unsupported("set_ugi", identity())]]),
        serve(&b, script)
    );
    assert!(r.unwrap().is_some());
    assert_eq!(
        trace(&log, Event::Sent),
        [
            (1, first.clone(), Method::SetUgi),
            (1, second.clone(), Method::SetUgi),
            (1, second.clone(), LOOKUP)
        ]
    );
    log.lock().unwrap().clear();
    let (r, s, (), ()) = tokio::join!(
        client.table(&ctx, "sales", "orders"),
        fresh.table(&ctx, "sales", "orders"),
        serve(&a, vec![vec![initialized(), found()]]),
        serve(&b, vec![vec![initialized(), found()]])
    );
    assert!(r.unwrap().is_some() && s.unwrap().is_some());
    assert_eq!(trace(&log, Event::Candidate), [(1, second, LOOKUP)]);
    assert_eq!(trace(&independent, Event::Candidate), [(1, first, LOOKUP)]);
}

#[tokio::test]
async fn exhausted_initializations_keep_the_last_endpoint_and_send_no_lookup() {
    let (a, first) = listener().await;
    let (b, second) = listener().await;
    let (client, log) = configured(&format!("{first},{second}"), &[USER]);
    let ctx = request(&StopSource::new());
    let fail = || vec![vec![unsupported("set_ugi", identity())]];
    let (r, (), ()) = tokio::join!(
        client.table(&ctx, "sales", "orders"),
        serve(&a, fail()),
        serve(&b, fail())
    );
    let error = r.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Connect);
    assert_eq!(error.endpoint.unwrap().as_str(), second);
    assert_eq!(
        trace(&log, Event::Sent),
        [(1, first, Method::SetUgi), (1, second, Method::SetUgi)]
    );
}

#[tokio::test]
async fn original_stop_during_initialization_prevents_further_admission() {
    let (a, first) = listener().await;
    let (_b, second) = listener().await;
    let (client, log) = configured(&format!("{first},{second}"), &[USER]);
    let stop = StopSource::new();
    let ctx = request(&stop);
    let cancel = async {
        let (mut stream, _) = a.accept().await.unwrap();
        receive(&mut stream, "set_ugi", 1, identity()).await;
        stop.request_stop();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    };
    let (r, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), cancel);
    assert_eq!(r.unwrap_err().kind, ErrorKind::Cancelled);
    assert_eq!(trace(&log, Event::Candidate), [(1, first.clone(), LOOKUP)]);
    assert_eq!(trace(&log, Event::Sent), [(1, first, Method::SetUgi)]);
}

#[tokio::test]
async fn read_timeout_after_a_business_send_ends_the_only_round() {
    let (a, first) = listener().await;
    let (_b, second) = listener().await;
    let (client, log) = configured(
        &format!("{first},{second}"),
        &[("hive.metastore.thrift.client.read-timeout", "100ms")],
    );
    let ctx = request(&StopSource::new());
    let stall = async {
        let (mut stream, _) = a.accept().await.unwrap();
        receive(&mut stream, "get_table_req", 1, get_table_args()).await;
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    };
    let (r, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), stall);
    assert_eq!(r.unwrap_err().kind, ErrorKind::Timeout);
    assert_eq!(trace(&log, Event::Candidate), [(1, first.clone(), LOOKUP)]);
    assert_eq!(trace(&log, Event::Sent), [(1, first, LOOKUP)]);
}
