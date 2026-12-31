// SPDX-License-Identifier: Apache-2.0

use super::retry::*;
use super::*;

#[test]
fn retry_after_uses_only_positive_seconds_or_future_dates() {
    let now = std::time::SystemTime::UNIX_EPOCH;
    assert_eq!(parse_delay("2", now), Some(Duration::from_secs(2)));
    assert_eq!(
        parse_delay("Thu, 01 Jan 1970 00:00:03 GMT", now),
        Some(Duration::from_secs(3))
    );
    for value in ["Thu, 01 Jan 1970 00:00:00 GMT", "later", "0", "-1"] {
        assert_eq!(parse_delay(value, now), None);
    }
}

use crate::rest_protocol::test_server::{CoordinatorFixture, Reply, Script, TestServer};

#[tokio::test]
async fn throttled_reads_use_the_negotiated_budget_and_deadline() {
    for (retries, budget, expected) in [(None, 120, 6), (Some("1"), 120, 2), (None, 1, 1)] {
        let overrides: Vec<_> = retries
            .into_iter()
            .map(|n| ("rest.client.max-retries", n))
            .collect();
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &overrides, None))
                .on(
                    "GET",
                    "/throttle",
                    Reply::status(429).with_header("Retry-After", "3"),
                ),
        );
        let fixture = CoordinatorFixture::new(
            &[("uri", &server.url())],
            None,
            RestHttpClient::new().unwrap(),
        )
        .await;
        fixture.ensure_session().await.unwrap();
        let request = RestRequest::new(
            Method::GET,
            format!("{}/throttle", server.url()),
            HeaderMap::new(),
        );
        tokio::time::pause();
        let start = Instant::now();
        let job = tokio::spawn(async move {
            fixture
                .owner
                .send_catalog(
                    request,
                    &[200],
                    &RequestContext::with_deadline(start + Duration::from_secs(budget)),
                    None,
                )
                .await
        });
        // Keep the runtime active while the socket is serviced on another thread.
        // Advance a little at a time so automatic jumps cannot skip the response.
        while !job.is_finished() {
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
            tokio::time::advance(Duration::from_millis(50)).await;
        }
        let elapsed = start.elapsed();
        tokio::time::resume();
        let result = job.await.unwrap();
        if budget == 1 {
            assert!(
                matches!(result, Err(error) if error.kind() == novarocks_connector_types::ConnectorErrorKind::DeadlineExceeded)
            );
        } else {
            assert!(matches!(
                result,
                Ok((RestSendStage::Status { code: 429, .. }, None))
            ));
            assert!(elapsed >= Duration::from_secs((expected as u64 - 1) * 3));
        }
        assert_eq!(server.count("GET", "/throttle"), expected);
    }
}
