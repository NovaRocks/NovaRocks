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

use std::sync::Arc;
use std::time::Duration;

use http::{Request, StatusCode, header};
use opendal::{Buffer, HttpTransport};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_rustls::{TlsAcceptor, rustls};

use super::ObjectStoreHttpClients;

// Independently encoded "chunk-17". A partial response starts inside the
// encoded object, so even a decoder that handles full objects cannot help.
const GZIP: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 75, 206, 40, 205, 203, 214, 53, 52, 7, 0, 225, 40, 160, 92,
    8, 0, 0, 0,
];
const DEFLATE: &[u8] = &[
    120, 156, 75, 206, 40, 205, 203, 214, 53, 52, 7, 0, 13, 168, 2, 175,
];

async fn serve_object(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    encoding: &str,
    object: &[u8],
    partial: bool,
) {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, "GET /object HTTP/1.1\r\n");
    let mut range = None;
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.split_once(':').unwrap();
        if key.eq_ignore_ascii_case("range") {
            range = Some(value.trim().to_owned());
        }
    }
    assert_eq!(range.as_deref(), partial.then_some("bytes=3-10"));
    let (status, content_range, data) = if partial {
        (
            "206 Partial Content",
            format!("Content-Range: bytes 3-10/{}\r\n", object.len()),
            &object[3..11],
        )
    } else {
        ("200 OK", String::new(), object)
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Encoding: {encoding}\r\n{content_range}Content-Length: {}\r\nConnection: close\r\n\r\n",
        data.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(data).await.unwrap();
    stream.flush().await.unwrap();
}

#[tokio::test]
async fn encoded_object_bytes() {
    let clients = ObjectStoreHttpClients::try_new(Default::default()).unwrap();
    for (encoding, object) in [("gzip", GZIP), ("deflate", DEFLATE)] {
        for partial in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let uri = format!("http://{}/object", listener.local_addr().unwrap());
            let mut request = Request::get(uri);
            if partial {
                request = request.header(header::RANGE, "bytes=3-10");
            }
            let server = async {
                let (stream, _) = listener.accept().await.unwrap();
                serve_object(stream, encoding, object, partial).await;
            };
            let client = async {
                let mut response = clients
                    .local
                    .fetch(request.body(Buffer::new()).unwrap())
                    .await
                    .unwrap();
                let expected = if partial {
                    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
                    assert_eq!(
                        response.headers()[header::CONTENT_RANGE],
                        format!("bytes 3-10/{}", object.len())
                    );
                    &object[3..11]
                } else {
                    assert_eq!(response.status(), StatusCode::OK);
                    object
                };
                assert_eq!(response.headers()[header::CONTENT_ENCODING], encoding);
                assert_eq!(
                    response.headers()[header::CONTENT_LENGTH],
                    expected.len().to_string()
                );
                let bytes = response.body_mut().to_buffer().await.unwrap().to_bytes();
                assert_eq!(&bytes[..], expected);
            };
            tokio::time::timeout(
                Duration::from_secs(10),
                futures::future::join(server, client),
            )
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn object_store_tls_trust() {
    let pair = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let certificate = pair.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(pair.key_pair.serialize_der());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![certificate.clone()], key.into())
    .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    for trusted in [false, true] {
        let clients = if trusted {
            let root = reqwest::Certificate::from_der(&certificate).unwrap();
            ObjectStoreHttpClients::with_builder(Default::default(), || {
                reqwest::Client::builder().add_root_certificate(root.clone())
            })
        } else {
            ObjectStoreHttpClients::try_new(Default::default())
        }
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("https://{}/object", listener.local_addr().unwrap());
        let server = async {
            let (stream, _) = listener.accept().await.unwrap();
            let handshake = acceptor.accept(stream).await;
            if trusted {
                serve_object(handshake.unwrap(), "gzip", GZIP, false).await;
            } else {
                assert!(handshake.is_err());
            }
        };
        let client = async {
            let request = Request::get(uri).body(Buffer::new()).unwrap();
            let result = clients.local.fetch(request).await;
            if trusted {
                let mut response = result.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = response.body_mut().to_buffer().await.unwrap().to_bytes();
                assert_eq!(&bytes[..], GZIP);
            } else {
                assert!(result.is_err());
            }
        };
        tokio::time::timeout(
            Duration::from_secs(10),
            futures::future::join(server, client),
        )
        .await
        .unwrap();
    }
}
