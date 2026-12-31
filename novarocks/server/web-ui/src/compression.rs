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

//! Gzip for browsers that accept it. Files are compressed once when they are
//! read. JSON is compressed while it is sent.

use axum::{
    body::{Body, BodyDataStream, Bytes},
    extract::Request,
    http::{HeaderMap, HeaderValue, header},
    middleware::Next,
    response::Response,
};
use flate2::{Compression, write::GzEncoder};
use futures::{Stream, StreamExt, stream};
use std::io::Write;

/// The SQL listener shares its threads with these pages, so other work gets a
/// turn after this much input.
const INPUT_SLICE: usize = 64 * 1024;

pub(crate) const GZIP: HeaderValue = HeaderValue::from_static("gzip");
pub(crate) const VARY_BY_ENCODING: HeaderValue = HeaderValue::from_static("accept-encoding");

/// The whole input compressed, or nothing when that saves no bytes.
pub(crate) fn smaller(input: &[u8]) -> std::io::Result<Option<Bytes>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(input)?;
    let output = encoder.finish()?;
    Ok((output.len() < input.len()).then(|| Bytes::from(output.into_boxed_slice())))
}

/// What the client says about gzip itself stands before what it says about
/// every other coding.
pub(crate) fn accepts_gzip(headers: &HeaderMap) -> bool {
    let mut any = false;
    let mut gzip = None;
    let values = headers.get_all(header::ACCEPT_ENCODING);
    for item in values
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
    {
        let mut parts = item.split(';').map(str::trim);
        let coding = parts.next().unwrap_or_default();
        let accepted = parts
            .filter_map(|parameter| parameter.split_once('='))
            .find(|(name, _)| name.trim().eq_ignore_ascii_case("q"))
            .is_none_or(|(_, weight)| weight.trim().parse::<f32>().is_ok_and(|q| q > 0.0));
        if coding.eq_ignore_ascii_case("gzip") {
            gzip = Some(accepted);
        } else if coding == "*" {
            any = accepted;
        }
    }
    gzip.unwrap_or(any)
}

/// HEAD takes the same path, so its headers are those of GET.
pub(crate) async fn compress_json(request: Request, next: Next) -> Response {
    let gzip = accepts_gzip(request.headers());
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    if headers
        .get(header::CONTENT_TYPE)
        .is_none_or(|media| media != "application/json")
    {
        return response;
    }
    headers.append(header::VARY, VARY_BY_ENCODING);
    if !gzip {
        return response;
    }
    headers.remove(header::CONTENT_LENGTH);
    headers.insert(header::CONTENT_ENCODING, GZIP);
    response.map(|body| Body::from_stream(compressed(body.into_data_stream())))
}

struct Pending {
    input: BodyDataStream,
    slice: Bytes,
    encoder: GzEncoder<Vec<u8>>,
}

/// An input that fails ends the output without the trailer, so the client
/// cannot take a part for the whole.
fn compressed(input: BodyDataStream) -> impl Stream<Item = Result<Bytes, axum::Error>> {
    let start = Pending {
        input,
        slice: Bytes::new(),
        encoder: GzEncoder::new(Vec::new(), Compression::default()),
    };
    stream::try_unfold(Some(start), |pending| async move {
        let Some(mut pending) = pending else {
            return Ok(None);
        };
        loop {
            if pending.slice.is_empty() {
                match pending.input.next().await {
                    Some(slice) => pending.slice = slice?,
                    None => {
                        let rest = pending.encoder.finish().map_err(axum::Error::new)?;
                        return Ok(Some((Bytes::from(rest), None)));
                    }
                }
            }
            let slice = pending.slice.split_to(pending.slice.len().min(INPUT_SLICE));
            pending
                .encoder
                .write_all(&slice)
                .map_err(axum::Error::new)?;
            tokio::task::yield_now().await;
            let output = std::mem::take(pending.encoder.get_mut());
            if !output.is_empty() {
                return Ok(Some((Bytes::from(output), Some(pending))));
            }
        }
    })
}
