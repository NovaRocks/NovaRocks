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

//! Post-admission unary root encoding and physical DATA ownership.
//!
//! This helper installs no RPC. Its caller must own bounded pre-decode
//! lane/stream/request/header/future resources. Closed and refused routes use
//! that control capacity. Tonic allocates the encoding backing as transport
//! headroom. The response body and H2 DATA aliases keep the original Root
//! delivery and metadata owner until their actual exit.

use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use bytes::{Buf, BufMut, Bytes};
use hyper::body::{Body, Frame, SizeHint};
use novarocks_execution_types::root_result::{RootReadOutcome, RootReadResponse, RootResultReply};
use novarocks_proto::novarocks as wire;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::resource_preflight::{
    ROOT_READ_PROTOBUF_MAX_BYTES, ROOT_REPLY_PROTOBUF_MAX_BYTES, check_root_result_read,
    check_root_result_reply_sizes,
};
use novarocks_rpc_codec::root_result::transport::{decode_read, encode_reply, encode_response};
use prost::Message;
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http;
use tonic::server::UnaryService;
use tonic::{Code, Request, Response, Status};

use crate::root_result_reader::{RpcRootReadResponse, RpcRootResultReader, RpcRootSendOwnership};

const GRPC_PREFIX: usize = 5;
const ROOT_READ_FRAME_MAX_BYTES: usize = ROOT_READ_PROTOBUF_MAX_BYTES + GRPC_PREFIX;
#[cfg(test)]
const ROOT_CONTROL_FRAME_MAX_BYTES: usize =
    novarocks_rpc_codec::resource_preflight::ROOT_REPLY_ENVELOPE_MAX_BYTES + GRPC_PREFIX;
#[cfg(test)]
const ROOT_DATA_FRAME_MAX_BYTES: usize = ROOT_REPLY_PROTOBUF_MAX_BYTES + GRPC_PREFIX;

struct OwnedWireReply {
    // The DTO (including the original offered alias) exits before its owner.
    message: wire::FetchRootResultResponse,
    _ownership: Option<RpcRootSendOwnership>,
}

// Design: ADR-0277 (docs/adr/ADR-0277-third-party-encoding-buffers-use-transport-headroom.md)
#[derive(Clone, Copy)]
enum RootFrameEncoding {
    Ready {
        protobuf_bytes: usize,
        framed_bytes: usize,
    },
    Empty,
    Oversized,
}

impl RootFrameEncoding {
    fn for_reply(message: &wire::FetchRootResultResponse) -> Self {
        let body_bytes = match &message.result {
            Some(wire::fetch_root_result_response::Result::Reply(wire::RootReadReceipt {
                outcome: Some(wire::root_read_receipt::Outcome::Data(data)),
                ..
            })) => data.body.len(),
            _ => 0,
        };
        let protobuf_bytes = message.encoded_len();
        if protobuf_bytes == 0 {
            return Self::Empty;
        }
        if check_root_result_reply_sizes(protobuf_bytes, body_bytes).is_err() {
            return Self::Oversized;
        }
        Self::Ready {
            protobuf_bytes,
            framed_bytes: protobuf_bytes + GRPC_PREFIX,
        }
    }

    fn allocation_bytes(self) -> usize {
        match self {
            Self::Ready { framed_bytes, .. } => framed_bytes,
            Self::Empty | Self::Oversized => GRPC_PREFIX,
        }
    }

    fn protobuf_bytes(self) -> Result<usize, Status> {
        match self {
            Self::Ready { protobuf_bytes, .. } => Ok(protobuf_bytes),
            Self::Empty => Err(Status::internal("empty root reply protobuf")),
            Self::Oversized => Err(Status::resource_exhausted(
                "root reply exceeds fixed send envelope",
            )),
        }
    }
}

struct RootReplyHandoff {
    encoding: RootFrameEncoding,
    ownership: Option<RpcRootSendOwnership>,
}

/// Root-owned reply metadata covers the DATA wrapper and the DTO's backend UUID.
/// Tonic owns its encoding body, shared header and byte backing.
pub fn rpc_root_unary_metadata_bytes() -> usize {
    novarocks_worker::guarded_bytes::owner_wrapper_bytes::<Bytes, RpcRootSendOwnership>()
        .checked_add(16)
        .expect("fixed root unary metadata fits usize")
}

/// Actual Tonic unary decode/call/encode, followed in the same poll by a
/// concrete body handoff. No await can expose the intermediate BoxBody after
/// the admitted service returns. The finite lane owner is supplied by the
/// eventual listener, not manufactured from a late root admission here.
pub async fn root_result_unary<B>(
    reader: &RpcRootResultReader,
    request: http::Request<B>,
) -> http::Response<RpcRootUnaryBody>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send,
{
    let handoff = Mutex::new(None);
    // Pin the Darwin lazy mutex allocation before giving shared references
    // to codec/service. This pre-admission allocation belongs to the lane.
    drop(handoff.lock().expect("root unary handoff lock"));
    let codec = RootCodec { handoff: &handoff };
    let service = RootService {
        reader,
        handoff: &handoff,
    };
    // No compression is enabled: there is one independently allocated
    // encoder buffer, not an additional uncompression buffer or reencode.
    let mut grpc = tonic::server::Grpc::new(codec)
        .max_decoding_message_size(ROOT_READ_PROTOBUF_MAX_BYTES)
        .max_encoding_message_size(ROOT_REPLY_PROTOBUF_MAX_BYTES);
    let response = grpc.unary(service, request).await;
    let ownership = handoff
        .lock()
        .expect("root unary handoff lock")
        .take()
        .and_then(|handoff| handoff.ownership);
    let (parts, inner) = response.into_parts();
    http::Response::from_parts(
        parts,
        RpcRootUnaryBody {
            inner,
            ownership,
            emitted_data: false,
        },
    )
}

struct RootService<'a> {
    reader: &'a RpcRootResultReader,
    handoff: &'a Mutex<Option<RootReplyHandoff>>,
}
impl<'a> UnaryService<wire::FetchRootResultRequest> for RootService<'a> {
    type Response = OwnedWireReply;
    // This finite future allocation precedes read admission and is part of
    // the caller's lane/stream inventory, not the root's later metadata.
    type Future =
        Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send + 'a>>;

    fn call(&mut self, request: Request<wire::FetchRootResultRequest>) -> Self::Future {
        let reader = self.reader;
        let handoff = self.handoff;
        Box::pin(async move {
            let read = decode_read(request.get_ref(), FieldPath::root("root_read"))
                .map_err(|_| Status::new(Code::InvalidArgument, "invalid frozen root read"))?;
            let (message, ownership) = match reader
                .read_with_transport_metadata(&read, rpc_root_unary_metadata_bytes())
                .await
            {
                RpcRootReadResponse::Owned(reply) => {
                    let ownership = reply.ownership();
                    let message = ownership
                        .run_owned(|| encode_reply(reply.reply()))
                        .map_err(|_| Status::internal("root reply memory binding failed"))?
                        .map_err(|_| Status::new(Code::Internal, "invalid owned root reply"))?;
                    (message, Some(ownership))
                }
                RpcRootReadResponse::AwaitTerminalControl { accepted_consumed } => {
                    let message = encode_reply(&RootResultReply {
                        root_task: read.root_task(),
                        profile: read.profile(),
                        kind: read.kind(),
                        accepted_consumed,
                        outcome: RootReadOutcome::AwaitTerminalControl,
                    })
                    .map_err(|_| Status::new(Code::Internal, "invalid sealed root reply"))?;
                    (message, None)
                }
                RpcRootReadResponse::Deferred(reason) => {
                    let message = encode_response(&RootReadResponse::Deferred(reason))
                        .map_err(|_| Status::internal("invalid root deferral projection"))?;
                    (message, None)
                }
                RpcRootReadResponse::Refused(reason) => {
                    let message = encode_response(&RootReadResponse::Refused(reason))
                        .map_err(|_| Status::internal("invalid root refusal projection"))?;
                    (message, None)
                }
            };
            // Projection follows the same metadata pregrant. Publish the
            // strong handoff before returning Ready to Tonic's map_response,
            // which allocates its encoding buffer before the first body poll.
            *handoff.lock().expect("root unary handoff lock") = Some(RootReplyHandoff {
                encoding: RootFrameEncoding::for_reply(&message),
                ownership: ownership.clone(),
            });
            Ok(Response::new(OwnedWireReply {
                message,
                _ownership: ownership,
            }))
        })
    }
}

struct RootCodec<'a> {
    handoff: &'a Mutex<Option<RootReplyHandoff>>,
}
impl Codec for RootCodec<'_> {
    type Encode = OwnedWireReply;
    type Decode = wire::FetchRootResultRequest;
    type Encoder = RootEncoder;
    type Decoder = RootDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        // Tonic 0.12.3 calls codec.encoder() before EncodedBytes::new.
        let handoff = self.handoff.lock().expect("root unary handoff lock");
        let reply = handoff
            .as_ref()
            .expect("successful root unary reply handoff");
        RootEncoder {
            encoding: reply.encoding,
            _ownership: reply.ownership.clone(),
        }
    }
    fn decoder(&mut self) -> Self::Decoder {
        RootDecoder
    }
}
struct RootDecoder;
impl Decoder for RootDecoder {
    type Item = wire::FetchRootResultRequest;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let raw = src.chunk();
        if raw.len() != src.remaining() {
            return Err(Status::internal(
                "root request decode buffer is not contiguous",
            ));
        }
        check_root_result_read(raw).map_err(|error| Status::invalid_argument(error.to_string()))?;
        Message::decode(src)
            .map(Some)
            .map_err(|_| Status::new(Code::InvalidArgument, "invalid root read protobuf"))
    }
    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::new(ROOT_READ_FRAME_MAX_BYTES, ROOT_READ_FRAME_MAX_BYTES)
    }
}
struct RootEncoder {
    encoding: RootFrameEncoding,
    _ownership: Option<RpcRootSendOwnership>,
}
impl Encoder for RootEncoder {
    type Item = OwnedWireReply;
    type Error = Status;
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        let protobuf_bytes = self.encoding.protobuf_bytes()?;
        // remaining_mut reports the growable bound, not actual capacity.
        // The single unary item has already consumed the five-byte prefix;
        // only a nonempty reply can inspect the preallocated remainder.
        if dst.chunk_mut().len() < protobuf_bytes {
            return Err(Status::new(
                Code::Internal,
                "root encoder lost its preallocated backing",
            ));
        }
        item.message
            .encode(dst)
            .map_err(|_| Status::new(Code::Internal, "root protobuf encoding failed"))
    }
    fn buffer_settings(&self) -> BufferSettings {
        let framed_bytes = self.encoding.allocation_bytes();
        #[cfg(test)]
        tests::arm_prefix_probe(framed_bytes);
        BufferSettings::new(framed_bytes, framed_bytes)
    }
}

/// Keep this concrete value through the framework's body handoff. Field
/// order drops Tonic's inner Box/buffer before the independent send owner.
/// Every owned DATA frame retains that owner through all Bytes slices.
pub struct RpcRootUnaryBody {
    inner: tonic::body::BoxBody,
    ownership: Option<RpcRootSendOwnership>,
    emitted_data: bool,
}
impl Body for RpcRootUnaryBody {
    type Data = Bytes;
    type Error = Status;
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                Ok(data) => {
                    if this.emitted_data {
                        return Poll::Ready(Some(Err(Status::new(
                            Code::Internal,
                            "root unary emitted multiple DATA backings",
                        ))));
                    }
                    this.emitted_data = true;
                    let data = if let Some(owner) = &this.ownership {
                        owner
                            .run_owned(|| {
                                novarocks_worker::guarded_bytes::bytes_with_exit_guard(
                                    data,
                                    owner.clone(),
                                )
                            })
                            .map_err(|_| {
                                Status::internal("root DATA wrapper memory binding failed")
                            })?
                    } else {
                        data
                    };
                    Poll::Ready(Some(Ok(Frame::data(data))))
                }
                Err(frame) => Poll::Ready(Some(Ok(frame))),
            },
            result => result,
        }
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::future::{Ready, poll_fn, ready};

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum PrefixBacking {
        Disabled,
        WaitingForSettings,
        WaitingForBacking,
        Live(usize),
        Exited,
        Grew,
    }

    // Tonic creates the backing immediately after asking for BufferSettings.
    // Follow that address through polling even when error handling allocates
    // other values of the same size.
    thread_local! {
        static PREFIX_BACKING: Cell<PrefixBacking> = const { Cell::new(PrefixBacking::Disabled) };
    }

    pub(super) fn arm_prefix_probe(framed_bytes: usize) {
        PREFIX_BACKING.with(|backing| {
            if backing.get() == PrefixBacking::WaitingForSettings && framed_bytes == GRPC_PREFIX {
                backing.set(PrefixBacking::WaitingForBacking);
            }
        });
    }

    struct PrefixAllocationProbe;

    #[global_allocator]
    static ALLOCATOR: AttributingAllocator<PrefixAllocationProbe> =
        AttributingAllocator::new(PrefixAllocationProbe);

    unsafe impl GlobalAlloc for PrefixAllocationProbe {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let pointer = unsafe { System.alloc(layout) };
            if layout.size() == GRPC_PREFIX && !pointer.is_null() {
                let _ = PREFIX_BACKING.try_with(|backing| {
                    if backing.get() == PrefixBacking::WaitingForBacking {
                        backing.set(PrefixBacking::Live(pointer as usize));
                    }
                });
            }
            pointer
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            let _ = PREFIX_BACKING.try_with(|backing| {
                if backing.get() == PrefixBacking::Live(pointer as usize) {
                    backing.set(PrefixBacking::Exited);
                }
            });
            unsafe { System.dealloc(pointer, layout) };
        }

        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let _ = PREFIX_BACKING.try_with(|backing| {
                if backing.get() == PrefixBacking::Live(pointer as usize) {
                    backing.set(PrefixBacking::Grew);
                }
            });
            unsafe { System.realloc(pointer, layout, size) }
        }
    }

    fn data_message(body_bytes: usize) -> wire::FetchRootResultResponse {
        wire::FetchRootResultResponse {
            result: Some(wire::fetch_root_result_response::Result::Reply(
                wire::RootReadReceipt {
                    outcome: Some(wire::root_read_receipt::Outcome::Data(
                        novarocks_proto::result::RootData {
                            body: Bytes::from(vec![0; body_bytes]),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    fn control_message(detail_bytes: usize) -> wire::FetchRootResultResponse {
        wire::FetchRootResultResponse {
            result: Some(wire::fetch_root_result_response::Result::Refused(
                wire::RootReadRefusal {
                    safe_detail: "x".repeat(detail_bytes),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    // Fill the raw envelope with a wire-only identity payload. A real
    // response's identity is always 16 bytes; this fixture tests framing
    // independently of validation by the typed domain.
    fn frame_at_limit(body_bytes: usize, framed_bytes: usize) -> wire::FetchRootResultResponse {
        let mut message = if body_bytes == 0 {
            control_message(512)
        } else {
            data_message(body_bytes)
        };
        let seed = framed_bytes - message.encoded_len() - GRPC_PREFIX - 16;
        let identity = |bytes| wire::TaskIdentity {
            worker_process_id: Some(wire::WorkerProcessId {
                value: vec![0; bytes],
            }),
            ..Default::default()
        };
        message.root_task = Some(identity(seed));
        let framed_seed = message.encoded_len() + GRPC_PREFIX;
        message.root_task = Some(identity(seed + (framed_bytes - framed_seed)));
        assert_eq!(message.encoded_len() + GRPC_PREFIX, framed_bytes);
        message
    }

    struct SyntheticReply(Option<OwnedWireReply>);

    impl UnaryService<wire::FetchRootResultRequest> for SyntheticReply {
        type Response = OwnedWireReply;
        type Future = Ready<Result<Response<Self::Response>, Status>>;

        fn call(&mut self, _: Request<wire::FetchRootResultRequest>) -> Self::Future {
            ready(Ok(Response::new(self.0.take().unwrap())))
        }
    }

    async fn encode_synthetic(
        message: wire::FetchRootResultResponse,
        encoding: RootFrameEncoding,
    ) -> tonic::body::BoxBody {
        let handoff = Mutex::new(Some(RootReplyHandoff {
            encoding,
            ownership: None,
        }));
        let mut grpc = tonic::server::Grpc::new(RootCodec { handoff: &handoff })
            .max_encoding_message_size(ROOT_REPLY_PROTOBUF_MAX_BYTES);
        // The synthetic service supplies the reply independent of the request.
        let request = http::Request::new(axum::body::Body::from(Bytes::from_static(
            &[0; GRPC_PREFIX],
        )));
        let reply = SyntheticReply(Some(OwnedWireReply {
            message,
            _ownership: None,
        }));
        grpc.unary(reply, request).await.into_body()
    }

    #[tokio::test]
    async fn exact_data_and_control_limits_encode_and_oversize_keeps_tonic_trailers() {
        use novarocks_result_types::RootProfileV1;
        for (body_bytes, max_bytes) in [
            (RootProfileV1::SEGMENT_BYTES, ROOT_DATA_FRAME_MAX_BYTES),
            (0, ROOT_CONTROL_FRAME_MAX_BYTES),
        ] {
            let message = frame_at_limit(body_bytes, max_bytes);
            let encoding = RootFrameEncoding::for_reply(&message);
            assert_eq!(encoding.allocation_bytes(), max_bytes);
            let mut body = encode_synthetic(message, encoding).await;
            let data = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap();
            assert_eq!(data.len(), max_bytes);
            let trailers = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .unwrap()
                .unwrap()
                .into_trailers()
                .unwrap();
            assert_eq!(trailers["grpc-status"], "0");

            assert_tonic_rejection(
                frame_at_limit(body_bytes, max_bytes + 1),
                Code::ResourceExhausted,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn oversized_data_is_rejected_even_when_the_total_fits_the_grpc_envelope() {
        let message = data_message(novarocks_result_types::RootProfileV1::SEGMENT_BYTES + 1);
        assert!(message.encoded_len() < ROOT_REPLY_PROTOBUF_MAX_BYTES);
        assert_tonic_rejection(message, Code::ResourceExhausted).await;
    }

    async fn assert_tonic_rejection(message: wire::FetchRootResultResponse, local_code: Code) {
        let encoding = RootFrameEncoding::for_reply(&message);
        assert_eq!(encoding.protobuf_bytes().unwrap_err().code(), local_code);
        assert_eq!(encoding.allocation_bytes(), GRPC_PREFIX);
        PREFIX_BACKING.with(|backing| backing.set(PrefixBacking::WaitingForSettings));
        let mut body = encode_synthetic(message, encoding).await;
        assert!(matches!(
            PREFIX_BACKING.with(Cell::get),
            PrefixBacking::Live(_)
        ));
        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        let final_backing = PREFIX_BACKING.with(|backing| backing.replace(PrefixBacking::Disabled));
        assert!(
            matches!(
                final_backing,
                PrefixBacking::Live(_) | PrefixBacking::Exited
            ),
            "prefix backing changed during encoding: {final_backing:?}"
        );
        let trailers = frame
            .unwrap()
            .unwrap()
            .into_trailers()
            .expect("no DATA on error");
        assert_eq!(trailers["grpc-status"], "13");
        assert!(body.is_end_stream());
    }

    #[tokio::test]
    async fn empty_protobuf_never_grows_the_prefix_only_backing() {
        assert_tonic_rejection(wire::FetchRootResultResponse::default(), Code::Internal).await;
    }
}
