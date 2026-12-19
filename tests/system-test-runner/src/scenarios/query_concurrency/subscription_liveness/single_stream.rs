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

//! Keep all stream resets inside one authenticated HTTP/2 connection.
//! The sibling and the recovered target stay open through both expirations.
use super::*;
use crate::scenarios::task_creation::{outcome, release_session};
use novarocks_proto::novarocks as proto;
use prost::Message;

struct Open {
    stream: Stream,
    tx: h2::SendStream<bytes::Bytes>,
    _rx: h2::RecvStream,
}

impl Open {
    fn start(
        context: &mut ScenarioContext,
        rt: &TokioRuntime,
        sender: &h2::client::SendRequest<bytes::Bytes>,
        session: &RawBackendSession,
        generation: u64,
    ) -> Result<Self> {
        let (tx, rx) = rt.block_on(async {
            tokio::time::timeout_at(session.original_deadline.into(), async {
                let mut ready = sender.clone().ready().await?;
                let request = http::Request::builder()
                    .method("POST")
                    .uri("/novarocks.WorkerService/SubscribeTaskStatus")
                    .header(http::header::CONTENT_TYPE, "application/grpc")
                    .header("te", "trailers")
                    .header(http::header::AUTHORIZATION, session.authorization.as_str())
                    .body(())?;
                let (response, mut tx) = ready.send_request(request, false)?;
                let bytes = proto::SubscribeTaskStatusRequest {
                    node_execution: Some(session.node_execution_under(session.coordinator, 1)),
                    generation,
                    resume_revision: 0,
                }
                .encode_to_vec();
                let mut frame = vec![0];
                frame.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
                frame.extend_from_slice(&bytes);
                tx.send_data(frame.into(), true)?;
                let response = response.await?;
                ensure!(
                    response.status().is_success()
                        && !response.headers().contains_key("grpc-status"),
                    "rejected stream: {:?}",
                    response.headers()
                );
                Ok::<_, anyhow::Error>((tx, response.into_body()))
            })
            .await?
        })?;
        let execution = format!("{}:{}:1", session.query_id.hi, session.query_id.lo);
        let stream = Stream::caught_up(
            context,
            session.index,
            session.backend.to_string(),
            execution,
            Some(generation),
        )?;
        Ok(Self {
            stream,
            tx,
            _rx: rx,
        })
    }

    fn reset(mut self) -> Stream {
        self.tx.send_reset(h2::Reason::CANCEL);
        self.stream
    }
}

fn release(session: &RawBackendSession, abandoned: bool) -> Result<()> {
    let ack = release_session(session)?;
    let (expected, cause) = if abandoned {
        (
            proto::ReleaseNodeExecutionOutcome::AlreadyTerminal,
            Some(proto::NodeExecutionAbortCause::Abandoned as i32),
        )
    } else {
        (proto::ReleaseNodeExecutionOutcome::Released, None)
    };
    ensure!(
        ack.outcome == expected as i32 && ack.termination_cause == cause,
        "release for {:?} expected {expected:?} with {cause:?}: {ack:?}",
        session.query_id
    );
    Ok(())
}

fn wait_until(context: &ScenarioContext, at: Instant) -> Result<()> {
    while let Some(left) = at.checked_duration_since(Instant::now()) {
        thread::sleep(left.min(context.remaining("observe original stream inactivity")?));
    }
    Ok(())
}

fn exercise(context: &mut ScenarioContext, sessions: &[RawBackendSession]) -> Result<()> {
    let rt = TokioRuntimeBuilder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let first = &sessions[0];
    let (sender, driver) = rt.block_on(async {
        tokio::time::timeout_at(first.original_deadline.into(), async {
            let io = first
                .connector
                .connect()
                .await
                .map_err(anyhow::Error::msg)?;
            let (sender, driver) = h2::client::handshake(io).await?;
            Ok::<_, anyhow::Error>((sender, tokio::spawn(driver)))
        })
        .await?
    })?;
    let result = (|| {
        let mut opened = sessions
            .iter()
            .map(|session| Open::start(context, &rt, &sender, session, 1))
            .collect::<Result<Vec<_>>>()?;
        let same_socket = |s: &Stream| {
            s.connection == opened[0].stream.connection
                && s.peer == opened[0].stream.peer
                && s.backend == opened[0].stream.backend
        };
        ensure!(
            opened.iter().all(|current| same_socket(&current.stream)),
            "sibling stream did not share the exact authenticated connection"
        );
        let old = opened.remove(0).reset();
        let recovered = Open::start(context, &rt, &sender, first, 2)?;
        old.await_exit(context)?;
        ensure!(
            old.connection == recovered.stream.connection && old.peer == recovered.stream.peer,
            "recovery changed connections"
        );
        let sibling = opened.remove(0);
        // Three independent orphans contrast no access, access followed by
        // release within the new window, and access followed by abandonment.
        let before = Instant::now();
        for stream in opened {
            stream.reset().await_exit(context)?;
        }
        let detached = Instant::now();
        wait_until(context, detached + A / 2)?;
        for session in &sessions[3..] {
            let header = session
                .creation_header
                .clone()
                .context("missing original header")?;
            let replay = session.apply_header(header, "single exact repeat during loss")?;
            ensure!(
                outcome(&replay)? == proto::TaskOperationOutcome::Idempotent,
                "refresh was not a valid access: {replay:?}"
            );
            context.action(format!(
                "valid access for {:?} after {:?}",
                session.query_id,
                before.elapsed()
            ));
        }
        let refreshed = Instant::now();
        ensure!(
            refreshed.duration_since(before) < A,
            "valid access missed original window"
        );
        wait_until(context, detached + A + A / 4)?;
        release(&sessions[2], true)?;
        release(&sessions[3], false)?;
        ensure!(
            before.elapsed() < A + A / 2,
            "early release missed the distinguishing interval"
        );
        wait_until(context, refreshed + A + A / 4)?;
        release(&sessions[4], true)?;
        let log = context.handle().be_log_contents(first.index)?;
        for current in [&sibling, &recovered] {
            ensure!(
                !current.stream.exited(&log)? && !driver.is_finished(),
                "current stream lost to sibling reset: {:?}",
                current.stream
            );
        }
        release(first, false)?;
        release(&sessions[1], false)?;
        for current in [sibling, recovered] {
            current.reset().await_exit(context)?;
        }
        context.action(format!("distinguished active sibling, recovered generation, expired and refreshed orphans on original {old:?}, elapsed {:?}",before.elapsed()));
        Ok(())
    })();
    drop(sender);
    driver.abort();
    let exit = rt.block_on(driver);
    ensure!(
        matches!(exit, Ok(Ok(()))) || matches!(exit,Err(ref e) if e.is_cancelled()),
        "single connection failed: {exit:?}"
    );
    result
}

pub(super) fn run(context: &mut ScenarioContext) -> Result<()> {
    let mut sessions = Vec::new();
    let result = (|| {
        for _ in 0..5 {
            sessions.push(RawBackendSession::establish(context, 0)?);
        }
        exercise(context, &sessions)
    })();
    if let Err(error) = result {
        let cleanup = sessions
            .iter()
            .filter_map(|s| release_session(s).err())
            .collect::<Vec<_>>();
        return Err(error.context(format!("single-stream cleanup errors: {cleanup:?}")));
    }
    Ok(())
}
