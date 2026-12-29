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

//! Hold the final row behind a server lock. Observe transport closure before
//! releasing the lock; awaiting another query alone cannot detect a drain.
use super::{ControlFlow, Duration, Endpoint, ReadEnd, Result, ensure, query};
use anyhow::{Context, bail};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    BeforeRows,
    BetweenRows,
    Limit,
}

async fn relay(listener: TcpListener, port: u16) -> Result<usize> {
    let (mut client, _) = listener.accept().await?;
    let mut remote = TcpStream::connect(("127.0.0.1", port)).await?;
    let (mut down_read, mut down_write) = client.split();
    let (mut up_read, mut up_write) = remote.split();
    let mut received = 0;
    let upload = tokio::io::copy(&mut down_read, &mut up_write);
    tokio::pin!(upload);
    let mut buf = [0u8; 16384];
    loop {
        tokio::select! {
            result = &mut upload => {
                if let Err(error) = result {
                    ensure!(error.kind()==std::io::ErrorKind::ConnectionReset,"client read failed: {error}");
                }
                return Ok(received);
            },
            result = up_read.read(&mut buf) => {
                let n = result?;
                ensure!(n>0,"server closed before the client");
                down_write.write_all(&buf[..n]).await?;
                received+=n;
            }
        }
    }
}

async fn wait_for_lock(endpoint: &Endpoint, id: u32) -> Result<()> {
    loop {
        let status = query(
            endpoint,
            &format!("SELECT STATE FROM information_schema.PROCESSLIST WHERE ID={id}"),
            vec![],
        )
        .await?;
        let row = status
            .first()
            .context("operation disappeared before cancellation")?;
        if row
            .get::<String, _>(0)
            .is_some_and(|s| s.eq_ignore_ascii_case("User lock"))
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn interrupt(endpoint: &Endpoint, stop: Stop, lock: &str) -> Result<u32> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let mut client = endpoint.clone();
    client.port = listener.local_addr()?.port();
    let run = async {
        let mut read = client.read().await?;
        let id = read.connection_id();
        let prefix = if stop == Stop::BeforeRows {
            ""
        } else {
            "SELECT REPEAT('a',131072) UNION ALL "
        };
        let sql = format!("{prefix}SELECT IF(GET_LOCK('{lock}',60),REPEAT('b',1048576),'timeout')");
        let mut rows = 0;
        let first = Notify::new();
        {
            let stream = read.stream(&sql, vec![], async |row| {
                rows += 1;
                assert_eq!(row.get::<Vec<u8>, _>(0).unwrap().len(), 131072);
                first.notify_one();
                if stop == Stop::Limit {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            });
            if stop == Stop::Limit {
                ensure!(stream.await? == ReadEnd::Stopped);
            } else {
                let cancel = async {
                    if stop == Stop::BetweenRows {
                        first.notified().await;
                    }
                    wait_for_lock(endpoint, id).await
                };
                tokio::select! {
                    end=stream=>bail!("unexpected stream termination {end:?}"),
                    result=cancel=>result?,
                }
            }
        }
        ensure!(rows == usize::from(stop != Stop::BeforeRows));
        Ok::<_, anyhow::Error>(id)
    };
    let (bytes, id) = tokio::try_join!(relay(listener, endpoint.port), run)?;
    ensure!(bytes < 1048576, "delayed result was drained");
    println!("{stop:?} client disconnected, received {bytes} bytes before unlock, connection {id}");
    Ok(id)
}

pub(super) async fn verify(endpoint: &Endpoint) -> Result<()> {
    for stop in [Stop::BeforeRows, Stop::BetweenRows, Stop::Limit] {
        let lock = format!("nr_{}", uuid::Uuid::now_v7().simple());
        let held = Notify::new();
        let release = Notify::new();
        let holder = async {
            let end = endpoint
                .read()
                .await?
                .stream(
                    &format!("SELECT GET_LOCK('{lock}',0)"),
                    vec![],
                    async |row| {
                        assert_eq!(row.get::<u8, _>(0), Some(1));
                        held.notify_one();
                        release.notified().await;
                        ControlFlow::Continue(())
                    },
                )
                .await?;
            ensure!(end == ReadEnd::Eof);
            Ok::<_, anyhow::Error>(())
        };
        let cancel = async {
            held.notified().await;
            let id =
                tokio::time::timeout(Duration::from_secs(15), interrupt(endpoint, stop, &lock))
                    .await
                    .context("client did not close before unlock")??;
            release.notify_one();
            Ok::<_, anyhow::Error>(id)
        };
        let (_, id) = tokio::try_join!(holder, cancel)?;
        loop {
            let rows = query(
                endpoint,
                &format!("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID={id}"),
                vec![],
            )
            .await?;
            if rows[0].get::<u64, _>(0) == Some(0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let fresh = query(endpoint, "SELECT CONNECTION_ID(),42", vec![]).await?;
        ensure!(
            fresh.len() == 1
                && fresh[0].get::<u32, _>(0) != Some(id)
                && fresh[0].get::<i32, _>(1) == Some(42)
        );
        println!("{stop:?} server session {id} ended, next query {fresh:?}");
    }
    Ok(())
}
