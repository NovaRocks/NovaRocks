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

//! Test-only HTTP over a private Unix socket. The separate operation grant
//! and Bearer checks still belong to each diagnostic route.
use super::ManagementWork;
use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use novarocks_dev_controls::liveness::BoundSocketFile;
use std::{os::unix::fs::MetadataExt, path::Path, thread::JoinHandle};
use tokio::{net::UnixListener, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

pub struct DiagnosticServer {
    stop: CancellationToken,
    join: Option<JoinHandle<Result<(), String>>>,
}

impl DiagnosticServer {
    #[expect(
        clippy::disallowed_methods,
        reason = "Join the private session socket before releasing its directory."
    )]
    pub fn start(path: &Path, router: Router, work: ManagementWork) -> Result<Self, String> {
        let parent = path.parent().ok_or("missing diagnostics directory")?;
        let directory = std::fs::symlink_metadata(parent).map_err(|e| e.to_string())?;
        if !directory.is_dir() || directory.mode() & 0o077 != 0 {
            return Err("diagnostic transport requires a private directory".into());
        }
        let uid = directory.uid();
        let listener = std::os::unix::net::UnixListener::bind(path)
            .map_err(|e| format!("bind private diagnostics: {e}"))?;
        let socket = BoundSocketFile::capture(path.to_owned()).map_err(|e| e.to_string())?;
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let join=std::thread::Builder::new().name("private-diagnostics".into()).spawn(move||{
            let result=runtime.block_on(async move{
                let listener=UnixListener::from_std(listener).map_err(|e|e.to_string())?;
                let mut clients=JoinSet::new();
                loop {
                    tokio::select!{
                        biased;
                        _=stopping.cancelled()=>break,
                        Some(result)=clients.join_next()=>{result.map_err(|e|e.to_string())?;},
                        connection=listener.accept()=>{
                            let (stream,_)=connection.map_err(|e|e.to_string())?;
                            if !stream.peer_cred().is_ok_and(|peer|peer.uid()==uid){continue;}
                            let router=router.clone();
                            clients.spawn(async move{
                                let service=hyper::service::service_fn(move|req:hyper::Request<hyper::body::Incoming>|router.clone().oneshot(req.map(axum::body::Body::new)));
                                let _=http1::Builder::new().serve_connection(TokioIo::new(stream),service).await;
                            });
                        }
                    }
                }
                clients.shutdown().await;
                work.close();
                work.wait().await;
                Ok(())
            });
            result.and(socket.remove().map_err(|e|e.to_string()))
        }).map_err(|e|e.to_string())?;
        Ok(Self {
            stop,
            join: Some(join),
        })
    }

    pub fn finished(&self) -> bool {
        self.join.as_ref().is_none_or(|join| join.is_finished())
    }
    fn close(&mut self) -> Result<(), String> {
        self.stop.cancel();
        match self.join.take() {
            Some(join) => join
                .join()
                .map_err(|_| "private diagnostics panicked".to_string())?,
            None => Ok(()),
        }
    }

    pub fn stop(mut self) -> Result<(), String> {
        self.close()
    }
}
impl Drop for DiagnosticServer {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
