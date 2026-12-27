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

//! Development-only observation. The regular Gateway case requests no grants.
use super::{super::role_startup, deployment::Deployment};
use crate::scenario::ScenarioContext;
use anyhow::Result;

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    d.invoke("startup.py", &["start"], cx.deadline())?;
    role_startup::observe_coordinator(cx, &|port, starting| {
        d.invoke(
            "startup.py",
            &[
                if starting { "pending" } else { "ready" },
                &port.to_string(),
            ],
            cx.deadline(),
        )
    })?;
    cx.action("Gateway INFO_API observed the held and ready coordinator");
    Ok(())
}
