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

//! The process boundary for irrecoverable shared failures. Query failures stay local.

use novarocks_observation_markers::PROCESS_STOP;
use std::io::Write;

#[derive(Clone, Copy, Debug)]
pub enum Category {
    SharedCorruption,
    FatalConfiguration,
    OutOfMemory,
}

impl Category {
    pub const fn label(self) -> &'static str {
        match self {
            Self::SharedCorruption => "shared_corruption",
            Self::FatalConfiguration => "fatal_configuration",
            Self::OutOfMemory => "out_of_memory",
        }
    }
}

/// Startup and allocator failures retain their native exit paths. Only shared
/// corruption can reach this boundary from a running query host.
#[cold]
#[track_caller]
pub fn stop(category: Category, component: &'static str, detail: &str) -> ! {
    let category = category.label();
    let _ = std::panic::catch_unwind(|| {
        tracing::error!("{PROCESS_STOP} category={category} component={component} detail={detail}");
    });
    // Keep a synchronous last diagnostic even if tracing is not installed.
    let mut stderr = std::io::stderr().lock();
    let _ = writeln!(
        stderr,
        "{PROCESS_STOP} category={category} component={component} detail={detail}"
    );
    let _ = stderr.flush();
    std::process::abort()
}
