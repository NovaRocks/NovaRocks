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

//! Reuse a single role installation across statements. Keep the direct
//! catalog out of the Alluxio counters of the managed catalog.
use super::*;
use crate::scenarios::{result_delivery_support::metric, rpc_ingress::read_worker_metrics};

fn sample(context: &mut ScenarioContext, catalog: &str) -> Result<Vec<(u64, u64, u64)>> {
    let mut output = Vec::new();
    for be in 0..context.handle().runtime().be.len() {
        let rows = read_worker_metrics(context, be)?;
        let read = |name: &str, key: &str, kind: &str| -> Result<u64> {
            let labels = [("manager", "alluxio"), ("catalog", catalog), (key, kind)];
            if rows.iter().any(|r| {
                r["tags"]["metric"] == name && labels.iter().all(|(k, v)| r["tags"][*k] == *v)
            }) {
                metric(&rows, name, &labels)
            } else {
                Ok(0)
            }
        };
        let sample = (
            read("novarocks_file_system_cache_bytes", "kind", "cache")?,
            read("novarocks_file_system_cache_bytes", "kind", "external")?,
            read("novarocks_file_system_cache_operations", "outcome", "hit")?,
        );
        context.action(format!(
            "Paimon {catalog} BE[{be}] cache/external/hits {sample:?}"
        ));
        output.push(sample);
    }
    Ok(output)
}

pub(super) fn verify(context: &mut ScenarioContext, control: &mut SqlSession) -> Result<()> {
    let mut scan = |catalog: &str| -> Result<()> {
        let rows = control
            .execute(format!(
                "SELECT id FROM {catalog}.fixture.split_scale ORDER BY id"
            ))
            .and_then(paimon_integer_rows)?;
        ensure!(
            rows.into_iter().eq(0..4096),
            "wrong Paimon cache control answer"
        );
        Ok(())
    };
    scan("paimon_direct")?;
    ensure!(
        sample(context, "paimon_direct")?
            .iter()
            .all(|s| s.0 == 0 && s.2 == 0),
        "direct read used shared pages"
    );
    let name = "paimon_read_data";
    let start = sample(context, name)?;
    scan(name)?;
    let cold = sample(context, name)?;
    ensure!(
        cold.iter()
            .zip(&start)
            .any(|(after, before)| after.1 > before.1),
        "cold scan did not populate pages"
    );
    scan(name)?;
    let hot = sample(context, name)?;
    ensure!(
        hot.iter()
            .zip(cold.iter().zip(start))
            .any(|(next, (first, initial))| first.1 > initial.1
                && next.0 > first.0
                && next.2 > first.2),
        "no worker reused pages across statements"
    );
    Ok(())
}
