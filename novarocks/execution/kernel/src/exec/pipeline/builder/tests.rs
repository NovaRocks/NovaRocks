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

use super::*;
use crate::exec::operators::NoopSinkOperatorFactory;
use std::num::NonZeroUsize;

#[test]
fn pipeline_and_output_cursors_use_the_last_signed_id_once() {
    let mut cursor = i32::MAX as u32;
    assert_eq!(take_pipeline_id(&mut cursor).unwrap(), i32::MAX);
    assert!(take_pipeline_id(&mut cursor).is_err());
    assert_eq!(cursor, i32::MAX as u32 + 1);

    let mut graph = PipelineGraph {
        root_id: i32::MAX - 1,
        work_pages: WorkPages::ENGINE,
        shape: crate::runtime::task_measurements::PipelineShape::Serial,
        pipelines: vec![PipelinePlan {
            id: i32::MAX - 1,
            factories: vec![],
            dop: 1,
            needs_sink: true,
        }],
    };
    let output = || IndependentSinkPipeline {
        dop: NonZeroUsize::MIN,
        source: Box::new(NoopSinkOperatorFactory::new()),
        sink: Box::new(NoopSinkOperatorFactory::new()),
    };
    graph.append_output_pipelines(vec![output()]).unwrap();
    assert_eq!(graph.pipelines[1].id, i32::MAX);
    assert!(graph.append_output_pipelines(vec![output()]).is_err());
    assert_eq!(graph.pipelines.len(), 2);
}

#[test]
fn local_pipeline_width_respects_the_existing_physical_domains() {
    assert_eq!(
        MAX_PIPELINE_DOP,
        novarocks_physical_plan::MAX_PIPELINE_DOP as usize
    );
    assert_eq!(
        MAX_PARTITION_COUNT,
        novarocks_physical_plan::MAX_PARTITION_COUNT as usize
    );
    assert_eq!(
        positive_dop(MAX_PIPELINE_DOP as i32).unwrap(),
        MAX_PIPELINE_DOP
    );
    for invalid in [-1, 0, MAX_PIPELINE_DOP as i32 + 1] {
        assert!(positive_dop(invalid).is_err());
    }
}
