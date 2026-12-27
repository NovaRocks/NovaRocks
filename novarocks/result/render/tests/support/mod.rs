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

mod json_value;

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_result_types::{
    ClientRenderSchema, RenderColumn, RenderField, RenderPresentation as P, RenderType as N,
};

pub(super) use json_value::json_value;

pub(super) fn prepare(
    array: ArrayRef,
    render: RenderField,
) -> (Arc<ClientRenderSchema>, RecordBatch) {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "v",
            array.data_type().clone(),
            true,
        )])),
        vec![array],
    )
    .unwrap();
    let schema = Arc::new(
        ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: false,
                    number: false,
                },
            ),
            vec![RenderColumn {
                source_ordinal: 0,
                source_slot: None,
                name: "v".into(),
                field: render,
            }],
            1,
        )
        .unwrap(),
    );
    (schema, batch)
}

pub(super) fn f(n: N, p: P) -> RenderField {
    RenderField {
        render_type: n,
        presentation: p,
        nullable: true,
    }
}
