// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use arrow::{
    array::{Array, ArrayRef, Int64Array, StringArray},
    datatypes::DataType,
};
use novarocks_coordination::delivery::{
    ResultDelivery, ResultDeliveryDisposition, ResultRowCarrier, ResultSchema, testing,
};
use novarocks_coordination_types::QueryExecutionError;
use novarocks_execution_types::{AttemptId, QueryId};
use novarocks_execution_types::{QueryExecutionId, ResultPacketSequence};
use novarocks_result_types::{ClientRowProfile, RootOutputKind};
#[test]
fn immediate_query_result_retains_arrow_batches_without_execution_chunks() {
    let result = build_string_query_result(
        "Explain String",
        vec!["first".to_string(), "second".to_string()],
    )
    .expect("build immediate result");

    assert_eq!(result.columns.len(), 1);
    assert_eq!(result.columns[0].name(), "Explain String");
    assert_eq!(result.row_count(), 2);
    let values = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string output");
    assert_eq!(values.value(0), "first");
    assert_eq!(values.value(1), "second");
}

#[test]
fn generic_immediate_result_projection_preserves_typed_columns() {
    let result = build_arrow_query_result(
        vec![
            ResultField::new(
                "count",
                novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            ),
            ResultField::new(
                "active",
                novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
            ),
        ],
        vec![
            Arc::new(Int64Array::from(vec![3_i64])) as ArrayRef,
            Arc::new(arrow::array::BooleanArray::from(vec![Some(true)])) as ArrayRef,
        ],
    )
    .expect("build typed immediate result");

    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.batches[0].num_rows(), 1);
    assert_eq!(
        result.batches[0].schema().field(0).data_type(),
        &DataType::Int64
    );
    assert_eq!(
        result.batches[0].schema().field(1).data_type(),
        &DataType::Boolean
    );
}

#[test]
fn generic_immediate_result_projection_rejects_mismatched_columns_and_arrays() {
    let error = build_arrow_query_result(
        vec![ResultField::new(
            "count",
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        )],
        Vec::new(),
    )
    .expect_err("mismatched immediate result must fail");

    assert_eq!(error, "immediate result column and array counts must match");
}

fn execution_id(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(17, 23), AttemptId::new(attempt).unwrap()).unwrap()
}

fn result_schema() -> ResultSchema {
    ResultSchema::new(vec![ResultField::new(
        "value",
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )])
}

fn carrier() -> ResultRowCarrier {
    ResultRowCarrier::relayed(
        RootOutputKind::ClientRows,
        Some(
            ClientRowProfile::try_new(
                novarocks_result_types::RootProfileV1::SEGMENT_BYTES,
                novarocks_result_types::RootProfileV1::ROW_PAYLOAD_BYTES,
            )
            .unwrap(),
        ),
    )
    .unwrap()
}

#[tokio::test]
async fn process_limit_interrupts_result_delivery_with_the_original_task_fact() {
    let id = execution_id(3);
    let (transport, schema_receipt, failure_sender, mut stream) =
        testing::channel(id.query_id(), result_schema(), carrier(), 1).unwrap();
    stream.begin_schema().unwrap().complete();
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );
    let (eof, receipt) = testing::end(id, ResultPacketSequence::new(0));
    let slot = transport.reserve_owned().await.unwrap();
    transport.enqueue(slot, ResultDelivery::End(eof));
    let input = crate::execution_error::boundary_tests::selected_process_limit(id, Some(17 << 30));
    failure_sender.send_replace(Some(QueryExecutionError::from_execution(input.clone())));
    let error = match stream.next().await {
        Err(error) => error,
        Ok(_) => panic!("the selected failure must interrupt the pending EOF"),
    };
    assert_eq!(error.execution_failure(), Some(&input));
    assert_eq!(receipt.await.unwrap(), ResultDeliveryDisposition::Dropped);
    assert!(stream.next().await.unwrap().is_none());
}
