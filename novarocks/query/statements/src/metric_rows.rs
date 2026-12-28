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

//! Statement-owned Arrow columns reserved before a table procedure takes effect.
use crate::api::{
    LocalResultBuffer, LocalResultProducer, LocalUtf8Column, OwnedLocalResult, PreparedLocalArrays,
    PreparedLocalArrow,
};
use arrow::array::{Int64Array, StringArray};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::DataType;
use novarocks_coordination::delivery::ResultField as QueryResultColumn;

use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_query_results::ResultPayloadBytes;
use std::{alloc::Layout, sync::Arc};

#[derive(Clone, Copy)]
pub enum MetricLayout {
    Required,
    OptionalRows,
    NullableZeros,
    NullableUnset,
}
/// Storage for the original guarded operation's output before its first
/// effect. Final counts fill the prepared slots and reuse the declaration.
pub struct PreparedMetricRows {
    names: StringArray,
    // Kept until the first table contributes rows, including an all-zero report.
    empty: Option<(StringArray, Int64Array)>,
    values: LocalResultBuffer<i64>,
    values_owner: PreparedLocalArrow<i64>,
    validity: Option<(LocalResultBuffer<u8>, PreparedLocalArrow<u8>)>,
    local: PreparedLocalArrays,
    // Held while Product projects source u64 counts through ProcedureMetrics.
    conversion: Option<ResultPayloadBytes>,
}

impl PreparedMetricRows {
    pub fn prepare(
        producer: LocalResultProducer,
        names: &[&'static str],
        layout: MetricLayout,
    ) -> Result<Self, QueryServiceError> {
        let rows = names.len();
        let nullable = matches!(
            layout,
            MetricLayout::NullableZeros | MetricLayout::NullableUnset
        );
        let backing = producer.reserve_result_layout(&[
            ("metric_name", Layout::new::<StringArray>()),
            ("metric_value", Layout::new::<Int64Array>()),
        ])?;
        let optional_rows = matches!(layout, MetricLayout::OptionalRows);
        let conversion = if optional_rows {
            let layout = Layout::array::<(&'static str, i64)>(rows)
                .map_err(|_| report_error("maintenance metric conversion layout overflows"))?;
            Some(producer.reserve(layout.size())?)
        } else {
            None
        };
        let mut data = LocalResultBuffer::new();
        data.reserve_exact(&producer, names.iter().map(|name| name.len()).sum())?;
        let mut offsets = LocalResultBuffer::<i32>::new();
        offsets.reserve_exact(&producer, rows + 1)?;
        offsets.extend(&producer, &[0])?;
        for name in names {
            data.extend(&producer, name.as_bytes())?;
            let end = i32::try_from(data.len())
                .map_err(|_| report_error("maintenance metric name offset overflows"))?;
            offsets.extend(&producer, &[end])?;
        }
        let names = StringArray::new(
            OffsetBuffer::new(ScalarBuffer::from(offsets.into_arrow(&producer)?)),
            data.into_arrow(&producer)?,
            None,
        );
        let mut values = LocalResultBuffer::new();
        values.reserve_exact(&producer, rows)?;
        for _ in 0..rows {
            values.extend(&producer, &[0])?;
        }
        let values_owner = values.prepare_arrow(&producer)?;
        let validity = if nullable {
            let mut bitmap = LocalResultBuffer::new();

            let bytes = rows.div_ceil(8);
            bitmap.reserve_exact(&producer, bytes)?;
            for byte in 0..bytes {
                let bits = (rows - byte * 8).min(8);
                let initial = if matches!(layout, MetricLayout::NullableZeros) {
                    u8::MAX >> (8 - bits)
                } else {
                    0
                };
                bitmap.extend(&producer, &[initial])?;
            }
            let owner = bitmap.prepare_arrow(&producer)?;
            Some((bitmap, owner))
        } else {
            None
        };
        let empty = if optional_rows {
            let names = LocalUtf8Column::new(&producer, 0, false)?.finish(&producer)?;
            let values = Int64Array::new(ScalarBuffer::from(Vec::<i64>::new()), None);
            Some((names, values))
        } else {
            None
        };
        let local = producer.prepare_arrays(
            vec![
                column("metric_name", DataType::Utf8, false),
                column("metric_value", DataType::Int64, nullable),
            ],
            backing,
        )?;
        Ok(Self {
            names,
            empty,
            values,
            values_owner,
            validity,
            local,

            conversion,
        })
    }

    pub fn values(&mut self) -> (&mut [i64], Option<&mut [u8]>) {
        (
            self.values.as_mut_slice(),
            self.validity.as_mut().map(|(b, _)| b.as_mut_slice()),
        )
    }
    pub fn include_rows(&mut self) {
        self.empty = None;
    }
    pub fn finish(mut self) -> Result<OwnedLocalResult, QueryServiceError> {
        drop(self.conversion.take());
        if let Some((names, values)) = self.empty {
            drop((self.names, self.values, self.values_owner));
            return self.local.finish(vec![Arc::new(names), Arc::new(values)]);
        }
        let producer = self.local.producer();
        let rows = self.values.len();
        let values = self
            .values
            .into_prepared_arrow(producer, self.values_owner)?;
        let validity = match self.validity {
            Some((bitmap, owner)) => Some(NullBuffer::new(BooleanBuffer::new(
                bitmap.into_prepared_arrow(producer, owner)?,
                0,
                rows,
            ))),
            None => None,
        };
        let values = Int64Array::new(ScalarBuffer::from(values), validity);
        self.local
            .finish(vec![Arc::new(self.names), Arc::new(values)])
    }
}

fn report_error(detail: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, detail)
}

fn column(name: &str, data_type: DataType, nullable: bool) -> QueryResultColumn {
    QueryResultColumn::new(
        name,
        novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
    )
}
