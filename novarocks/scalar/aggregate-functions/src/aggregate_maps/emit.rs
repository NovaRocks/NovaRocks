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
use crate::aggregate_window_adapter::tracked::{WindowChannel, bind_order, compare_order};
use arrow_array::StructArray;
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use novarocks_functions::aggregate_scalar::{
    build_tracked_scalar_array, checked_map_output_offset,
};
use novarocks_functions::position_order::{scratch, stable_positions};

impl Kernel {
    pub(super) fn emit<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a State>,
        frame: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let output = self.contract.final_type();
        let (field, fields, sorted) =
            crate::aggregate_map_core::parse_map_type(output.data_type())?;
        let key_type = output.value_type().child_type_at(0);
        let value_type = output.value_type().child_type_at(1);
        let mut offsets = Vec::with_capacity(states.len() + 1);
        let mut validity = NullBufferBuilder::new(states.len());
        let mut lists = vec![0_i32];
        let mut keys = Vec::new();
        let mut values = Vec::new();
        let mut count = 0;
        offsets.push(count);
        for state in states {
            work.step()?;
            if state.failed {
                return Err(KernelFailure::InstanceFailed);
            }
            validity.append(!state.entries.is_empty());
            count = checked_map_output_offset(count, state.entries.len())?;
            offsets.push(count);
            let ordered = !frame && !self.plan.ordering.is_empty();
            let mut order = scratch(
                if ordered { self.plan.ordering.len() } else { 0 },
                &state.alloc,
            )?;
            if ordered {
                for (i, ty) in self.contract.order_argument_types().enumerate() {
                    let mut column = Vec::with_capacity(state.rows.len());
                    for row in state.rows.iter() {
                        work.step()?;
                        column.push(row[i + 1].as_ref());
                    }
                    let array = build_tracked_scalar_array(
                        ty.data_type(),
                        Some(ty.value_type()),
                        column,
                        &mut ScalarWork::new(Some(work)),
                    )?;
                    order.push(WindowChannel::column(array));
                }
            }
            let ordering = bind_order(&self.plan.ordering, &order, &state.alloc, work)?;
            for entry in &state.entries {
                work.step()?;
                keys.push(Some(&entry.key));
                if self.plan.op != Operation::Multi {
                    values.push(entry.value.as_ref());
                    continue;
                }
                lists.push(checked_map_output_offset(
                    *lists.last().unwrap(),
                    entry.rows.len(),
                )?);
                let mut indices =
                    scratch(if ordered { entry.rows.len() } else { 0 }, &state.alloc)?;
                let rows = if ordered {
                    for &row in &entry.rows {
                        work.step()?;
                        indices.push(row);
                    }
                    let mut temp = scratch(indices.len(), &state.alloc)?;
                    temp.resize(indices.len(), 0);
                    stable_positions(&mut indices, &mut temp, work, |l, r, w| {
                        compare_order(&ordering, l, r, w)
                    })?;
                    &indices
                } else {
                    &entry.rows
                };
                for &row in rows {
                    work.step()?;
                    values.push(state.rows.row(row)[0].as_ref());
                }
            }
        }
        let mut scalar = ScalarWork::new(Some(work));
        let keys = build_tracked_scalar_array(fields[0].data_type(), key_type, keys, &mut scalar)?;
        let values = if self.plan.op == Operation::Multi {
            let DataType::List(item) = fields[1].data_type() else {
                return Err(internal("missing multimap item layout"));
            };
            let items = build_tracked_scalar_array(
                item.data_type(),
                value_type.and_then(|v| v.child_type_at(0)),
                values,
                &mut scalar,
            )?;
            Arc::new(
                ListArray::try_new(item.clone(), OffsetBuffer::new(lists.into()), items, None)
                    .map_err(crate::aggregate_map_source_failure::constructor)?,
            ) as ArrayRef
        } else {
            build_tracked_scalar_array(fields[1].data_type(), value_type, values, &mut scalar)?
        };
        scalar.flush()?;
        let entries = StructArray::try_new(fields, vec![keys, values], None)
            .map_err(crate::aggregate_map_source_failure::constructor)?;
        Ok(Arc::new(
            MapArray::try_new(
                field,
                OffsetBuffer::new(offsets.into()),
                entries,
                validity.finish(),
                sorted,
            )
            .map_err(crate::aggregate_map_source_failure::constructor)?,
        ))
    }
}
