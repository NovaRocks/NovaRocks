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

use novarocks_functions::{
    authoring::row::{
        Array, ConversionNode, ConversionStep, Map, Nested, NestedValue, NestedWriter,
        RecursiveConversion, Row, RowFailure, RowWork,
    },
    value_conversion::Conversion,
};

pub(super) struct ArrayCommon;

impl RecursiveConversion for ArrayCommon {
    const PURPOSE: Conversion = Conversion::ArrayCommon;

    fn convert(
        &self,
        plan: &ConversionNode,
        source: NestedValue<'_, '_>,
        target: &mut NestedWriter<'_, '_, Nested>,
        work: &RowWork<'_>,
    ) -> Result<(), RowFailure> {
        if source.is_null() {
            return target.null();
        }
        match plan.step() {
            ConversionStep::Copy | ConversionStep::Leaf => plan.write_leaf(source, target),
            ConversionStep::Array => {
                let items = source.read::<Array<Nested>>()?.ok_or_else(super::invalid)?;
                let element = plan.child(0)?;
                target.convert_array(items.len(), |out| {
                    for item in items.iter() {
                        out.element(|slot| self.convert(element, item?, slot, work))?;
                    }
                    Ok(())
                })
            }
            ConversionStep::Row => {
                let row = source.read::<Row>()?.ok_or_else(super::invalid)?;
                target.typed::<Row>(|out| {
                    for i in 0..row.len() {
                        out.field::<Nested>(|slot| {
                            self.convert(plan.child(i)?, row.field(i)?, slot, work)
                        })?;
                    }
                    Ok(())
                })
            }
            ConversionStep::Map => {
                let map = source
                    .read::<Map<Nested, Nested>>()?
                    .ok_or_else(super::invalid)?;
                if map.is_empty() {
                    return target.typed::<Map<Nested, Nested>>(|_| Ok(()));
                }
                let key = plan.child(0)?;
                let value = plan.child(1)?;
                // A conversion error anywhere in the key column wins over
                // a NULL key. Duplicate detection follows value conversion.
                work.with_temporary_column::<Nested, _>(
                    plan.temporary_key_target()?,
                    map.len(),
                    |i, slot| self.convert(key, map.get(i)?.0, slot, work),
                    |keys| {
                        plan.check_non_null_keys(keys, map.len())?;
                        work.with_temporary_column::<Nested, _>(
                            value.target(),
                            map.len(),
                            |i, slot| self.convert(value, map.get(i)?.1, slot, work),
                            |values| {
                                plan.check_keys(keys, 0..map.len())?;
                                target.typed::<Map<Nested, Nested>>(|out| {
                                    for i in 0..map.len() {
                                        out.entry(|k, v| {
                                            k.copy_from(keys.get(i)?)?;
                                            v.copy_from(values.get(i)?)
                                        })?;
                                    }
                                    Ok(())
                                })
                            },
                        )
                    },
                )
            }
        }
    }
}
