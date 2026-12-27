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

//! Caller-owned construction for the same receiving Schema namespace body.
use super::*;

/// The token seals the original creator lifetime. Emission consumes that same
/// prepared token; no second creator can retag its structural responsibility.
pub fn prepare_schemas_decode_with_creator_in<'loan, 'control, H>(
    definitions: &'loan [wire::SchemaDefinition],
    types: &'loan DecodedTypeTable,
    original_source_bytes: usize,
    limits: impl Into<Option<NodeProjectionLimits>>,
    creation: &mut ValueSchemaCreation<'_, H>,
    work: &mut CompileCheckpoints<'control>,
) -> Result<PreparedSchemasDecode<'loan, 'control>, ProjectionFailure<Error, H>> {
    let limits = limits.into();
    prepare_schemas_decode_core(
        definitions,
        types,
        original_source_bytes,
        limits,
        &mut |_| Ok(()),
        Some(creation),
        work,
    )
}

/// All identities, lengths and format bytes have passed the original numerical
/// and shape preflight before this author runs. Observe each known construction
/// request once, before the first allocation. HashMap's locked private backing
/// and Vec-to-Box shrink remain separate operation upper bounds, never Layout
/// invoices or claims that the opaque operation necessarily allocates.
pub(super) fn observe_schema_construction<H>(
    definitions: &[wire::SchemaDefinition],
    creation: &mut ValueSchemaCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProjectionFailure<Error, H>> {
    fn vector<T, H>(
        count: usize,
        creation: &mut ValueSchemaCreation<'_, H>,
    ) -> Result<(), ProjectionFailure<Error, H>> {
        let layout =
            Layout::array::<T>(count).map_err(|_| CompileControlError::ResourceExhausted)?;
        if layout.size() != 0 {
            creation
                .request_layout(layout)
                .map_err(ProjectionFailure::Host)?;
        }
        Ok(())
    }
    work.flush()?;
    vector::<usize, H>(definitions.len(), creation)?;
    vector::<(u32, MaterializedSchema), H>(definitions.len(), creation)?;
    for source in definitions {
        vector::<Arc<Field>, H>(source.field_ids.len(), creation)?;
        creation
            .request_layout(fields_layout(source.field_ids.len())?)
            .map_err(ProjectionFailure::Host)?;
        work.step()?;
    }
    let boxed_upper = bytes::<(u32, MaterializedSchema)>(definitions.len())?;
    if boxed_upper != 0 {
        creation
            .observe_opaque_upper_bound(boxed_upper)
            .map_err(ProjectionFailure::Host)?;
    }
    work.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests;
