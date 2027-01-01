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

//! Validate references in the current schema. The SDK resolves its actual
//! read mode, sequence ordering, aggregation and deletion vector handling.
use crate::recipe::invalid;
use novarocks_connector_types::ConnectorError;
use paimon::spec::TableSchema;

pub(crate) fn check_model(schema: &TableSchema) -> Result<(), ConnectorError> {
    let options = schema.core_options();
    let exists = |name: &str| schema.fields().iter().any(|f| f.name() == name);
    if schema
        .primary_keys()
        .iter()
        .chain(schema.partition_keys())
        .any(|name| !exists(name))
    {
        return Err(invalid());
    }
    if !schema.primary_keys().is_empty() {
        options.merge_engine().map_err(crate::file_io::sdk_error)?;
        if options
            .sequence_fields()
            .into_iter()
            .any(|field| !exists(field))
        {
            return Err(invalid());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn model(engine: &str, sequence: &str) -> TableSchema {
        serde_json::from_value(serde_json::json!({
            "version":3,"id":2,"fields":[{"id":0,"name":"id","type":"INT NOT NULL"},{"id":4,"name":"seq","type":"INT"}],
            "highestFieldId":4,"partitionKeys":[],"primaryKeys":["id"],
            "options":{"merge-engine":engine,"sequence.field":sequence,"deletion-vectors.enabled":"true"},"comment":null
        })).unwrap()
    }
    #[test]
    fn sdk_engines_and_sequence_names_are_checked_independently() {
        for engine in [
            "deduplicate",
            "first-row",
            "partial-update",
            "aggregation",
            "sparse-update",
        ] {
            check_model(&model(engine, "id,seq")).unwrap();
        }
        assert!(check_model(&model("deduplicate", "seq,missing")).is_err());
        assert!(check_model(&model("unknown", "seq")).is_err());
    }
}
