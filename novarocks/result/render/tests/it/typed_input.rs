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

use std::sync::Arc;

use arrow::array::TimestampMicrosecondArray;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use novarocks_result_render::{
    BoundedClientRowEncoder, ClientRowEncoder, RenderErrorKind, ValidatedClientInput,
};
use novarocks_result_types::{
    ClientPresentationFamily, ClientRenderSchema, FrozenRootOutput, RenderColumn, RenderField,
    RenderPresentation, RenderTimeUnit, RenderType, RootOutputContract, RootProfileId,
};
use novarocks_scalar_types::{
    ClientInputTypeBindings, TypedValueBinding, ValidatedClientInputTypes, ValueKind, ValueLayout,
    ValueTypeRef, ValueTypeStorageLifetime,
};

struct Input {
    schema: Arc<Schema>,
    binding: TypedValueBinding,
}
impl ClientInputTypeBindings for Input {
    fn binding_at(&self, ordinal: usize) -> Option<&TypedValueBinding> {
        (ordinal == 0).then_some(&self.binding)
    }
    fn slot_at(&self, ordinal: usize) -> Option<u32> {
        (ordinal == 0).then_some(7)
    }
    fn matches_schema(&self, schema: &Arc<Schema>) -> bool {
        Arc::ptr_eq(&self.schema, schema)
    }
}

fn contract(zone: &str) -> Arc<RootOutputContract> {
    Arc::new(RootOutputContract::new(
        RootProfileId::V1,
        FrozenRootOutput::ClientRows(
            ClientRenderSchema::try_new(
                ClientPresentationFamily::TrinoJson(Default::default()),
                vec![RenderColumn {
                    source_ordinal: 0,
                    source_slot: Some(7),
                    name: "at".into(),
                    field: RenderField {
                        render_type: RenderType::Timestamp {
                            unit: RenderTimeUnit::Microsecond,
                            timezone: Some(zone.into()),
                        },
                        presentation: RenderPresentation::TrinoValue,
                        nullable: false,
                    },
                }],
                1,
            )
            .unwrap(),
        ),
    ))
}

/// Every call authors fresh type nodes and a fresh physical schema.
fn batch(zone: &str) -> (Arc<dyn ClientInputTypeBindings>, RecordBatch) {
    let storage = ValueTypeStorageLifetime::pure();
    let data_type = DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into()));
    let binding = TypedValueBinding::try_new(
        ValueTypeRef::try_new(ValueKind::Scalar(data_type.clone()), false, storage.clone())
            .unwrap(),
        ValueLayout::try_new(&data_type, storage).unwrap(),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("at", data_type, false)]));
    let values = TimestampMicrosecondArray::from(vec![0]).with_timezone(zone);
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
    (Arc::new(Input { schema, binding }), batch)
}

fn render(proof: ValidatedClientInput, batch: RecordBatch) -> Vec<u8> {
    let mut encoder = ClientRowEncoder::try_new_typed_root(proof, batch).unwrap();
    let mut output = [0; 256];
    let emitted = encoder.step(&mut output).unwrap().emitted_bytes;
    output[4..emitted].to_vec()
}

#[test]
fn an_unknown_zone_is_refused_when_the_first_input_is_admitted() {
    let (types, _) = batch("Unknown/Zone");
    let types = ValidatedClientInputTypes::try_new(contract("Unknown/Zone"), types).unwrap();
    let error = ValidatedClientInput::try_new(types).err().unwrap();
    assert_eq!(error.kind, RenderErrorKind::InvalidValue);
    assert_eq!(error.output_ordinal, Some(0));
}

#[test]
fn a_fresh_input_reuses_only_the_declaration_it_was_admitted_for() {
    let declaration = contract("+05:30");
    let (types, first) = batch("+05:30");
    let proof = ValidatedClientInput::try_new(
        ValidatedClientInputTypes::try_new(declaration.clone(), types).unwrap(),
    )
    .unwrap();
    let (types, second) = batch("+05:30");
    let next = proof
        .admit_types(ValidatedClientInputTypes::try_new(declaration, types).unwrap())
        .unwrap();
    assert!(ClientRowEncoder::try_new_typed_root(proof.clone(), second.clone()).is_err());
    let expected = br#"["1970-01-01 05:30:00.000 +05:30"]"#;
    assert_eq!(render(proof.clone(), first), expected);
    assert_eq!(render(next, second), expected);

    let (types, _) = batch("Unknown/Zone");
    let types = ValidatedClientInputTypes::try_new(contract("Unknown/Zone"), types).unwrap();
    assert_eq!(
        proof.admit_types(types).err().unwrap().kind,
        RenderErrorKind::InvalidValue
    );
}
