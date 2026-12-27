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

//! Opaque owned handoffs and neutral scheduling projections.

#[cfg(test)]
use novarocks_coordination::delivery::ResultField as QueryResultColumn;
#[cfg(test)]
use novarocks_execution::exec::chunk::{ChunkSchema, ChunkSchemaRef, ChunkSlotSchema};
#[cfg(test)]
use novarocks_local_program::SlotId;
#[cfg(test)]
use novarocks_query::api::QueryResult;
use novarocks_query::preparation::{
    attempt_plan_facts::PlanOutputColumn,
    contract::{DistributedQueryError, DistributedQueryErrorKind},
};
use std::sync::Arc;
#[cfg(test)]
#[derive(Clone)]
struct ExpectedOutputSchema {
    output_columns: Vec<PlanOutputColumn>,
    chunk_schema: ChunkSchemaRef,
}

#[cfg(test)]
impl ExpectedOutputSchema {
    #[cfg(test)]
    pub fn into_query_result(
        self,
        chunks: Vec<novarocks_execution::exec::chunk::Chunk>,
    ) -> Result<QueryResult, DistributedQueryError> {
        let chunks = crate::query_execution::assembly::align_fetch_chunks_to_output_columns(
            chunks,
            &self.output_columns,
        )
        .map_err(contract_error)?;
        Ok(QueryResult {
            columns: self
                .output_columns
                .into_iter()
                .map(|column| Ok(QueryResultColumn::new(column.name, column.ty)))
                .collect::<Result<Vec<_>, DistributedQueryError>>()?,
            batches: chunks
                .into_iter()
                .map(|chunk| chunk.record_batch().clone())
                .collect(),
        })
    }
}

#[cfg(test)]
fn build_expected_output_schema(
    output_columns: &[PlanOutputColumn],
) -> Result<ExpectedOutputSchema, DistributedQueryError> {
    novarocks_query::preparation::artifact::validate_root_output_columns(output_columns)?;
    let output_columns = output_columns.to_vec();
    let chunk_schema = if output_columns.is_empty() {
        Arc::new(ChunkSchema::empty())
    } else {
        let slots = output_columns
            .iter()
            .enumerate()
            .map(|(index, output)| {
                let slot = u32::try_from(index + 1)
                    .map(SlotId::new)
                    .map_err(|_| contract_error("too many root output columns"))?;
                ChunkSlotSchema::try_new_typed(
                    slot,
                    Arc::new(arrow::datatypes::Field::new(
                        &output.name,
                        output.data_type().clone(),
                        output.nullable(),
                    )),
                    output.ty.typed_binding().clone(),
                    None,
                    novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                )
                .map_err(|source| contract_error(source.to_string()))
            })
            .collect::<Result<Vec<_>, DistributedQueryError>>()?;
        Arc::new(
            ChunkSchema::try_new_typed(
                slots,
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .map_err(|source| contract_error(source.to_string()))?,
        )
    };
    Ok(ExpectedOutputSchema {
        output_columns,
        chunk_schema,
    })
}

fn contract_error(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}

#[cfg(test)]
mod tests {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    // Exercise the installed BE receive boundary with the fixture's complete
    // frozen declaration. Returned data retains its original creator storage.
    fn test_decode_root_chunk(
        payload: &[u8],
        schema: &novarocks_execution::exec::chunk::ChunkSchemaRef,
    ) -> Result<novarocks_execution::exec::chunk::Chunk, String> {
        use novarocks_execution::runtime::exchange::{
            EndpointClose, ExchangeEndpointFactory, ExchangeEndpointInput, ExchangeKey,
            ExchangePopResult,
        };
        use novarocks_execution::runtime::runtime_state::RuntimeErrorState;
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeDemandEntry, ExchangeUnitReceiverFrame,
        };
        use novarocks_execution_types::{
            ExchangeDeliveryRequirement, ExchangeInbound, ExchangeInputOrder, ExchangeSource,
            ExchangeStreamIdentity, ExchangeTopology, FragmentNodeId, StageId, TaskId,
            TaskIdentity,
        };
        let execution = QueryExecutionId::new(QueryId::new(13, 17), AttemptId::new(1).unwrap())
            .map_err(|error| error.to_string())?;
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let sender = TaskIdentity::new(
            execution,
            StageId::new(2).unwrap(),
            TaskId::new(2).unwrap(),
            process,
        );
        let destination = TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        );
        let key = ExchangeKey {
            task: destination,
            node_id: 1,
        };
        let control = Arc::new(RuntimeErrorState::default());
        let factory = novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            novarocks_execution::exec::pipeline::pipeline::representation_construction_profile().map_err(|e|e.to_string())?,
            novarocks_execution::runtime::layout_probe::LayoutProbe::new("root consumer fixture"),
            control.clone(),
        ).map_err(|e|e.to_string())?;
        let node = FragmentNodeId::new(key.node_id);
        let source = ExchangeSource::new(sender, 0);
        let inbound =
            ExchangeInbound::try_new(node, vec![source], ExchangeDeliveryRequirement::MustDrain)
                .map_err(|error| error.to_string())?;
        let topology = ExchangeTopology::try_new(Vec::new(), vec![inbound])
            .map_err(|error| error.to_string())?;
        let endpoint = ExchangeEndpointFactory::default()
            .create(ExchangeEndpointInput {
                key,
                inbound: Arc::clone(topology.inbound_index()),
                order: ExchangeInputOrder::Unordered,
                wire_schema: schema.clone(),
                local_schema: schema.clone(),
                creation_factory: factory,
                control,
                memory: None,
                #[cfg(novarocks_dev_controls)]
                observer: None,
            })
            .map_err(|source| source.to_string())?;
        let stream = ExchangeStreamIdentity::try_new(source, destination, node)
            .map_err(|error| error.to_string())?;
        endpoint
            .register(ExchangeDemandEntry::test_backlog(
                stream,
                1,
                0,
                payload.len() as u64,
            ))
            .map_err(|error| error.to_string())?;
        let receipt = endpoint
            .deliver(ExchangeUnitReceiverFrame::test_single_unit(
                stream,
                1,
                1,
                0,
                bytes::Bytes::copy_from_slice(payload),
                true,
            ))
            .map_err(|error| error.to_string())?;
        assert_eq!(receipt.facts.custody_through, 2);
        let receiver = endpoint.consumer().map_err(|error| error.to_string())?;
        let Some(ExchangePopResult::Chunk(chunk)) = receiver
            .consume_unit_for_fixture()
            .map_err(|error| error.to_string())?
        else {
            return Err("the declared Exchange Unit did not produce its expected row".into());
        };
        if !matches!(
            receiver
                .consume_unit_for_fixture()
                .map_err(|error| error.to_string())?,
            Some(ExchangePopResult::Finished(_)),
        ) {
            return Err("the declared Exchange Unit did not reach its exact End".into());
        }
        receiver
            .complete_input_consumption()
            .map_err(|error| error.to_string())?;
        endpoint.shut(EndpointClose::Normal);
        Ok(chunk)
    }

    /// These tiny one-column fixtures exercise the production bounded encoder
    /// after IPC projection, with the exact domain supplied by the test plan.
    fn render_test_cells(
        result: &novarocks_query::api::QueryResult,
        domain: novarocks_physical_plan::ResultValueDomain,
    ) -> Result<Vec<Option<Vec<u8>>>, novarocks_failure_types::FailureFact> {
        use novarocks_failure_types::FailureProjection;
        use novarocks_physical_plan::ResultValueDomain as D;
        use novarocks_result_render::{
            BoundedClientRowEncoder, ClientRowEncoder, RenderTurnStatus,
        };
        use novarocks_result_types::{
            ClientRenderSchema, OpaqueRenderType as O, RenderColumn, RenderField,
            RenderPresentation as P, RenderType as N,
        };
        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.batches.len(), 1);
        let field = &result.columns[0];
        let (render_type, presentation) = match domain {
            D::Object => (N::Opaque(O::Object), P::TrinoValue),
            D::HyperLogLog => (N::HyperLogLog, P::TrinoValue),
            D::QDigestBigint => (N::QDigestBigint, P::TrinoValue),
            D::QDigestReal => (N::QDigestReal, P::TrinoValue),
            D::QDigestDouble => (N::QDigestDouble, P::TrinoValue),
            D::TDigest => (N::TDigest, P::TrinoValue),
            D::SetDigest => (N::SetDigest, P::TrinoValue),
            D::Color => (N::Color, P::TrinoValue),
            D::Percentile => (N::Opaque(O::Percentile), P::TrinoValue),
            D::Variant => (N::Variant, P::TrinoValue),
            D::Json => (N::Json, P::TrinoValue),
            D::Plain => match field.data_type() {
                arrow::datatypes::DataType::Binary | arrow::datatypes::DataType::LargeBinary => {
                    (N::Binary, P::TrinoValue)
                }
                _ => (N::String, P::TrinoValue),
            },
        };
        let schema = ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
            vec![RenderColumn {
                source_ordinal: 0,
                source_slot: None,
                name: field.name().into(),
                field: RenderField {
                    render_type,
                    presentation,
                    nullable: field.nullable(),
                },
            }],
            1,
        )
        .map_err(|error| error.failure_fact())?;
        let mut encoder = ClientRowEncoder::try_new(Arc::new(schema), result.batches[0].clone())
            .map_err(|error| error.failure_fact())?;
        let mut body = Vec::new();
        for _ in 0..1024 {
            let mut segment = [0; 4096];
            let turn = encoder
                .step(&mut segment)
                .map_err(|error| error.failure_fact())?;
            body.extend_from_slice(&segment[..turn.emitted_bytes]);
            if turn.status == RenderTurnStatus::InputComplete {
                break;
            }
        }
        let mut cells = Vec::new();
        let mut at = 0;
        while at < body.len() {
            let length = u32::from_le_bytes(body[at..at + 4].try_into().unwrap()) as usize;
            at += 4;
            let payload = &body[at..at + length];
            at += length;
            let row: Vec<Option<String>> = serde_json::from_slice(payload).unwrap();
            assert_eq!(row.len(), 1);
            cells.push(row.into_iter().next().unwrap().map(String::into_bytes));
        }
        assert_eq!(cells.len(), result.row_count());
        Ok(cells)
    }

    // Finite source-fixture encoding only; all decoding and retained storage
    // still belong to the actual registered receiver under test.
    struct FixtureUnitEncoder;
    impl novarocks_arrow_batch_codec::UnitObserver for FixtureUnitEncoder {
        type Error = &'static str;
        fn checkpoint(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_allocation(&mut self, _: std::alloc::Layout) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_metadata_verification(&mut self, _: &[u8]) -> Result<(), Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
        fn copy_body(&mut self, _: &[u8]) -> Result<arrow::buffer::Buffer, Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
        fn before_arrow_decode(
            &mut self,
            _: &arrow::datatypes::Schema,
            _: arrow::ipc::RecordBatch<'_>,
            _: &arrow::buffer::Buffer,
            _: &std::collections::HashMap<i64, arrow::array::ArrayRef>,
            _: novarocks_arrow_batch_codec::DecodeKind,
        ) -> Result<(), Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
        fn before_recipe(
            &mut self,
            _: &[novarocks_arrow_batch_codec::RecipeField<'_>],
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_unit_recipe(
            &mut self,
            _: &novarocks_arrow_batch_codec::BatchRecipe,
            _: &[u8],
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn project_carrier(
            &mut self,
            _: usize,
            _: &arrow::array::ArrayRef,
            _: &arrow::datatypes::DataType,
        ) -> Result<arrow::array::ArrayRef, Self::Error> {
            Err("fixture must already have its admitted scalar or dictionary carrier")
        }
        fn before_encode_batch(
            &mut self,
            _: &novarocks_arrow_batch_codec::BatchRecipe,
            _: &arrow::record_batch::RecordBatch,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_decode_message(
            &mut self,
            _: &arrow::datatypes::Schema,
            _: arrow::ipc::RecordBatch<'_>,
            _: &[u8],
        ) -> Result<(), Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
    }

    fn declared_exchange_recipe(
        schema: &novarocks_execution::exec::chunk::ChunkSchemaRef,
    ) -> novarocks_arrow_batch_codec::BatchRecipe {
        use novarocks_arrow_batch_codec::{BatchRecipe, RecipeField, RepresentationPolicy};
        use novarocks_scalar_types::{CarrierNullabilityPolicy, FunctionValueType};
        let declarations = schema
            .slots()
            .iter()
            .map(|slot| {
                FunctionValueType::try_from_typed_binding(slot.typed_binding().clone()).unwrap()
            })
            .collect::<Vec<_>>();
        let fields = schema.arrow_schema_ref();
        let views = fields
            .fields()
            .iter()
            .zip(&declarations)
            .map(|(field, value_type)| RecipeField {
                field,
                value_type,
                representation: if matches!(
                    field.data_type(),
                    arrow::datatypes::DataType::Utf8 | arrow::datatypes::DataType::LargeUtf8
                ) {
                    RepresentationPolicy::CanonicalOrInt32Utf8Dictionary
                } else {
                    RepresentationPolicy::Exact
                },
                nullability: CarrierNullabilityPolicy::Permissive,
            })
            .collect::<Vec<_>>();
        BatchRecipe::try_new(&views, &mut FixtureUnitEncoder).unwrap()
    }

    fn encode_declared_exchange_unit(
        chunk: &novarocks_execution::exec::chunk::Chunk,
        declaration: &novarocks_execution::exec::chunk::ChunkSchemaRef,
    ) -> Vec<u8> {
        let recipe = declared_exchange_recipe(declaration);
        novarocks_arrow_batch_codec::encode_unit(
            &recipe,
            chunk.record_batch(),
            &mut FixtureUnitEncoder,
        )
        .unwrap()
    }

    use std::sync::Arc;

    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogProperties, CatalogProperty, CatalogVersion,
        ConnectorName,
    };

    use novarocks_coordinator_rpc::creation_header::project_catalogs;
    use novarocks_query::preparation::artifact::{
        merge_catalog_properties, merge_write_session_catalog,
    };
    use novarocks_rpc_codec::catalog::CatalogSet;
    fn catalog_properties(name: &str, version: u8, warehouse: &str) -> CatalogProperties {
        CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse(name).expect("valid catalog name"),
                CatalogVersion::from_bytes([version; 32]),
            ),
            ConnectorName::parse("iceberg").expect("static connector name"),
            1,
            vec![CatalogProperty::new("warehouse", warehouse).expect("valid warehouse")],
            Vec::new(),
        )
        .expect("valid catalog properties")
    }

    #[test]
    fn original_writer_catalog_survives_without_reads_and_merges_exact_read_once() {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationFinalization,
            ExternalMutationOutcome,
        };
        let fixture = crate::query_execution::write_session::tests::fixture_with_outcome(
            1,
            8,
            ExternalMutationOutcome::KnownUncommitted {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "catalog projection fixture does not publish",
                ),
                cleanup: ExternalMutationFinalization::Complete,
            },
        );
        let original = fixture.session.catalog_properties();
        let expected = original.backend_execution_projection().unwrap();
        let no_reads = project_catalogs(vec![]).unwrap();
        let writer = merge_write_session_catalog(
            &no_reads,
            project_catalogs,
            fixture.session.catalog_properties(),
        )
        .unwrap();
        let catalogs = writer.to_vec();
        assert_eq!(catalogs, vec![expected.clone()]);
        assert_eq!(catalogs[0].handle(), original.handle());
        let round_trip = CatalogSet::parse(
            CatalogSet::new(writer.iter().cloned())
                .unwrap()
                .as_proto()
                .clone(),
        )
        .unwrap();
        assert_eq!(round_trip.catalogs().unwrap(), catalogs);
        let read_first = project_catalogs(vec![expected.clone()]).unwrap();
        let exact_writer = merge_write_session_catalog(
            &read_first,
            project_catalogs,
            fixture.session.catalog_properties(),
        )
        .unwrap();
        assert_eq!(exact_writer.to_vec(), vec![expected.clone()]);
        // The same merge used by freeze_query_catalog_lease adds connector reads.
        let both = merge_catalog_properties(&writer, project_catalogs, [expected.clone()]).unwrap();
        assert_eq!(both.to_vec(), vec![expected.clone()]);
        let conflicting = CatalogProperties::new(
            expected.handle().clone(),
            expected.connector_name().clone(),
            expected.config_format_version(),
            vec![CatalogProperty::new("warehouse", "s3://conflicting-generation-input").unwrap()],
            expected.credential_bindings().to_vec(),
        )
        .unwrap();
        assert!(
            merge_catalog_properties(&writer, project_catalogs, [conflicting])
                .unwrap_err()
                .message()
                .contains("conflicting materialization inputs")
        );
    }

    #[test]
    fn catalog_set_merges_exact_connector_read_materializations_once() {
        let existing = project_catalogs(vec![catalog_properties("catalog.alpha", 1, "s3://alpha")])
            .expect("valid initial catalog set");
        let merged = merge_catalog_properties(
            &existing,
            project_catalogs,
            [
                catalog_properties("catalog.alpha", 1, "s3://alpha"),
                catalog_properties("catalog.beta", 2, "s3://beta"),
            ],
        )
        .expect("exact duplicate connector read materialization is idempotent");
        let catalogs = merged.to_vec();
        assert_eq!(catalogs.len(), 2);
        assert_eq!(
            catalogs[0].handle().catalog_name().as_str(),
            "catalog.alpha"
        );
        assert_eq!(catalogs[1].handle().catalog_name().as_str(), "catalog.beta");
    }

    #[test]
    fn catalog_set_rejects_conflicting_connector_read_materialization() {
        let existing = project_catalogs(vec![catalog_properties("catalog.alpha", 1, "s3://alpha")])
            .expect("valid initial catalog set");
        let error = merge_catalog_properties(
            &existing,
            project_catalogs,
            [catalog_properties("catalog.alpha", 1, "s3://other-alpha")],
        )
        .expect_err("one catalog handle cannot name two materialization inputs");
        assert!(
            error
                .message()
                .contains("conflicting materialization inputs")
        );
    }

    fn typed_result_chunk(
        array: arrow::array::ArrayRef,
        ty: &novarocks_scalar_types::FunctionValueType,
    ) -> novarocks_execution::exec::chunk::Chunk {
        use arrow::datatypes::{Field, Schema};
        use arrow::record_batch::RecordBatch;
        use novarocks_execution::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
        use novarocks_scalar_types::ValueTypeStorageLifetime as S;
        let field = Arc::new(Field::new("wire", array.data_type().clone(), ty.nullable()));
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![array]).unwrap();
        let slot = ChunkSlotSchema::try_new_typed(
            novarocks_local_program::SlotId::new(73),
            field,
            ty.typed_binding().clone(),
            None,
            S::pure(),
        )
        .unwrap();
        Chunk::try_new_with_chunk_schema(batch, Arc::new(ChunkSchema::try_new(vec![slot]).unwrap()))
            .unwrap()
    }

    fn assert_shared_payload(before: &arrow::array::ArrayData, after: &arrow::array::ArrayData) {
        assert_eq!(before.len(), after.len());
        assert_eq!(before.buffers().len(), after.buffers().len());
        for (before, after) in before.buffers().iter().zip(after.buffers()) {
            assert!(before.ptr_eq(after));
        }
        if let (Some(before), Some(after)) = (before.nulls(), after.nulls()) {
            assert!(before.buffer().ptr_eq(after.buffer()));
        }
        assert_eq!(before.child_data().len(), after.child_data().len());
        for (before, after) in before.child_data().iter().zip(after.child_data()) {
            assert_shared_payload(before, after);
        }
    }

    #[test]
    fn completed_scalar_bindings_survive_ipc_alias_and_client_metadata_projection() {
        use arrow::array::{ArrayRef, BinaryArray, Int32Array, LargeBinaryArray, StringArray};
        use arrow::datatypes::DataType;
        use novarocks_physical_plan::ResultValueDomain as D;
        use novarocks_query::preparation::attempt_plan_facts::{
            PlanOutputColumn, declared_test_value,
        };
        for (domain, carrier) in [
            (D::Object, DataType::Binary),
            (D::HyperLogLog, DataType::Binary),
            (D::QDigestBigint, DataType::Binary),
            (D::QDigestReal, DataType::Binary),
            (D::QDigestDouble, DataType::Binary),
            (D::TDigest, DataType::Binary),
            (D::SetDigest, DataType::Binary),
            (D::Color, DataType::Int32),
            (D::Percentile, DataType::Binary),
            (D::Variant, DataType::LargeBinary),
            (D::Json, DataType::LargeBinary),
            (D::Plain, DataType::Binary),
            (D::Plain, DataType::Utf8),
        ] {
            let bytes: &[u8] = if domain == D::Json {
                b"\x02\x44\x08nonempty"
            } else {
                b"nonempty"
            };
            let array: ArrayRef = match carrier {
                DataType::Int32 => Arc::new(Int32Array::from(vec![-2])),
                DataType::Binary => Arc::new(BinaryArray::from(vec![bytes])),
                DataType::LargeBinary => Arc::new(LargeBinaryArray::from(vec![bytes])),
                DataType::Utf8 => {
                    Arc::new(StringArray::from(vec![std::str::from_utf8(bytes).unwrap()]))
                }
                _ => unreachable!(),
            };
            let ty = declared_test_value(carrier, false, domain).unwrap();
            let chunk = typed_result_chunk(array, &ty);
            let output = PlanOutputColumn {
                name: "declared_value".into(),
                ty: ty.clone(),
            };
            let expected = super::build_expected_output_schema(&[output]).unwrap();
            let payload = encode_declared_exchange_unit(&chunk, &expected.chunk_schema);
            let decoded = test_decode_root_chunk(&payload, &expected.chunk_schema).unwrap();
            let result = expected.into_query_result(vec![decoded]).unwrap();
            assert_eq!(result.columns[0].value_type(), &ty);
            assert_eq!(result.columns[0].name(), "declared_value");
            assert!(result.batches[0].schema().field(0).metadata().is_empty());
            let rows = render_test_cells(&result, domain);
            if matches!(domain, D::Object | D::Percentile) {
                use novarocks_failure_types::FailureProjection;
                assert_eq!(
                    rows.unwrap_err(),
                    novarocks_result_types::RootContractError::UnsupportedRenderType.failure_fact()
                );
            } else if domain == D::Variant {
                // IPC preserves the exact nominal bytes; arbitrary bytes do not
                // become a valid Variant document when projected for a client.
                let failure = rows.unwrap_err();
                assert_eq!(failure.class(), novarocks_failure_types::FailureClass::Data);
                assert_eq!(
                    failure.reason().domain(),
                    novarocks_failure_types::domain::RESULT.get()
                );
                assert_eq!(failure.reason().code(), 111);
            } else {
                let expected: &[u8] = if matches!(result.columns[0].data_type(), DataType::Binary) {
                    b"bm9uZW1wdHk="
                } else if domain == D::Color {
                    b"red"
                } else if domain == D::Json {
                    b"\"nonempty\""
                } else {
                    bytes
                };
                assert_eq!(rows.unwrap()[0].as_deref(), Some(expected));
            }
        }
    }

    #[test]
    fn completed_nominal_author_refuses_an_incompatible_carrier() {
        use arrow::datatypes::DataType;
        use novarocks_physical_plan::ResultValueDomain as D;
        for domain in [D::Json, D::Variant, D::Object, D::Percentile] {
            assert!(
                novarocks_query::preparation::attempt_plan_facts::declared_test_value(
                    DataType::Int32,
                    false,
                    domain
                )
                .is_err()
            );
        }
    }

    #[test]
    fn root_ipc_preserves_selected_nulls_payload_and_full_binding() {
        use arrow::array::{
            ArrayRef, DictionaryArray, Int32Array, LargeBinaryArray, LargeStringArray, StringArray,
        };
        use arrow::datatypes::{DataType, Int32Type};
        use novarocks_physical_plan::ResultValueDomain as D;
        use novarocks_query::preparation::attempt_plan_facts::{
            PlanOutputColumn, declared_test_value,
        };
        for (domain, carrier) in [
            (D::Plain, DataType::Utf8),
            (D::Plain, DataType::LargeUtf8),
            (D::Json, DataType::LargeBinary),
        ] {
            let (array, first, last): (ArrayRef, &[u8], &[u8]) = if domain == D::Json {
                let values = LargeBinaryArray::from(vec![
                    Some(b"\x02\x60\x01\x00".as_slice()),
                    None,
                    None,
                    Some(b"\x02\x80\x01\x00".as_slice()),
                ]);
                (Arc::new(values), b"[]", b"{}")
            } else {
                let values: ArrayRef = if carrier == DataType::LargeUtf8 {
                    Arc::new(LargeStringArray::from(vec![Some("a"), None, Some("b")]))
                } else {
                    Arc::new(StringArray::from(vec![Some("a"), None, Some("b")]))
                };
                let array = DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![Some(2), None, Some(1), Some(0)]),
                    values,
                )
                .unwrap();
                (Arc::new(array), b"b", b"a")
            };
            let ty = declared_test_value(carrier, true, domain).unwrap();
            let chunk = typed_result_chunk(array, &ty);
            let expected = super::build_expected_output_schema(&[PlanOutputColumn {
                name: "declared".into(),
                ty: ty.clone(),
            }])
            .unwrap();
            let payload = encode_declared_exchange_unit(&chunk, &expected.chunk_schema);
            let decoded = test_decode_root_chunk(&payload, &expected.chunk_schema).unwrap();
            let original = decoded.record_batch().column(0).clone();
            let result = expected.into_query_result(vec![decoded]).unwrap();
            assert_eq!(result.columns[0].value_type(), &ty);
            assert_shared_payload(&original.to_data(), &result.batches[0].column(0).to_data());
            assert_eq!(
                render_test_cells(&result, domain).unwrap(),
                vec![Some(first.to_vec()), None, None, Some(last.to_vec())]
            );
        }
    }

    mod complete_nested_outputs {
        use super::*;
        use arrow::array::{
            Array, ArrayRef, BinaryArray, ListArray, MapArray, StringArray, StructArray,
        };
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field};
        use novarocks_query::preparation::attempt_plan_facts::PlanOutputColumn;
        use novarocks_scalar_types::{
            FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType as L,
            ValueTypeRef, ValueTypeStorageLifetime as S,
        };

        fn source(
            shape: usize,
            semantic: L,
            child_nullable: bool,
            attribute: Option<&str>,
        ) -> (ArrayRef, FunctionValueType) {
            let child = if semantic == L::Physical {
                ValueKind::Binary
            } else {
                ValueKind::Nominal(semantic)
            };
            let child = ValueTypeRef::try_new(child, child_nullable, S::pure()).unwrap();
            let mut field = Field::new("value", DataType::Binary, child_nullable);
            if let Some(attribute) = attribute {
                field = field.with_metadata(std::collections::HashMap::<String, String>::from([(
                    "nr_logical_type".into(),
                    attribute.into(),
                )]));
            }
            let field = Arc::new(field);
            let values: ArrayRef =
                Arc::new(BinaryArray::from(vec![b"a".as_slice(), b"b".as_slice()]));
            let (array, kind): (ArrayRef, ValueKind) = match shape {
                0 => (
                    Arc::new(StructArray::new(vec![field].into(), vec![values], None)),
                    ValueKind::Struct(
                        vec![ValueField::new("value", child, S::pure())].into_boxed_slice(),
                    ),
                ),
                1 => (
                    Arc::new(ListArray::new(
                        field,
                        OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2])),
                        values,
                        None,
                    )),
                    ValueKind::List(child),
                ),
                2 => {
                    let key = ValueTypeRef::try_new(ValueKind::String, false, S::pure()).unwrap();
                    let entries = StructArray::new(
                        vec![Arc::new(Field::new("key", DataType::Utf8, false)), field].into(),
                        vec![Arc::new(StringArray::from(vec!["k1", "k2"])), values],
                        None,
                    );
                    let entries_field = Arc::new(
                        Field::new("entries", entries.data_type().clone(), false).with_metadata(
                            std::collections::HashMap::<String, String>::from([(
                                "nr_logical_type".into(),
                                "uninterpreted-map-source-attribute".into(),
                            )]),
                        ),
                    );
                    (
                        Arc::new(MapArray::new(
                            entries_field,
                            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2])),
                            entries,
                            None,
                            false,
                        )),
                        ValueKind::Map { key, value: child },
                    )
                }
                _ => unreachable!(),
            };
            let layout = ValueLayout::try_new(array.data_type(), S::pure()).unwrap();
            let ty = FunctionValueType::try_from_value(
                ValueTypeRef::try_new(kind, false, S::pure()).unwrap(),
                layout,
            )
            .unwrap();
            (array, ty)
        }

        #[test]
        fn same_layout_nested_domains_and_child_nullability_remain_distinct() {
            for shape in 0..3 {
                let (array, ty) = source(shape, L::Percentile, false, None);
                let chunk = typed_result_chunk(array, &ty);
                for (domain, nullable) in [
                    (L::Object, false),
                    (L::Physical, false),
                    (L::Percentile, true),
                ] {
                    let (_, other) = source(shape, domain, nullable, None);
                    let error =
                        crate::query_execution::assembly::align_fetch_chunks_to_output_columns(
                            vec![chunk.clone()],
                            &[PlanOutputColumn {
                                name: "renamed".into(),
                                ty: other,
                            }],
                        )
                        .unwrap_err();
                    assert!(error.contains("complete value type differs"));
                }
            }
        }

        #[test]
        fn unknown_nested_attributes_do_not_author_domains_or_copy_payload() {
            for shape in 0..3 {
                let (array, ty) = source(shape, L::Percentile, false, Some("unknown"));
                let before = array.to_data();
                let chunk = typed_result_chunk(array, &ty);
                let aligned =
                    crate::query_execution::assembly::align_fetch_chunks_to_output_columns(
                        vec![chunk],
                        &[PlanOutputColumn {
                            name: "renamed".into(),
                            ty: ty.clone(),
                        }],
                    )
                    .unwrap()
                    .remove(0);
                assert_shared_payload(&before, &aligned.record_batch().column(0).to_data());
                assert_eq!(
                    aligned.chunk_schema().slots()[0].typed_binding(),
                    ty.typed_binding()
                );
                assert_eq!(aligned.record_batch().schema().field(0).name(), "renamed");
                assert_eq!(aligned.record_batch().column(0).data_type(), ty.data_type());
            }
        }
    }
}
