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

//! Frozen writer recipes authored from the sealing write session, checked by
//! the original extraction law and carried byte-identically by the v2
//! package codec.
//!
//! The plan is the single-writer dataflow `INSERT INTO t VALUES (1, 'a'),
//! (2, 'b')` lowers to without statistics, built through the real physical
//! builders: `Values -> TableWriter -> Stream` and `ExchangeSource ->
//! TableFinish -> Result`. The session is a scripted sealing session over a
//! minimal connector; it is not an installed Iceberg session.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field};
use novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader,
};
use novarocks_physical_plan as p;
use novarocks_sql::compiler::SqlCompileControl;

use novarocks_physical_plan::WriteTargetOrdinal;
use novarocks_plan_codec::physical_package_v2::PackageFreezeError;
use novarocks_query::preparation::package_writes::WriteRecipeSession;
use novarocks_query::preparation::package_writes::author_frozen_writes;
use novarocks_query::preparation::writer_fixture::{
    extract, insert_values_plan, insert_values_plan_writing,
};

/// A connector that owns nothing but a marker recipe.
fn writer_target(plan: &p::PhysicalPlan) -> (p::NodeId, &p::WriterTarget) {
    plan.fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            p::NodeKind::TableWriter { target } => Some((node.id, target)),
            _ => None,
        })
        .expect("the plan writes")
}

/// The session authors exactly the written target's recipe: its binding, the
/// handle payload the plan's own writer states and the signed input shape.
/// The extraction law places it on the writer, and the v2 package codec
/// carries it byte-identically.
#[test]
fn the_sealing_session_authors_the_written_recipe_the_package_carries() {
    use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
    use novarocks_plan_codec::physical_package_v2::{
        decode_fragment_package, encode_fragment_package,
    };
    use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
    use prost::Message;

    let (plan, session) = insert_values_plan();
    let control = SqlCompileControl::unbounded();
    let writes = author_frozen_writes(&plan, &session, &control).expect("frozen writes");
    let ordinal = WriteTargetOrdinal::try_new(0).expect("ordinal");
    assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [ordinal]);
    let draft = &writes[&ordinal];
    let (writer, target) = writer_target(&plan);
    assert_eq!(
        draft.binding(),
        session.write_targets()[0].handle().binding()
    );
    assert!(Arc::ptr_eq(draft.payload(), &target.handle));
    assert_eq!(draft.input(), session.write_targets()[0].input());

    let packages = extract(&plan, &writes).expect("checked packages");
    assert_eq!(packages.len(), 2);
    let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
    for (id, package) in &packages {
        let writes_here = package
            .fragment()
            .nodes()
            .get(&writer)
            .is_some_and(|node| matches!(node.kind, p::NodeKind::TableWriter { .. }));
        let expected = if writes_here {
            BTreeMap::from([(writer, draft.clone())])
        } else {
            BTreeMap::new()
        };
        assert_eq!(package.writes(), &expected, "fragment {id:?}");
        let frozen = novarocks_query::preparation::frozen::FragmentArtifact::freeze_package(
            package,
            plan.edges(),
            &novarocks_query::preparation::package_freeze::CompiledPackageCarrier::for_test(),
            &control,
        )
        .expect("freeze the same checked write package");
        let facts = frozen.facts();
        assert_eq!(facts.declares_table_writer(), writes_here);
        if writes_here {
            assert_eq!(facts.table_writers().len(), 1);
            assert_eq!(facts.table_writers()[0].node(), writer);
            assert_eq!(facts.table_writers()[0].target(), ordinal);
        } else {
            assert!(facts.table_writers().is_empty());
        }

        let wire = encode_fragment_package(package, &control)
            .unwrap_or_else(|error| panic!("fragment {id:?} encodes: {error}"));
        assert_eq!(wire.connector_payloads.len(), usize::from(writes_here));
        if writes_here {
            assert_eq!(
                wire.writes[0].handle_payload_id,
                Some(wire.connector_payloads[0].id)
            );
        }
        let bytes = wire.encode_to_vec();
        // The recipe travels in the writer fragment's package and the finish
        // fragment carries none; each receiver reads its package back and the
        // sender reproduces the exact bytes.
        let decoded = decode_fragment_package(&bytes, &model, &decode_limits(), &control)
            .unwrap_or_else(|error| panic!("fragment {id:?} receives: {error:?}"));
        assert_eq!(
            decoded.writes(),
            &expected,
            "fragment {id:?} decodes its recipe"
        );
        if writes_here {
            let p::NodeKind::TableWriter { target } = &decoded.fragment().nodes()[&writer].kind
            else {
                panic!("expected the original table writer");
            };
            assert!(Arc::ptr_eq(
                &target.handle,
                decoded.writes()[&writer].payload()
            ));
        }
        let again = encode_fragment_package(&decoded, &control)
            .expect("re-encode")
            .encode_to_vec();
        assert_eq!(again, bytes, "fragment {id:?} roundtrips byte-identically");
    }
}

/// A sealed target the plan does not write belongs to another of the
/// statement's queries: it is not authored, and the extraction law -- which
/// refuses an unused recipe -- accepts the authored set.
#[test]
fn a_sealed_target_the_plan_does_not_write_is_not_authored() {
    let (plan, session) = insert_values_plan_writing(0, &[0, 1]);
    let writes = author_frozen_writes(&plan, &session, &SqlCompileControl::unbounded())
        .expect("frozen writes");
    assert_eq!(
        writes
            .keys()
            .map(|ordinal| ordinal.get())
            .collect::<Vec<_>>(),
        [0]
    );
    extract(&plan, &writes).expect("only the written recipe is carried");
}

/// A written target the session did not seal has no recipe author; nothing
/// is defaulted.
#[test]
fn a_written_target_the_session_did_not_seal_is_refused() {
    let (plan, session) = insert_values_plan_writing(1, &[0]);
    match author_frozen_writes(&plan, &session, &SqlCompileControl::unbounded()) {
        Err(PackageFreezeError::Facts(reason)) => {
            assert!(reason.contains("did not seal"), "{reason}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// A handle payload that is not the binding's own is refused by the draft
/// law, before any package is authored.
#[test]
fn a_handle_payload_foreign_to_its_binding_is_refused_by_the_draft_law() {
    use novarocks_query::preparation::writer_fixture::SealedSession;
    struct ForeignEncoder(SealedSession);
    impl WriteRecipeSession for ForeignEncoder {
        fn write_targets(&self) -> &[ConnectorWriteTargetPlan] {
            self.0.write_targets()
        }
        fn writer_handle_payload(
            &self,
            _ordinal: WriteTargetOrdinal,
        ) -> Result<Arc<ConnectorEncodedPayload>, String> {
            let selected_catalog_name = CatalogName::parse("other").expect("instance");
            Ok(Arc::new(ConnectorEncodedPayload::new(
                ConnectorEnvelopeHeader::new(
                    self.write_targets()[0]
                        .handle()
                        .binding()
                        .connector_name()
                        .clone(),
                    CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([5; 32])),
                    ConnectorCodecCategory::WriteHandle,
                ),
                bytes::Bytes::from_static(b"foreign"),
            )))
        }
    }
    let (plan, session) = insert_values_plan();
    match author_frozen_writes(
        &plan,
        &ForeignEncoder(session),
        &SqlCompileControl::unbounded(),
    ) {
        Err(PackageFreezeError::Write(reason)) => {
            assert!(reason.contains("writer recipe"), "{reason}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// A real sealed RAND-only subset; the finish binds no function, but the
/// compiler refuses an empty pure catalog. This is not the Server catalogue.
fn sealed_rand_subset() -> novarocks_functions::PureEngineFunctionCatalog {
    use crate::fixtures::functions::{Numeric, bundle_metadata, scalar_subset};
    scalar_subset(&bundle_metadata(&[&Numeric]), &["rand"])
}

/// The FE commit path is carrier-independent: the Root relation a compiled
/// TableFinish publishes -- the frozen relation names and types under the
/// program's own slots, nested child names included -- passes the
/// coordinator's exact-schema decoder unchanged, and a relation whose list
/// child is named otherwise does not.
#[test]
fn a_compiled_root_relation_passes_the_coordinator_exact_schema_decoder() {
    use arrow::array::{ArrayRef, BinaryArray, Int8Array, Int32Array, new_null_array};
    use arrow::record_batch::RecordBatch;
    use novarocks_execution::exec::chunk::{Chunk, ChunkSchema};
    use novarocks_local_program::{KernelAbiVersion, ProgramNodeKind};

    use crate::query_execution::write_result::{RootWriteDecodeContract, RootWriteResultDecoder};

    let (plan, session) = insert_values_plan();
    let control = SqlCompileControl::unbounded();
    let writes = author_frozen_writes(&plan, &session, &control).expect("frozen writes");
    let mut packages = extract(&plan, &writes).expect("checked packages");
    let finish = packages
        .remove(&p::FragmentId::new(2))
        .expect("finish fragment package");
    let connectors =
        novarocks_connector_api::PureConnectorProgramCatalog::<std::io::Error>::try_new(
            &[],
            vec![],
            &control,
        )
        .expect("empty connector catalog");
    let validated = novarocks_local_compiler::validate_fragment_connectors(
        Arc::new(finish),
        &connectors,
        &control,
    )
    .expect("the finish carries no connector recipe");
    let program = novarocks_local_compiler::compile_fragment(
        validated,
        &sealed_rand_subset(),
        novarocks_local_compiler::LocalCompileOptions {
            pipeline_dop: std::num::NonZeroUsize::new(1).expect("dop"),
            root_sink_dop: std::num::NonZeroUsize::new(1),
            kernel_abi: KernelAbiVersion::CURRENT,
            constants: crate::application::test_constant_policy(),
        },
        &control,
    )
    .expect("the finish fragment compiles");
    let ProgramNodeKind::TableFinish {
        root_result_layout, ..
    } = program.graph().nodes()[program.graph().root().index()].kind()
    else {
        panic!("the finish fragment roots at its TableFinish");
    };

    let root_chunk = |schema: novarocks_execution::exec::chunk::ChunkSchemaRef| {
        let arrow = schema.arrow_schema_ref();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int8Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![None, Some(0)])),
            Arc::new(Int64Array::from(vec![Some(2), None])),
            Arc::new(BinaryArray::from(vec![None, Some(b"staged".as_ref())])),
        ];
        for field in arrow.fields().iter().skip(4) {
            columns.push(new_null_array(field.data_type(), 2));
        }
        let batch = RecordBatch::try_new(arrow, columns).expect("root batch");
        Chunk::try_new_with_chunk_schema(batch, schema).expect("root chunk")
    };
    let ordinal = WriteTargetOrdinal::try_new(0).expect("ordinal");
    let mut decoder = RootWriteResultDecoder::for_test_local(
        RootWriteDecodeContract::try_new(
            &[ordinal],
            session.write_targets(),
            novarocks_result_types::PerKind::empty(),
        )
        .expect("decode contract"),
    );
    let chunk = root_chunk(
        ChunkSchema::from_compiled_layout(root_result_layout).expect("compiled root schema"),
    );
    decoder
        .apply_relation(chunk.schema().as_ref(), chunk.columns(), chunk.len())
        .expect("the compiled Root relation decodes");
    decoder.observe_root_eof().expect("eof");
    let set = decoder.finish().expect("a complete prepared write set");
    assert_eq!(set.row_count(), 2);
    assert_eq!(set.fragments(), &[(ordinal, b"staged".to_vec())]);

    // The decoder is exact: the verification columns have distinct roles.
    let mut drifted = root_result_layout
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    drifted[4] = Field::new("matched", DataType::Int64, true);
    let drifted = ChunkSchema::try_ref_from_schema_and_slot_ids(
        &arrow::datatypes::Schema::new(drifted),
        root_result_layout.slots(),
    )
    .expect("drifted schema");
    let mut decoder = RootWriteResultDecoder::for_test_local(
        RootWriteDecodeContract::try_new(
            &[ordinal],
            session.write_targets(),
            novarocks_result_types::PerKind::empty(),
        )
        .expect("decode contract"),
    );
    let chunk = root_chunk(drifted);
    assert!(
        decoder
            .apply_relation(chunk.schema().as_ref(), chunk.columns(), chunk.len())
            .is_err()
    );
}
