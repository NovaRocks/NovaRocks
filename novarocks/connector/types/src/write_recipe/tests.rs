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

//! Exercise the private reservation failure path and the original storage
//! field check inside the unobserved writer constructor.

use super::ConnectorWriteRecipeDraft;
use crate::owned_copy::{ObservedCopy, OwnedCopy};
use crate::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorErrorKind, ConnectorName, ConnectorWriteBinding,
    ConnectorWriteFieldToken, PureConnectorCompileError, WriterOwnedResourceFacts,
};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        trace.push(units);
        if let Some((index, error)) = self.stop.clone()
            && at == index
        {
            return Err(error);
        }
        Ok(())
    }
}

fn envelope() -> (ConnectorWriteBinding, ConnectorEncodedPayload) {
    let selected_catalog_name = CatalogName::try_from_canonical("lake").unwrap();
    let catalog = CatalogHandle::new(
        selected_catalog_name.clone(),
        CatalogVersion::from_bytes([7; 32]),
    );
    let connector = ConnectorName::parse("iceberg").unwrap();
    let binding = ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(connector, catalog, ConnectorCodecCategory::WriteHandle),
        bytes::Bytes::from(vec![42; 777]),
    );
    (binding, payload)
}

#[test]
fn captured_actual_reserve_refusal_keeps_resource_before_every_late_cause() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Control {
            stop: Some((1, cause)),
            ..Default::default()
        };
        let mut work =
            CompileCheckpoints::try_new(&control, CompilePhase::ConnectorValidation).unwrap();
        let mut admit = |_: &WriterOwnedResourceFacts| Ok(());
        let mut context = ObservedCopy::new(1024 * 1024, &mut admit, &mut work).unwrap();
        // This executes the actual std fallible reserve and captures its
        // unrepresentable-capacity refusal, without allocating a giant buffer.
        let reservation = Vec::<u8>::new().try_reserve(usize::MAX);
        assert!(reservation.is_err());
        let failure = context.reserve_exit(reservation).unwrap_err();
        assert!(matches!(
            failure,
            PureConnectorCompileError::Control(CompileControlError::ResourceExhausted)
        ));
        assert_eq!(*control.trace.lock().unwrap(), vec![0]);
    }
}

#[test]
fn borrowed_writer_projection_checks_its_real_source_field_layout() {
    let (binding, payload) = envelope();
    let source_field = Field::new("payload", DataType::FixedSizeBinary(4), false);
    let input_type = novarocks_scalar_types::FunctionValueType::new(DataType::Binary, false);
    let storage_type =
        novarocks_scalar_types::FunctionValueType::new(DataType::FixedSizeBinary(4), false);
    let fields = [crate::ConnectorWriteFieldRef::new_typed_with_storage(
        ConnectorWriteFieldToken::from_bytes([9; 32]),
        &source_field,
        &input_type,
        Some(&storage_type),
    )];
    let input = crate::ConnectorWriteInputRef::Data { fields: &fields };
    let result = ConnectorWriteRecipeDraft::try_new_core(
        &binding,
        super::PayloadSource::Borrowed(&payload),
        &input,
        &mut crate::owned_copy::PlainCopy,
    );
    assert_eq!(
        result.unwrap_err().kind(),
        ConnectorErrorKind::InvalidRequest
    );
}
