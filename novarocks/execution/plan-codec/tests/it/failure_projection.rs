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

use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::FunctionBindingError;
use novarocks_plan_codec::{
    PhysicalEncodeError,
    ipc_flat_stream_v2::{FlatPoolResourceError, FlatReaderError},
    physical_binding_v2::BindingCodecError,
    physical_type_v2::TypeCodecError,
};
use novarocks_scalar_types::{
    CompileControlError, ValueTypeError, owned_resources::layout::LayoutResourceError,
};
use std::error::Error;

#[test]
fn complete_package_delegates_scan_overflow_and_original_nested_source() {
    use novarocks_connector_types::StaticConnectorScanError;
    use novarocks_plan_codec::{
        physical_package_v2::PackageDecodeError, physical_read_scan_v2::ReadScanCodecError,
        physical_schema_v2::SchemaCodecError,
    };
    let package = PackageDecodeError::Scan(ReadScanCodecError::Scan(
        StaticConnectorScanError::RetainedSizeOverflow,
    ));
    let projected = package.failure_fact();
    assert_eq!(
        projected,
        StaticConnectorScanError::RetainedSizeOverflow.failure_fact()
    );
    assert_eq!(projected.class(), FailureClass::Resource);
    assert_eq!(projected.resource().unwrap().limit, None);
    assert!(
        package
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<StaticConnectorScanError>()
    );
    let model = PackageDecodeError::Schema(SchemaCodecError::SourceModel(
        "resource exhausted cancelled",
    ));
    assert_eq!(model.failure_fact().class(), FailureClass::Invariant);
}

#[test]
fn constant_request_conversion_does_not_relabel_original_limit_as_control() {
    use novarocks_constant_types::ConstantError;
    use novarocks_physical_plan::ConstantReferenceError;
    use novarocks_plan_codec::physical_call_requests_v2::CallRequestCodecError;
    let original = ConstantError::Limit("actual constant profile bound");
    let expected = original.failure_fact();
    let error = CallRequestCodecError::from(ConstantReferenceError::Constant(original));
    assert_eq!(error.failure_fact(), expected);
    assert!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<ConstantError>()
    );
}

#[test]
fn nested_type_projection_preserves_actual_resource_and_source() {
    let error = BindingCodecError::Type(TypeCodecError::ValueType(ValueTypeError::TooDeep));
    assert_eq!(error.failure_fact(), ValueTypeError::TooDeep.failure_fact());
    assert!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<ValueTypeError>()
    );
    let source = BindingCodecError::Resource(LayoutResourceError::SourceModel);
    assert_eq!(
        source.failure_fact(),
        LayoutResourceError::SourceModel.failure_fact()
    );
    assert!(source.source().unwrap().is::<LayoutResourceError>());
    let resource = FlatReaderError::Projection(FlatPoolResourceError::ConstructionResource(
        LayoutResourceError::ArcBacking,
    ));
    assert_eq!(
        resource.failure_fact(),
        LayoutResourceError::ArcBacking.failure_fact()
    );
    assert!(
        resource
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<LayoutResourceError>()
    );
}

#[test]
fn ipc_reader_retains_sdk_error_without_becoming_row_arithmetic() {
    use arrow::error::ArrowError;
    let memory = FlatReaderError::Arrow(ArrowError::MemoryError("local SDK refusal".into()));
    assert_eq!(memory.failure_fact().class(), FailureClass::Resource);
    assert!(memory.source().unwrap().is::<ArrowError>());
    let external = FlatReaderError::Arrow(ArrowError::ExternalError(Box::new(
        std::io::Error::other("SDK-local cause"),
    )));
    assert_eq!(external.failure_fact().class(), FailureClass::Unexpected);
    assert!(
        external
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<std::io::Error>()
    );
    let arithmetic =
        FlatReaderError::Arrow(ArrowError::ArithmeticOverflow("reader contract".into()));
    assert_eq!(arithmetic.failure_fact().class(), FailureClass::Invariant);
}

#[test]
fn compiled_encoder_preserves_binding_and_control_authors() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let expected = cause.failure_fact();
        let encoded = PhysicalEncodeError::from(FunctionBindingError::Control(cause.clone()));
        assert_eq!(encoded.failure_fact(), expected);
        assert_eq!(
            encoded
                .source()
                .unwrap()
                .downcast_ref::<CompileControlError>(),
            Some(&cause)
        );
    }
    let source =
        FunctionBindingError::Constant(novarocks_functions::ConstantError::Limit("original bound"));
    let fact = source.failure_fact();
    let encoded = PhysicalEncodeError::from(source.clone());
    assert_eq!(encoded.failure_fact(), fact);
    assert_eq!(
        encoded
            .source()
            .unwrap()
            .downcast_ref::<FunctionBindingError>(),
        Some(&source)
    );
}
