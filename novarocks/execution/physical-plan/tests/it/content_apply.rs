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

use novarocks_physical_plan::testkit::content_apply::{Shape, build};

#[test]
fn content_apply_rejects_inexact_content_position_routes_and_summary_authors() {
    for shape in [
        Shape::DifferentContentDomain,
        Shape::EmptyRoute,
        Shape::ForeignRouteOrdinal,
        Shape::MissingTargetPosition,
        Shape::MissingSummaryField,
        Shape::RelationalSummaryOutput,
        Shape::WrongAuthor,
    ] {
        assert!(build(shape).is_err());
    }
}
