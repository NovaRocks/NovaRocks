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

//! SQL white-box inputs. Keep the borrowed metadata alive for request fixtures
//! that escape their constructors, and install only explicitly named authors.

pub(crate) use novarocks_aggregate_functions::AggregateFunctions as Aggregate;
pub(crate) use novarocks_collection_functions::CollectionFunctions as Collection;
pub(crate) use novarocks_conversion_functions::ConversionFunctions as Conversion;
pub(crate) use novarocks_json_functions::JsonFunctions as Json;
pub(crate) use novarocks_mv_functions::MvFunctions as Mv;
pub(crate) use novarocks_numeric_functions::NumericFunctions as Numeric;
pub(crate) use novarocks_string_functions::StringFunctions as Text;
pub(crate) use novarocks_system_functions::SystemFunctions as System;
pub(crate) use novarocks_temporal_functions::TemporalFunctions as Temporal;
pub(crate) use novarocks_value_functions::ValueFunctions as Value;
pub(crate) use novarocks_window_functions::WindowFunctions as Window;

// The engine rejects empty catalogues. Statements without any builtin call use
// only the framework identity, keeping every product name absent.
pub(crate) use novarocks_functions::testkit::TextIdentity as Identity;

macro_rules! test_metadata {
    ($($family:ident),* $(,)?) => {{
        static METADATA: std::sync::LazyLock<novarocks_functions::EngineFunctionCatalog> =
            std::sync::LazyLock::new(|| novarocks_functions::testkit::bundle_metadata(
                &[$(&$crate::test_catalogue::$family),*],
            ));
        &*METADATA
    }};
}

macro_rules! sql_catalog {
    ($($family:ident),* $(,)?) => {
        test_metadata![$($family),*] as &dyn $crate::compiler::SqlFunctionCatalog
    };
}

macro_rules! installation {
    ($($family:ident),* $(,)?) => {{
        static FUNCTIONS: std::sync::LazyLock<std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>> =
            std::sync::LazyLock::new(|| novarocks_functions::testkit::installed_bundles(
                &[$(&$crate::test_catalogue::$family),*],
            ));
        &*FUNCTIONS
    }};
}

macro_rules! installed {
    ($($family:ident),+ $(,)?) => {
        std::sync::Arc::clone(installation![$($family),+])
    };
}

mod conservative;
pub(crate) use conservative::Conservative;
