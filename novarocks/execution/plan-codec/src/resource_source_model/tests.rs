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

//! Check the library identities read from the workspace lockfile.

use super::{LOCKED_ARROW_VERSION, locked_family, package_version};

#[test]
fn lockfile_resource_sources_follow_cargo_identity_without_certifying_geometry() {
    let source = include_str!("../../../../../Cargo.lock");
    assert!(locked_family(source.as_bytes()));
    // i256 Display uses fixed limbs in Arrow 60. Unrelated num-bigint
    // identities no longer belong to the constant-reader source model.
    assert!(locked_family(
        format!("{source}\n[[package]]\nname = \"num-bigint\"\nversion = \"999.0.0\"\n").as_bytes()
    ));
    assert_eq!(LOCKED_ARROW_VERSION, arrow::ARROW_VERSION);
    // A synchronized release change is an identity-consistency success,
    // not compatibility acceptance. No release/checksum is a guard policy.
    let current = format!("version = \"{LOCKED_ARROW_VERSION}\"");
    let changed = source.replace(&current, "version = \"999.0.0\"");
    assert!(locked_family(changed.as_bytes()));
    let split = source.replacen(
        &format!("name = \"arrow-array\"\n{current}"),
        "name = \"arrow-array\"\nversion = \"999.0.0\"",
        1,
    );
    assert!(!locked_family(split.as_bytes()));
    for member in ["arrow", "flatbuffers"] {
        let version =
            std::str::from_utf8(package_version(source.as_bytes(), member.as_bytes()).unwrap())
                .unwrap();
        let duplicate =
            format!("{source}\n[[package]]\nname = \"{member}\"\nversion = \"{version}\"\n");
        assert!(!locked_family(duplicate.as_bytes()));
        assert!(!locked_family(
            source
                .replacen(
                    &format!("name = \"{member}\""),
                    "name = \"missing-model-source\"",
                    1
                )
                .as_bytes()
        ));
    }
    // Select an actual required record rather than the first arbitrary crate.
    let arrow = source.find("name = \"arrow\"\n").unwrap();
    let tail = source[arrow..].replacen(
        "source = \"registry+https://github.com/rust-lang/crates.io-index\"",
        "source = \"git+https://example.invalid/fork\"",
        1,
    );
    let fork = format!("{}{tail}", &source[..arrow]);
    assert!(!locked_family(fork.as_bytes()));
    let tail = source[arrow..].replacen("checksum = \"", "checksum = \"invalid-", 1);
    assert!(!locked_family(
        format!("{}{tail}", &source[..arrow]).as_bytes()
    ));
}
