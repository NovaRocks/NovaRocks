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

//! Nested paths travel as one preorder list.

use super::*;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};

struct Control;

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn path(
    key: &str,
    rows: Option<JsonPathRows>,
    children: Vec<JsonPathCall<ConstantReference>>,
    work: &mut CompileCheckpoints<'_>,
) -> JsonPathCall<ConstantReference> {
    let text = FunctionValueType::new(DataType::Utf8, true);
    JsonPathCall::try_new(
        JsonPathCallParts {
            mode: JsonPathMode::Lax,
            inputs: Box::new([JsonPathInput {
                value_type: text.clone(),
                format: JsonPathInputFormat::JsonValue,
            }]),
            nodes: Box::new([
                JsonPathNode {
                    subtree_start: 0,
                    step: JsonPathStep::Context,
                },
                JsonPathNode {
                    subtree_start: 0,
                    step: JsonPathStep::Member {
                        base: JsonPathNodeId::new(0),
                        key: Some(key.into()),
                    },
                },
            ]),
            result_type: text,
            policy: JsonPathPolicy::Items {
                on_error: JsonPathItemsError::Empty,
                nested: rows.map(|rows| JsonPathNesting { outer: true, rows }),
            },
            children: children.into_boxed_slice(),
        },
        ValueTypeStorageLifetime::pure(),
        work,
    )
    .unwrap()
}

fn read(
    input: &wire::JsonPathCall,
    work: &mut CompileCheckpoints<'_>,
) -> Result<JsonPathCall<ConstantReference>, Error> {
    decode(
        input,
        |_, _| Ok(FunctionValueType::new(DataType::Utf8, true)),
        &ValueTypeStorageLifetime::pure(),
        work,
    )
}

#[test]
fn nested_paths_keep_their_parents_and_order() {
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let pair = || Box::new([JsonPathRows::Path, JsonPathRows::Path]);
    let inner = vec![
        path("a1", None, vec![], &mut work),
        path("a2", None, vec![], &mut work),
    ];
    let children = vec![
        path("a", Some(JsonPathRows::Cross(pair())), inner, &mut work),
        path("b", None, vec![], &mut work),
        path("c", None, vec![], &mut work),
    ];
    let rows = JsonPathRows::Cross(Box::new([JsonPathRows::Path, JsonPathRows::Union(pair())]));
    let root = path("root", Some(rows), children, &mut work);

    let encoded = encode(&root, &[0; 12], &mut work).unwrap();
    let counts: Vec<_> = encoded.paths.iter().map(|path| path.child_count).collect();
    assert_eq!(counts, [3, 2, 0, 0, 0, 0]);
    assert_eq!(read(&encoded, &mut work).unwrap(), root);

    // Every path belongs to one parent, and only the first one has none.
    for counts in [
        &[2, 2, 0, 0, 0, 0][..],
        &[4, 2, 0, 0, 0, 0],
        &[3, 2, 0, 0, 0, 1],
        &[],
    ] {
        let mut damaged = encoded.clone();
        damaged.paths.truncate(counts.len());
        for (path, &count) in damaged.paths.iter_mut().zip(counts) {
            path.child_count = count;
        }
        assert!(read(&damaged, &mut work).is_err(), "{counts:?}");
    }

    let mut damaged = encoded.clone();
    let Some(wire::json_path::Policy::Items(items)) = &mut damaged.paths[0].policy else {
        panic!("the root combines its children");
    };
    let rows = &mut items.nested.as_mut().unwrap().rows;
    let counts: Vec<_> = rows.iter().map(|rows| rows.member_count).collect();
    assert_eq!(counts, [2, 0, 2, 0, 0]);
    rows[1].member_count = 1;
    assert!(read(&damaged, &mut work).is_err());
    work.finish().unwrap();
}
