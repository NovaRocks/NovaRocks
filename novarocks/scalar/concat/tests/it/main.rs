// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

mod string_concat_core_tests {
    use novarocks_concat::*;
    use std::convert::Infallible;
    fn never<T>(result: Result<T, Infallible>) -> T {
        match result {
            Ok(value) => value,
            Err(never) => match never {},
        }
    }
    #[test]
    fn string_concat_core_fixed_null_bytes_and_order_oracle() {
        for (values, expected) in [
            (vec![Some("a"), Some(""), Some("é\0")], Some("aé\0")),
            (vec![Some("a"), None, Some("unread")], None),
            (vec![], Some("")),
        ] {
            let length = never(concat_length_observed(values.len(), &mut (), |_, i| {
                Ok(values[i])
            }));
            assert_eq!(
                length,
                expected.map_or(ConcatLength::Null, |s| ConcatLength::Value(s.len()))
            );
            if let Some(expected) = expected {
                let mut out = String::new();
                never(emit_concat_observed(
                    values.len(),
                    &mut out,
                    |_, i| Ok(values[i].unwrap()),
                    |out, text| {
                        out.push_str(text);
                        Ok(())
                    },
                    |_, _| Ok(()),
                ));
                assert_eq!(out, expected);
            }
        }
        for (values, expected) in [
            (vec![Some(","), None, Some(""), Some("x")], Some(",x")),
            (vec![Some("|"), None, None], Some("")),
            (vec![None, Some("unread")], None),
            (
                vec![Some("🧪"), Some("é\0"), Some("你好")],
                Some("é\0🧪你好"),
            ),
        ] {
            let length = never(concat_ws_length_observed(
                values.len(),
                &mut (),
                |_, i| Ok(values[i]),
                |_, _| Ok(()),
                |_, _| Ok(()),
            ));
            assert_eq!(
                length,
                expected.map_or(ConcatLength::Null, |s| ConcatLength::Value(s.len()))
            );
            if let Some(expected) = expected {
                let mut out = String::new();
                never(emit_concat_ws_observed(
                    values.len(),
                    &mut out,
                    |_| Ok(values[0].unwrap()),
                    |_, i| Ok(values[i]),
                    |out, text| {
                        out.push_str(text);
                        Ok(())
                    },
                    |_, _| Ok(()),
                ));
                assert_eq!(out, expected);
            }
        }
    }
    #[test]
    fn string_concat_core_masked_visit_refusal_and_byte_cap_are_exact() {
        let oversized = "x".repeat(1_048_577);
        let exact = "x".repeat(1_048_576);
        assert_eq!(
            never(concat_length_observed(1, &mut (), |_, _| Ok(Some(
                exact.as_str()
            )))),
            ConcatLength::Value(1_048_576)
        );
        assert_eq!(
            never(concat_length_observed(2, &mut (), |_, i| if i == 0 {
                Ok(Some(oversized.as_str()))
            } else {
                panic!("read after exceeded cap")
            })),
            ConcatLength::TooLong
        );
        assert_eq!(
            never(concat_ws_length_observed(
                3,
                &mut (),
                |_, i| Ok(match i {
                    0 => Some(oversized.as_str()),
                    1 => Some("solo"),
                    _ => None,
                }),
                |_, _| Ok(()),
                |_, _| Ok(())
            )),
            ConcatLength::Value(4)
        );
        let mut visits = vec![];
        let refused = concat_ws_length_observed(
            4,
            &mut visits,
            |visits, i| {
                visits.push(i);
                if i == 0 {
                    Ok(None)
                } else {
                    panic!("required read after NULL separator")
                }
            },
            |visits, i| {
                visits.push(i);
                if i == 2 {
                    Err("masked refusal")
                } else {
                    Ok(())
                }
            },
            |_, _| Ok(()),
        );
        assert_eq!(refused, Err("masked refusal"));
        assert_eq!(visits, [0, 1, 2]);
        let mut pieces = vec![];
        let refused = emit_concat_ws_observed(
            4,
            &mut pieces,
            |_| Ok("-"),
            |_, _| Ok(Some("x")),
            |pieces, text| {
                pieces.push(text);
                if text == "-" {
                    Err("sink refusal")
                } else {
                    Ok(())
                }
            },
            |_, _| Ok(()),
        );
        assert_eq!(refused, Err("sink refusal"));
        assert_eq!(pieces, ["x", "-"]);
    }
}
