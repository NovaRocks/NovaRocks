// SPDX-License-Identifier: Apache-2.0

//! Decode field numbers independently of the generated client and its response reader.
use super::generated as rpc;
use thrift::protocol::{
    TBinaryInputProtocol, TBinaryOutputProtocol, TInputProtocol, TSerializable, TType,
};

fn fields(value: &impl TSerializable) -> Vec<(i16, TType)> {
    let mut bytes = Vec::new();
    value
        .write_to_out_protocol(&mut TBinaryOutputProtocol::new(&mut bytes, true))
        .unwrap();
    let mut input = TBinaryInputProtocol::new(bytes.as_slice(), true);
    let mut result = Vec::new();
    input.read_struct_begin().unwrap();
    loop {
        let field = input.read_field_begin().unwrap();
        if field.field_type == TType::Stop {
            break;
        }
        result.push((field.id.unwrap(), field.field_type));
        input.skip(field.field_type).unwrap();
        input.read_field_end().unwrap();
    }
    result
}

#[test]
fn all_three_structured_requests_can_select_the_catalog() {
    use TType::{List, String as Text, Struct};
    let named = Some("secondary".to_owned());
    let caps = rpc::ClientCapabilities::new(vec![rpc::ClientCapability::INSERT_ONLY_TABLES]);
    assert_eq!(caps.values[0].0, 2);
    let mut table = rpc::GetTableRequest::new("db".into(), "orders".into(), caps, named.clone());
    let mut stats = rpc::TableStatsRequest::new(
        "db".into(),
        "orders".into(),
        vec!["amount".into()],
        named.clone(),
        None,
    );
    let mut parts = rpc::PartitionsStatsRequest::new(
        "db".into(),
        "orders".into(),
        vec!["amount".into()],
        vec!["p=007".into()],
        named,
        None,
    );
    assert_eq!(
        fields(&table),
        [(1, Text), (2, Text), (3, Struct), (4, Text)]
    );
    assert_eq!(fields(&stats), [(1, Text), (2, Text), (3, List), (4, Text)]);
    assert_eq!(
        fields(&parts),
        [(1, Text), (2, Text), (3, List), (4, List), (5, Text)]
    );
    table.cat_name = None;
    stats.cat_name = None;
    parts.cat_name = None;
    assert_eq!(fields(&table), [(1, Text), (2, Text), (3, Struct)]);
    assert_eq!(fields(&stats), [(1, Text), (2, Text), (3, List)]);
    assert_eq!(fields(&parts), [(1, Text), (2, Text), (3, List), (4, List)]);
}
