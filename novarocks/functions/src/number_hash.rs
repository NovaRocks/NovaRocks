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

use novarocks_type_contract::NumberRef;

/// NUMBER's interoperable type hash for consumers such as checksum.
pub fn number_xxhash64(value: NumberRef<'_>) -> u64 {
    xxhash_rust::xxh64::xxh64(value.xxhash64_input(), 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_type_contract::Number;

    #[test]
    fn number_type_hash_matches_reference_vectors() {
        // Reference values from NumberType's XX_HASH_64 operator.
        let inputs = [
            ("0", 0xeab9_dc66_b2d8_5510),
            ("-0e999", 0xeab9_dc66_b2d8_5510),
            ("1", 0x196f_f9a7_839b_e841),
            ("1.00", 0x196f_f9a7_839b_e841),
            ("-1.25", 0x2873_41c9_5bee_6166),
            ("128", 0xab2c_26ea_edfa_6cac),
            ("255", 0x2d61_0ae5_0c93_e436),
            ("256", 0x271d_69da_7de1_9523),
            ("+Infinity", 0x8cdb_bdc9_7e3f_fb46),
            ("-Infinity", 0x025c_6371_21e3_6a32),
            ("NaN", 0x4dfc_f311_f47b_385d),
            ("1e16384", 0xeec1_7248_e4d1_e57e),
            ("1e-16383", 0x6712_3470_8cfc_74ad),
            (
                "12345678901234567890123456789012345678901",
                0x1e45_2b0d_5c63_22cc,
            ),
        ];
        for (text, expected) in inputs {
            let number = text.parse::<Number>().unwrap();
            assert_eq!(number_xxhash64(number.as_number_ref()), expected, "{text}");
        }
        let hundred_digits = "2".repeat(198);
        for (text, expected) in [
            (format!("1{hundred_digits}3"), 0x1ede_e339_4e22_a133),
            (format!("1{hundred_digits}35"), 0x5477_284e_ef45_4f2c),
            (format!("-1{hundred_digits}35"), 0x5561_83ff_7fd1_2b1e),
            (format!("{}5", "9".repeat(200)), 0x14ed_c08a_0b2e_9f62),
        ] {
            let number = text.parse::<Number>().unwrap();
            assert_eq!(number_xxhash64(number.as_number_ref()), expected, "{text}");
        }
    }
}
