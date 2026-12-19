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

use novarocks_cluster_types::{ReferenceHost, decode_ip_hostname};

/// Recognize the wildcard dial addresses in published RPC reference hosts.
/// DNS reference names may encode a literal or use a legacy numeric spelling.
pub fn is_unspecified_rpc_reference_host(host: &ReferenceHost) -> bool {
    match host {
        ReferenceHost::Ip(ip) => ip.to_canonical().is_unspecified(),
        ReferenceHost::Dns(name) => {
            decode_ip_hostname(name.as_str()).is_some_and(|ip| ip.is_unspecified())
                || matches!(url::Host::parse(name.as_str()), Ok(url::Host::Ipv4(ip)) if ip.is_unspecified())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ReferenceHost, is_unspecified_rpc_reference_host};

    #[test]
    fn wildcard_dial_addresses_are_recognized_across_reference_host_spellings() {
        for host in [
            "0.0.0.0",
            "::",
            "::ffff:0.0.0.0",
            "0",
            "0x0",
            "0-0-0-0.ip",
            "x0-0-0-0-0-0-0-0.ip",
        ] {
            assert!(
                is_unspecified_rpc_reference_host(&ReferenceHost::parse(host).unwrap()),
                "{host}"
            );
        }
        for host in [
            "192.0.2.7",
            "192-0-2-7.ip",
            "example.test",
            "catalog.ip",
            "2001:db8::",
        ] {
            assert!(
                !is_unspecified_rpc_reference_host(&ReferenceHost::parse(host).unwrap()),
                "{host}"
            );
        }
    }
}
