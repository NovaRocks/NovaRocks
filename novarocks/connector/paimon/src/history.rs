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

//! SQL has already evaluated the request in the statement time zone.
use crate::catalog::ordinary;
use novarocks_connector_api::connector::ConnectorHistorySelector as Choice;
use novarocks_connector_types::{ConnectorError as Error,ConnectorErrorKind as Kind};

fn refused()->Error{Error::new(Kind::Unsupported,"Paimon history requires a positive snapshot id, an evaluated instant or an unambiguous main-branch tag")}

fn option(choice:&Choice)->Result<(&'static str,String),Error>{
    match choice{
        Choice::SnapshotId(n) if *n>0=>Ok(("scan.snapshot-id",n.to_string())),
        Choice::TimestampMillis(ms)=>Ok(("scan.timestamp-millis",ms.to_string())),
        Choice::NamedReference(name) if ordinary(name)&&name!="main"=>Ok(("scan.tag-name",name.clone())),
        _=>Err(refused()),
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn named_numbers_never_become_snapshot_ids(){
        assert_eq!(option(&Choice::NamedReference("17".into())).unwrap().0,"scan.tag-name");
        assert_eq!(option(&Choice::SnapshotId(17)).unwrap().0,"scan.snapshot-id");
        assert_eq!(option(&Choice::TimestampMillis(-1)).unwrap().1,"-1");
        assert!(option(&Choice::SnapshotId(0)).is_err());
        for name in ["../escape","","main","a@dev","name$files"]{
            assert!(option(&Choice::NamedReference(name.into())).is_err());
        }
    }
}
