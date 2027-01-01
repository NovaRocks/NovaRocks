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

//! SystemRead currently materializes an entire relation before returning.
//! No product reader can accept this without bounded intermediate storage.
pub(crate) fn suffix(value:&str)->Option<(&str,&'static str)>{
    let (table,suffix)=value.rsplit_once('$')?;
    if !crate::catalog::ordinary(table){return None;}
    ["snapshots","schemas","partitions","files"].into_iter().find(|s|s.eq_ignore_ascii_case(suffix)).map(|kind|(table,kind))
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn suffixes_do_not_allow_arbitrary_sdk_system_names(){
        assert_eq!(suffix("t$SNAPSHOTS"),Some(("t","snapshots")));
        for name in ["t$tags","t@dev$files","t$schemas$files","$files","files"]{
            assert_eq!(suffix(name),None);
        }
    }
}
