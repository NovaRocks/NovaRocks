<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# SQL 与 System 功能目录

功能 ID 表示一个可独立选择的行为领域，例如 `limit`。在 [catalog.toml](catalog.toml)
中给每个 ID 写一行英文描述。相邻领域容易混淆时，用 `boundary` 说明归属。
只有领域内的行为经常被独立修改，且合并选择带来明显运行成本时，才拆成更细的词条。
点号用于组织 ID。runner 始终按完整 ID 匹配。

SQL 用例在 `suite.toml` 中继承 `[functional].primary`。用
`[case_functions.<stem>]` 覆盖主功能或添加次功能。System 场景用
`Scenario::features()` 声明。每个成员有一个主功能。添加次功能时，成员须有保护
该领域的独立断言。

使用下面的命令从同一次准备的两个 runner 刷新本页和 SQL suite 表。加上 `--check`
可检查生成区是否需要更新。

```bash
python3 tools/ci/functional-catalog-map.py --prepared "$OUT/inputs"
```

## 按功能查找成员

<!-- functional-catalog-map:start -->
<!-- functional-catalog-map:end -->
