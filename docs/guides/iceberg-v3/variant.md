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

# 读取 Iceberg Variant 统计失败

如果错误消息带有这个页面的路径，说明表的某个历史 Schema 含有 Variant 列。部分外部引擎写入的 Variant 上下界统计可能无法读取。**这条提示不能单独确定原因**。

1. 保留原错误、查询 ID 和出错文件，先核实使用该文件的节点是否能访问存储，排除权限、网络和损坏问题。
2. 核对当前快照引用的 manifest 和历史 Schema。删除当前列不会改写旧 manifest。不要忽略统计错误或跳过文件。
3. 对照[Variant 统计诊断与读写限制](../../zh/user-guide/connectors/iceberg/variant.md#manifest-统计限制)，确认原始错误是否符合这一限制，再决定是否需要由可读写该表的引擎处理。

[返回 Iceberg 手册](../../zh/user-guide/connectors/iceberg/README.md)
