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

# CPA-7b 在途分支迁移

本工具与 CPA-7b 合入版一同冻结。CPA-10 删除目录后仍从 CPA-7b 的实际合入提交取回。
更早的 CPA-12 工具来自 #1414 的合入提交
`a20530b15e665a2cb7f00835aeed4103aed670ee` 的 `tools/cpa-12/`。

先保存分支改动和新增文件，记录原提交。若尚未合入 CPA-7，先变基到含 #1516 且未改名的主线
（通常为 CPA-7b 合入提交的第一父提交）。把 `attempt` 设为树外独占目录，
`cpa7b_commit` 设为已取回的完整合入提交。以下命令在待迁移仓库根执行。

```bash
mkdir "$attempt/replay"
git archive "$cpa7b_commit" tools/cpa-7b | tar -x -C "$attempt/replay"
tool="$attempt/replay/tools/cpa-7b"
python3 "$tool/migrate.py" preview --root "$PWD" --out "$attempt/preview"
```

核对报告中的定义、命中和文件移动。已迁移的树跳过应用。混合、冲突或协议不符时，
在副本中确认变更并恢复完整原输入，或人工完成剩余合并。预览确认后只应用一次。

```bash
python3 "$tool/migrate.py" apply --root "$PWD" --out "$attempt/applied"
python3 "$tool/audit.py" --root "$PWD" --out "$attempt/audit"
```

逐项检查残留、分支新增的绑定和派生名，合并重复导入与重导出，编译受影响的包。
若写入中断，保留现场，从原提交恢复到新副本重放。不要对半成品再次执行。
纯改名检查点保留计划包绑定第 3 项。提交本地检查点后再变基到已含完整 CPA-7b 的主线，
核对目录名从句柄读取、独立身份检查、原始字节拒绝及观察输出。重新编译和测试。
协调端、工作端、生成客户端、监控及脚本须同版部署，回退整个版本。

## 表与工具

每域一份 JSON。单表只读预览可加 `--map control`、`--map connector` 或 `--map operator`。
`groups` 每组有 `reason` 和 `paths`（仓库相对路径，fnmatchcase 的星号可跨目录）。
`exclude` 排除同形异义的路径，`contains` 为文件级任一子串预筛。
`keep` 是原文保护正则列表。其余按优先级依次为 `regex`（支持 match.expand）、
`words`（ASCII 完整标识符）、`roots`（可在复合名称中出现的词根）。
三者都是原名到目标名的字典，在同一原文上匹配。同优先级冲突写入前报告。
`moves` 是文件或目录路径到新路径的字典。按原路径选择规则，移动前统一核对目标。
`audit` 列出复查正则。残留报告不解析类型，另须沿构造、持有、返回、调用和输出复核。

`idl` 每行给出文件、原全限定名称、编号（无编号用 `-`）和新短名。
`migrate.py export-names --out names.tsv` 导出基于原定义的预期。
用当前 Cargo 构建产出的 prost_reflect 编译 compare-descriptors.rs，
传入 `--before 原目录 --after 新目录 --names names.tsv --phase rename`。
两个目录都应含共享协议和 MV 持久化的原生描述集。去重后使用 `--phase final`，
仅在原绑定的第 3 项上接受删除并预留。持久集一直按原名核对。
