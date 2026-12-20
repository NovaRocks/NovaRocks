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

# 表达式层遗留面

M06a-14 收回原清单中的表达式迁移项。运算符经共享定型选定目录重载，冻结包以原实参、效果与使用位置供 FE 常量求值和 BE 执行消费。词法绑定与首错合同见 [ADR-0281](../../../../adr/ADR-0281-argument-demand-preserves-sql-errors.md)，选型与转换分工见 [ADR-0244](../../../../adr/ADR-0244-operators-are-identified-catalogue-functions.md) 和 [ADR-0245](../../../../adr/ADR-0245-scalar-typing-finalizes-the-original-overload.md)。

| 构造 | 现行入口与规则 |
| --- | --- |
| 数值与时间算术 | SQL 和 Expression 在同一运算符下选择数值或时间重载。内部 LARGEINT 不参与二元算术。取负、比较、转换和聚合各按原声明准入。MV 撤回计数先经 CASE 判定旧行，再按 BIGINT 合并。见 [ADR-0328](../../../../adr/ADR-0328-unify-arithmetic-selection-and-retire-internal-wide-operators.md)。 |
| 比较与关系键 | 普通比较、混合显式转换、CASE、JOIN USING、子查询和 IMV 从各自原输入定型并保留原选定签名。普通浮点使用 IEEE 谓词等值。复合值和 NULL-safe 等值由各自已选内核执行。 |
| NOT、LIKE、IN、BETWEEN 和真值测试 | SQL 隐藏身份区分普通比较、真值与不定值。IN 冻结有序候选组。BETWEEN 对非平凡探测引入一次求值的 Let，布尔需求沿实际使用位置传播。 |
| 转换和 typed NULL | CAST、TRY_CAST、隐式转换与写入赋值保留原转换语境。共享定型保管 typed NULL，降级在实际端口复核选定结果。见 [ADR-0252](../../../../adr/ADR-0252-trino-casts-and-row-error-scopes.md)。 |
| 隐藏转换与时间语法 | `ExactPattern` 按原用途和完整类型定稿。普通时间重载使用有序候选，JSON 标量与构造器从族声明安装，路径保留独立调用协议。见 [ADR-0332](../../../../adr/ADR-0332-bind-hidden-scalars-by-purpose-and-freeze-their-environment.md)。 |
| 公开标量与专用语法 | 普通公开调用、字符转换和参数校验由已安装作者定稿。解析器保留 ROW、日期时间与其它专用语法的原投影。时间调用保留已冻结的时区、精度和语句环境。见 [ADR-0256](../../../../adr/ADR-0256-temporal-calls-freeze-overloads-and-selected-row-effects.md)。 |
| 聚合、窗口、表函数与 MV 状态 | SQL 读取原目录及稳定重载。实参转换、生命周期与准备仍沿实际关系调用 ABI。MV 状态算法保留自己的输入和产物责任。 |
| 高阶函数与 Lambda | 按参数位置绑定每个 Lambda 的形参、返回类型和捕获列。例如 [`reduce`](../../user-guide/functions/collections.md#reduce) 按数组顺序传递状态，更新函数和结果函数分开绑定。见 [ADR-0354](../../../../adr/ADR-0354-bind-ordered-lambda-arguments-and-carry-state-between-requests.md)。 |
| AST 整数常量 | 窗口界和内部快照范围共享解析后受检求值。两个入口保留各自原位置与错误投影。公开 VERSION AS OF 沿原字面量合同。 |

Unary、Binary、InList、Between、Like 和 IsTruthValue 已退出冻结表达式词汇。原 wire 标签永久保留。老版本的值需求、行错误与 MV 刷新影响见 [ADR-0281 的版本影响](../../../../adr/ADR-0281-argument-demand-preserves-sql-errors.md#版本影响)。
