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

# 修改一个有多种输入类型的函数

[开发入口](README.md) · [用户函数参考](../../user-guide/functions/README.md) · [选择测试](../testing/README.md)

用 `reverse` 追踪同名函数怎样处理文本、字节和数组。与[读取当前用户组](README.md)相比，这里还需要根据实参选择实现。下面的例子无需外部表。

准备自己动手时，可以[安装一个临时文本标量](scalar-practice.md)。

## 先固定用户能看到的行为

```sql
SHOW FUNCTIONS LIKE 'reverse';
SELECT reverse('沪A'), to_hex(reverse(X'4142')), reverse(CAST(NULL AS VARCHAR));
SELECT reverse(ARRAY[1,2,3]);
SELECT reverse(42);
```

应看到三项公开重载。第二条返回 A沪、4241、NULL，第三条返回 [3,2,1]。最后一条是反例，当前返回 `FUNCTION_NOT_FOUND`。一种实参写法失败时，先区分根本没有这个函数名、参数个数不对、类型无法匹配三种情况。

## 从声明到实现

1. 在[字符串包入口](../../../../../novarocks/scalar/string-functions/src/lib.rs)找 `reverse::definition()`，进入[重载声明与行计算](../../../../../novarocks/scalar/string-functions/src/reverse.rs)。`varchar(x)` 保留宽度，二进制输入仍返回 VARBINARY。两项声明分别绑定 `ReverseText` 和 `ReverseBinary`。
2. 到[集合包](../../../../../novarocks/scalar/collection-functions/src/structure.rs)找 `Profile::new("reverse")`。它贡献 `array(T)` 的实现，保留元素的逻辑类型。排查数组行为时要走这一条路径。
3. [内建组合](../../../../../novarocks/scalar/builtin-functions/src/lib.rs)引入各函数包。[签名](../../../../../novarocks/scalar/functions/src/signature.rs)和[重载选择](../../../../../novarocks/scalar/functions/src/overload_selection.rs)影响不同包的同名声明。增加重载时检查原来能绑定的调用是否改变了选择。
4. 查看[行接口](../../../../../novarocks/scalar/functions/src/authoring/row/)和[表达式求值](../../../../../novarocks/scalar/expression/src/evaluator/)。调用方按声明传递参数、行选择和输出写入器。文本实现按字符反向遍历，二进制实现按字节倒序。多字节文本最容易暴露错误的字节处理。

## 修改前列一张输入表

| 输入 | 要保护的结果 | 最接近的验证层 |
|---|---|---|
| `'沪A'` 和空串 | 按字符处理，空串长度不变 | 文本行函数与真实 SQL |
| `X'0041'` | 输出字节为 41、00，保留零字节 | 字节写入器与 `to_hex` |
| `ARRAY[1,NULL,3]` | 位置倒转，元素类型和空项保留 | 集合实现与输出列类型 |
| 整个实参为 NULL | 严格空值语义，结果为 NULL | 行选择与向量化求值 |
| 不匹配的参数 | 拒绝阶段和错误名不漂移 | 分析器、SQL 错误断言 |

涉及可失败、依赖会话或按需取值的函数时，先核对[登记接口](../../../../../novarocks/scalar/functions/src/authoring.rs)中的行为声明。不能直接照搬 `reverse` 的不可变、无自身行错和严格空值设置。新增普通重载时使用现有函数包和组合方式，避免在 SQL 分析器另外维护一份名字清单。

## 检查改动范围

从仓库根定位函数及已有回归例。

```bash
rg -n 'reverse::definition|Profile::new\("reverse"\)' novarocks/scalar
rg -n 'reverse\(' tests/sql/correctness/function/sql/function_intrinsic_admission.sql
```

[现有 SQL 用例](../../../../../tests/sql/correctness/function/sql/function_intrinsic_admission.sql)中的 `WHERE FALSE` 可以测试绑定和拒绝，但没有实际输出行。修改算法后还要加入能执行到目标行的输入，比较[结果文件](../../../../../tests/sql/correctness/function/result/function_intrinsic_admission.result)。测试固定宽度字符的投影还需检查补空格和截断。

若公开声明变化，按[贡献说明](../contributing/README.md#维护生成资料)重建签名索引，复查 SHOW、调用结果和文档示例。只改实现时也要检查列类型、NULL 和错误行为。

## 逐个对照 Rust 接口

[Trino 484 的函数开发文档](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/develop/functions.md)从怎样注册、怎样声明类型、怎样处理空值和怎样实现参数化函数切入。NovaRocks 的入口在 Rust 工作区。这里用已经安装的三个实现回答这些问题，不能把 Trino 的 Java 插件装进服务。

| 关心的问题 | 在本例中读什么 | 修改时应保留什么 |
|---|---|---|
| 同名声明在哪里合并 | [contribute_builtin_functions](../../../../../novarocks/scalar/builtin-functions/src/lib.rs) 依次收集函数包，最后调用 `finish_partial_scalars` | 登记顺序、可见性、重载选择和实际安装一致。只在一个包里看到两条不能据此删除另一条 |
| 文本与二进制怎样共用声明 | [definition](../../../../../novarocks/scalar/string-functions/src/reverse.rs) 生成 `ScalarPartialDefinition`，用 `ScalarOverload` 关联 `Signature`、效果、实现身份和 `ScalarImplementation::Row` | 两条分别使用 `RowKernelFactory::new(ReverseText)` 和 `RowKernelFactory::new(ReverseBinary)`。公开名相同，输入和输出的逻辑类型不能互换 |
| 准备阶段怎样使用已选类型 | `RowFunction::prepare` 接受 `ScalarCallContract`。文本实现核对固定字符宽度，保存 `Option<usize>`，行计算使用 `TextWriter` | 编译期契约不一致应报告程序错误。内部宽度处理不等于又发布了一条 CHAR 重载 |
| 数组的 T 由谁决定 | [structure.rs](../../../../../novarocks/scalar/collection-functions/src/structure.rs) 中 `Profile::new("reverse")`、`with_direct_array_input(0)` 和 `ScalarResultType::Argument` 选择实参 0 的结果类型 | 保留嵌套布局与可空性。`Reverse::evaluate` 用 `check_append` 检查数量，按反向索引用 `copy_layout_from` 写各项。整个数组为 NULL 与一个元素为 NULL 要分开验证 |
| 调用失败怎样传递 | [行协议](../../../../../novarocks/scalar/functions/src/authoring/row.rs) 的 `RowResult`、`RowFailure` 和 [绑定决定](../../../../../novarocks/scalar/functions/src/overload_selection.rs) | 无匹配的调用在执行前拒绝。调用的行错误与宿主取消、资源失败和无效程序分别处理，不能全部改写成 NULL |

下面两条检查 SQL 结果和列声明。第二条没有行，仍可从响应的 columns 检查类型。

```sql
SELECT reverse(CAST(NULL AS VARBINARY)), reverse(CAST(NULL AS ARRAY(INTEGER))), reverse('');
SELECT reverse(ARRAY[1]) AS reversed_array WHERE FALSE;
```

第一条依次是 VARBINARY 的 NULL、ARRAY(INTEGER) 的 NULL 和 VARCHAR(0) 的空串。第二条应保留 `array(integer)`。另试 `SELECT reverse(1, 2) WHERE FALSE`，应在绑定时报 `FUNCTION_NOT_FOUND`。已有[混合目录测试](../../../../../novarocks/scalar/builtin-functions/tests/it/mixed_catalogue.rs)还包含非 UTF-8 字节。按[最小回归](../testing/reference.md)验证名字与精确身份两条调用路径。

新增同族函数时从相应包的贡献入口进入。先判断是否需要新签名、不同的空值需求、按需求值或会话环境，再选择行实现、整批计算或专用聚合与窗口接口。更新公开索引时，分别核对[按码点](../../user-guide/functions/strings.md#reverse-文本)、[按字节](../../user-guide/functions/binary.md#reverse-字节)和[按元素](../../user-guide/functions/collections.md#reverse-数组)的结果说明。
