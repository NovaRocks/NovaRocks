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
