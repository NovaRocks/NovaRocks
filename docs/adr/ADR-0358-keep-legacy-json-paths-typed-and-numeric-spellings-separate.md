---
id: ADR-0358
title: "Keep legacy JSON paths typed and numeric spellings separate from values"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-20
provenance:
  - "discussion: 2026-12-20 Trino 484 legacy JSON functions and client presentation"
code-anchors:
  - "novarocks/scalar/functions/src/legacy_json_path.rs (Path)"
  - "novarocks/scalar/json-functions/src/legacy/text.rs (Cursor)"
  - "novarocks/scalar/functions/src/json_value/presented_number.rs (PreparedNumber)"
  - "novarocks/sql/planner/src/compiler/root_render_type.rs (family_schema)"
---

## 问题

传统 JSON 函数在文本和原生值之间转换时，如何保留路径身份、实际读取范围和数字拼写，同时保持已有的比较与计算规则？

## 背景与执行事实

| 输入 | 消费方 | 可观察结果 |
|---|---|---|
| 字符路径 | 转换重载调用共享的 `Path::parse`，导航者按当前节点解释每一步 | `$[0]` 在对象上取名为 0 的成员，在数组上取首项。坏路径是转换错误，合法路径未命中返回 SQL NULL。 |
| VARCHAR 文档 | `TextScanner` 逐个读 token，`Cursor` 决定何时停止 | 对 `[1,` 取第 0 项可得到 1，取最后一项或求长度需要读到结尾，返回 NULL。 |
| 原生 JSON | `Node` 与 `Container` 读取已编码的成员 | 已经解析的 `1e+0099` 显示为 `1.0E99`，从原文数组直接取得的数保留 `1e+0099`。 |
| 客户端结果 | `family_schema` 读取完整列声明 | 结果可能包含任意层级的路径。首行或整列为空均不能证明该类型有客户端编码。 |

Trino 484 在传统函数中要求 JsonPath 形参。SQL/JSON 的路径请求由 ADR-0289 单独定义。两者的语法、求值时机和错误类别不同。传统函数在引用了首个标量后可以停止读取，而 `is_json_scalar` 必须确认只有一个完整的值。

## 考虑过的选项

- **设计否决**。以 VARCHAR 或物理二进制替代路径形参会丢失重载身份，交换后也无法判断哪个转换已经验证了路径。
- **设计否决**。入口统一调用整份解析会让坏尾部影响已命中的值，且过早丢失直接选择的数字拼写。
- **设计否决**。把原始字节用于相等和哈希，或为显示长数字提高 NUMBER 精度，都会改变既有数值关系。
- **成本否决**。在交换协议中传递预编译步骤可以减少重复解析，但会新增步骤格式、版本核对和嵌套存储成本。现阶段只传已验证的原文和独立类型。

## 裁决

1. **路径按需转换**。函数声明使用 JsonPath。普通转换和 TRY 转换共享词法规则，只有后者将坏路径置空。原表达式按参数顺序决定是否需要转换。内部以带名义标记的 LargeBinary 保存 UTF-8，使用时复核路径。该标记不授予反向转换、比较或存储能力。
2. **读取范围由消费方确定**。文本的负下标先确定长度，再读取目标。原生值按节点访问。容器按子树编码，文本直接取数才要求原拼写。Trino 484 的直接取数在 1000 位与 1001 位之间有可观察边界，符号、标点和小数开头的零不计入该位数。此规则仅用于所取数字，标量提取和计数仍按各自需求处理。
3. **呈现与计算分开**。有差异时用 `PRESENTED_NUMBER` 同时保存数字标量和拼写。读取时用同一数值规则复核两者。呈现可以输出 210 个 9，NUMBER 转换仍按 200 位有效数字舍入为 `1E+210`。比较和哈希使用计算值。
4. **按声明准入客户端结果**。递归检查 ClientRows 列，任何 JsonPath 均返回 NOT_SUPPORTED。内部交换及最终消费路径的函数不受此呈现限制。

## 接受的妥协（诚实记录）

Trino 484 可以输出空路径值，但非空路径和包含它的数组在参考 HTTP 响应的数据段发生中断。NovaRocks 连全空的路径列也拒绝，代价是少接受一类可返回 NULL 的查询，收益是发布首个数据页前即可确定整列是否能编码。按原文传递的路径需要再次校验。负下标可能扫描两遍文本，换取无需保留整个数组。保留数字拼写会增加传输字节和校验成本。

## 何时重新评估

- 上游定义了可稳定往返的路径列和嵌套结果编码时，重新验证非空、全空及分页结果，再调整客户端准入。
- 若剖析显示重复路径解析或负下标扫描占主要 CPU 成本，对比原文、批内复用及预编译步骤的内存和传输开销。
- 上游更改原文数字读取边界或精度时，分别比较直接取值、解析后取值、提取、等值、哈希和转换，再决定是否修改编码。
