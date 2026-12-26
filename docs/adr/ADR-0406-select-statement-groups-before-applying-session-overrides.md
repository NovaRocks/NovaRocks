---
id: ADR-0406
title: "Select the statement group before applying session overrides"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
related: [ADR-0241, ADR-0298, ADR-0335, ADR-0362, ADR-0395]
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26, original request identity, statement preparation and queue admission in Trino 484"
code-anchors:
  - "novarocks/query/trino-http/src/request/resource_estimate.rs (decode)"
  - "novarocks/server/coordinator/src/query/trino_statement.rs (execute_trino_one_statement)"
  - "novarocks/resource/workload-control/src/admission.rs (queue_query)"
---

## 问题

一条语句的提交者、原文、实际执行的语句和生效的会话属性可能来自不同阶段。选组时应看哪些事实，什么时候才可以决定是否排队？

## 背景与执行事实

假设客户端在会话优先级为 3 时提交 `EXECUTE p`，而 `p` 定义为
`WITH SESSION query_priority = 0 SELECT 1`。按 Trino 484 的语义，选组时看到的正文是
`EXECUTE p`，类别是 `SELECT`，决定能否入队时读到的优先级是 0。
如果直接用 `EXPLAIN ANALYZE` 包住同一个查询，类别仍为 `SELECT`，申请名额时的优先级却是 3。

[原语句的许可](ADR-0335-admit-statements-once-and-release-on-consumption.md)覆盖全部子计算。
[首次领取的权限检查](ADR-0362-authorize-original-operations-with-role-local-policies.md)先于解析。
[资源组文件](ADR-0395-interpret-resource-group-files-as-trino-does.md)目前只做配置检查，选组只返回 `global`。

## 考虑过的选项

- **先准备并选组，再处理本句属性和排队，采用。** 可以按原文和有效类别同时选择，属性失败时没有占用名额。
- **只保存准备后的 SQL，设计否决。** 预处理展开会抹去调用名、原参数和尾部空白，也无法从有效类别还原外层调度作用域。
- **等获准后才处理顶层属性，设计否决。** 等待者会使用错误的优先级，队满也会遮蔽本应先报告的属性错误。提前单独提取优先级还会重复求值或改变授权次序。
- **仿照 Java 哈希表遍历顺序选择冲突估计，成本否决。** 客户端看不出哪个值会胜出，跨语言复刻容器顺序还会把结果绑定到 JDK 实现。

## 裁决

1. **原提交提供身份和请求事实。** POST 保留完整正文，包括注释、分号和尾部空白。来源保留缺省，标签区分大小写，按首次出现顺序去重。当前用户、用户组和原始用户来自原语句身份。认证用户名取入口认证器映射后的名字，包括 INSECURE 映射。没有认证上下文就保持缺失。后续 GET 不替换这些值，管理操作仍独立授权。
2. **估计在登记前解码。** 按报文顺序解码每项的值，原名相同时取最后一个已解码值。按英文大写识别资源后，不同拼写只合并换算后相等的值。执行和 CPU 时间各自取整到毫秒，峰值内存按字节计，缺省与零分开。坏编码、无效值、未知名称、冲突与超出有符号长整数表示范围均返回 HTTP 400，不登记查询。
3. **首次领取只选一次。** 保留请求头属性的前置授权。准备成功后用原文和有效 AST 的类别选组，准备失败不选。命名和即时执行沿用目标类别，普通解释取 `EXPLAIN`，分析解释沿内层分类，描述预处理语句取 `DESCRIBE`。只在选择期间借用条件，等待队列只接收选择结果和调度值。
4. **属性作用域由有效顶层决定。** 顶层 Query 的整批 `WITH SESSION` 在同一原语句下求值、授权一次，再绑定期限并申请名额。失败或取消沿原语句结算。两种解释保留内层期限规则，其余内层属性在获准后处理。描述和写命令也不继承子查询的调度值。
5. **只有实际入队要求正优先级。** `query_priority` 是有符号 INTEGER，内置默认 1。保留显式同值赋值的来源。关闭和原有生命周期检查仍有效。可直接运行时允许非正值。必须等待时先判断队满（131074），有等待位才检查正数（65536，`Query priority must be positive`）。两种容量相关拒绝均保留组，等待时间为零，不登记排队、授予或释放事件。默认组继续按 FIFO 唤醒。

## 接受的妥协（诚实记录）

- 顶层属性处理占用获准前的时间，可能早于期限绑定。原语句在此期间仍可取消。一次性保留标签索引增加了每次提交的内存开销。
- 484 对大小写冲突的估计可能按容器遍历次序取一个值，部分时间溢出会返回 500。这里统一报 400，客户端需要消除冲突或修正范围。
- 484 对非法整数会话头可能返回 65536。这里沿用会话属性错误 14，避免透传底层异常或原值。请求头属性仍在选组前授权，多个错误并存时，两端的报错次序可能不同。

## 何时重新评估

如果 Trino 对重复估计规定了稳定的覆盖次序，重新核对冲突处理。如果引入依赖优先级的排序策略，按该策略明确权重与同值顺序。若认证或属性规则允许在准备后改变身份，须重新决定选组使用的身份快照与授权时点。
