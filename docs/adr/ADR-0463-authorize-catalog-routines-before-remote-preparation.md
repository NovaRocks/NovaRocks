---
id: ADR-0463
title: "Authorize catalog routines before remote preparation"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 MYSQL-6 native SQL"
related: [ADR-0369, ADR-0453, ADR-0458, ADR-0459]
code-anchors:
  - "novarocks/sql/planner/src/compiler/table_changes.rs (TableChangesInvocation, prepare_calls)"
  - "novarocks/catalog/service/src/completion_facts/table_changes.rs (describe_query)"
  - "novarocks/query/statements/src/service/statement_session/trino_statement/catalog_procedure.rs (execute_catalog_procedure)"
  - "novarocks/connector/mysql/src/native.rs (NativeQuery, describe)"
---

## 问题

如何让用户在 MySQL 里完成聚合，再把结果与 Iceberg 的表连接？如何在同一套目录中执行变更和刷新元数据，保留调用者、命令效果和远端连接的边界？

## 背景与执行事实

表函数的列在分析外层表达式前就要确定。读取描述需要先向服务端提供原文。SQL 层无法从 MySQL 方言推导它依赖的对象和列，也不能据返回列判断远端效果。Trino 484 由目录提供查询表函数、执行和刷新过程。MySQL 驱动的预备响应包含列描述，单条预备命令有单独的执行阶段。

## 考虑过的选项

- 用 `LIMIT 0` 试跑或先消费一行。两者都会让分析发起执行，不能保持普通 EXPLAIN 的语义。
- 把原文当成物理表或解析其前缀来做底表授权。遇到方言表达式、视图或存储函数时，检查与远端真正使用的对象可能不同。

## 裁决

1. 目录控制面声明固定签名，FE 在该语句取得的同一代目录上解析。表函数沿用目录表函数的常量准备与补全。授权发生在复用已知结果和远端预备之前。每个存储调用保留有效主体和全路径累计的委托要求，进入视图只改变 SQL 检查身份。外层访问按普通规则检查。
2. MySQL 只用预备响应逐列绑定整份结果。执行端接收私有的原文和位置投影。唯一标签用原名加引号选取，重名时先重新预备核对标签序列，再用派生表列名列表定位。执行端按冻结签名检查结果，在只读连接内打开派生关系。没有原表统计、关系下推、裸执行重试或跨语句的描述复用。
3. CALL 沿原命令工作执行。FE 分别检查各过程的执行权限。变更通过独占连接预备并派发一条命令。派发前在原语句登记，最终 OK 到达时立即确认。断连或取消无法排除效果时保留未知状态。HTTP 只重放结果。刷新仅替换当前目录缓存，已有绑定保留其原始事实。

## 后果

授权入口等于允许用户借助目录账号使用 MySQL 自身能力，包括读取未被外层解析的对象。部署者须单独限制函数、过程和远端账号权限。物化视图刷新无法跟踪不透明查询的底表变化，暂不接受这种来源。原文随私有配方传送，新增诊断不输出原文。原始用户语句仍遵守查询历史的可见性规则。
