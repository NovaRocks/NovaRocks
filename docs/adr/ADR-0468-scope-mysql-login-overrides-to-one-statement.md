---
id: ADR-0468
title: "Scope MySQL login overrides to one statement"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 MYSQL-9 query credentials"
related: [ADR-0292, ADR-0369, ADR-0459, ADR-0463, ADR-0464]
code-anchors:
  - "novarocks/query/trino-http/src/request.rs (parse_extra_credentials)"
  - "novarocks/connector/types/src/query_credentials.rs (ExtraCredentials)"
  - "novarocks/query/statements/src/cancellation/decision.rs (StatementDecision)"
  - "novarocks/rpc/coordinator/src/creation_header.rs (AttemptCreationHeaderFacts)"
  - "novarocks/execution/worker/src/worker_task_execution/node_execution_host.rs (NodeExecutionFacts)"
  - "novarocks/connector/mysql/src/metadata.rs (Catalog)"
---

## 问题

同一 SQL 用户可能先用有权读取成本列的 MySQL 账号查询，再用只能看订单号的账号查询。同一目录上的 SQL 用户名、视图所有者和表名都不足以决定远端会话的权限。即使两次提供相同密码，换密后的新连接也可能被拒绝。

## 裁决

原始 POST 只在直接 HTTPS 或正确配置的可信代理入口接收额外凭据。FE 遵循 Trino 484 的逐字段覆盖，按静态目录版本和两个键名选择用户名和密码。只保留命中的字段，显式空值仍覆盖。版本包含解析后的键名。静态密码始终留在角色本机。SQL 授权按调用位置执行，进入定义者视图只切换检查身份。原生表函数仍须先获授权再读取描述。

原语句接管目录映射，每次实际调用按精确目录取值。覆盖请求的原始元数据缓存在请求范围内按目录运行实例隔离，包含名称、定义与缺失结果。读取、写入、DDL 和清理按次建连，认证失败直接报告。语句正常结算或超时截断时释放凭据映射。原操作已经取得的上下文可继续完成必要清理。结果重取、后台刷新及新语句不能从已结算的语句取得凭据。

FE 对每个节点执行按实际目录集合裁剪字段。建立消息的 `query_credentials` 与 S3 描述符分列，参与长度计量，内容不进入可打印身份或摘要。发送端检查实际 RPC 客户端的 TLS 和协调节点身份，普通 RPC 认证仍逐次执行。BE 只在语句和本次静态目录集合内安装，任务绑定读写时再选目录。原始建立重放要求保密材料相同。轮换 S3 描述符不替换登录字段，关闭时清除安装和重放材料。

## 影响

默认明文 RPC 可继续用于静态目录。涉及查询覆盖的分布式执行需要受保护的 RPC，纯 FE 操作不需要向 BE 转交登录信息。角色连接 MySQL 时单独执行该目录的 TLS 设置。配置方法见 [MySQL 查询级凭据](../guides/zh/user-guide/connectors/mysql.md#查询级凭据)。

跨句重新认证会增加建连成本。换密和撤权还会影响原操作的后续连接与补偿。撤销 DROP 后清理可能留下正式表和暂存表，不能借用服务账号弥补权限。只接受 NONE 重试策略。以后引入任务重算时，仍需区分成功写端、已发生的批次效果和结果未知的导入，禁止靠重复发送推测结果。
