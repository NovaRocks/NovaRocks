---
id: ADR-0458
title: "Bind MySQL metadata per statement"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 MySQL metadata and role-local credentials"
related: [ADR-0292, ADR-0351, ADR-0412]
code-anchors:
  - "novarocks/connector/mysql/src/metadata.rs (Catalog, Lookup)"
  - "novarocks/connector/mysql/src/discovery.rs (Binding)"
  - "novarocks/server/process/src/deployment_config/catalog_batch.rs (freeze_mysql, prepare_mysql)"
  - "novarocks/query/statements/src/system_tables/metadata_provider.rs (emit_observed)"
---

## 问题

同一张表在两条语句中可以有不同的列。怎样共享远端元数据，同时保留每条语句的类型设置、权限和目录版本？

## 背景与执行事实

MySQL 的 DECIMAL(40,8) 在默认策略下映射到 NUMBER。使用 STRICT 并忽略未支持类型时，这列会消失。只含这一列的表依然存在。将后一条语句的解释缓存成缺表会影响重置属性后的查询。相同远端账号也可能由有不同列权限的 FE 用户使用。

## 考虑过的选项

- **设计否决**　按目录名共享已解释的列清单。名称不能区分两代目录或两种会话设置，预先过滤的清单也无法供第二个用户安全复用。
- **成本否决**　对得到授权的每张表分别打开连接。Trino 484 的 DefaultJdbcMetadata 提供批量列举路径。这里沿用 FE 的表名筛选，按一页已授权名称读取，再交回原逐表列授权路径。

## 裁决

1. FE 和 BE 按同一公开静态定义安装本地材料。精确目录句柄选择角色实例。声明的凭据引用参与版本计算，解析后的凭据留在本角色。
2. 同代静态账号的实例缓存原始清单、列事实及按设置允许的确定缺失。名称映射独立过期。失效切换缓存实例，在途读保留原引用。
3. 查表、描述和列清单都使用原语句保留的目录绑定键及运行实例选择覆盖。保留提交身份、查询 ID、来源、追踪标记和时区。列事实与本次转换一起交给准备结果。
4. 点查精确定位远端名称，远端视图按表发现。列解释失败可在批量列清单中局部略过，点查保留原因。权限、取消、超时和连接故障仍沿原错误路径报告。
5. 本次只注册元数据。静态目录已经安装不能作为业务读写能力或已成功认证的证明。

## 接受的妥协（诚实记录）

开启缓存后，外部变更可能延迟可见。缓存命中仍要逐句重新解释列。连接默认要求加密，拒绝自动回退和自动重连。时区取连接建立时的固定偏移，不能表达地区跨夏令时变化。

## 何时重新评估

引入查询级远端凭据时，先按有效远端身份隔离或禁用缓存。开放写入时，所有改变对象定义的路径都须处理缓存失效。
