---
id: ADR-0482
title: "Separate Hive Metastore connection failover from read retries"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 Hive Metastore connection policy"
related: [ADR-0292, ADR-0481]
code-anchors:
  - "novarocks/connector/hive-metastore/src/endpoints.rs (candidates)"
  - "novarocks/connector/hive-metastore/src/transport.rs (round, on_endpoint)"
  - "novarocks/connector/hive-metastore/src/retry.rs (Budget)"
  - "novarocks/connector/hive-metastore/src/tls.rs (prepare)"
  - "tests/system-test-runner/src/scenarios/hive_hms_failover.rs (HiveHmsFailover)"
---

## 问题

两个地址提供同一个 HMS。关闭方法重试后，首地址拒连、固定用户名初始化失败、查表回包超时，
分别能否尝试第二个地址？调用方怎样知道实际请求了哪个服务？

## 背景与执行事实

[ADR-0481](ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)
要求在实际调用的连接上以固定用户名初始化。HMS 连接可能因拨号、证书或初始化失败而不可用。
这些失败不代表查表请求已发送。反过来，业务请求已发时，切到另一台机器调用一次仍算重试。

Trino 484 的
[客户端工厂](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/metastore/thrift/StaticTokenAwareMetastoreClientFactory.java#L90-L134)
按地址健康取得客户端，
[方法调用方](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/metastore/thrift/ThriftHiveMetastore.java#L298-L318)
另外判断重试。原语句可能在等待任一步时停止。

## 考虑过的选项

1. 每次拨号消耗一次方法机会。计数简单，但零次重试下永远无法在首次拒连后使用备用服务，按语义否决。
2. 在一轮内对每种错误都换地址。能容忍回复丢失，但会隐式重发已执行的读取，按语义否决。
3. 安装实例持有健康状态，每个逻辑读取持有重试预算。可同时解释选址和实际发送，采用。

## 裁决

**逐地址准入。** 按剩余退避、最近失败时间和配置顺序取得本轮候选。每次都用实际服务申请原请求准入。
拒绝准入立即结束。拨号、握手或初始化失败才可在本轮换址。每个连接都要完成适用的初始化。
全部失败返回建连错误并附末次原因。各次安装单独跟踪健康，排序期间不等网络，也不为退避主动探活。

**逐方法决定。** 业务调用失败结束本轮。缺失直接返回，读字段还在收到 MetaException 时结束。
[重试驱动](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/metastore/thrift/RetryDriver.java#L108-L144)
在可重试失败后核对轮数与累计时间，等待含抖动的延迟。查表方法兼容选择沿用原预算。
拨号、握手、读取和退避服从原请求取消及可缩短的期限。传输首次成功写入字节才记录相应方法的发送。

**身份校验。** 启用 TLS 时从角色本地显式信任文件加载 PEM 证书，按 URI 校验 DNS 名或 IP。
可选客户端身份使用合并的证书与私钥文件，支持加密 PKCS#8。安装时核对私钥、证书与有效期。
握手失败不关闭校验，不切换明文。

## 接受的妥协（诚实记录）

与 484 的原始套接字行为有差异，受信证书没有覆盖访问主机时也会失败。这避免把固定身份和元数据请求发给错误主机。
暂不支持 Java 密钥库。连接独占使每次重试都要重新握手和初始化。真实发送只能证明本地写入，
在远端是否收到完整请求要另取证据。

## 何时重新评估

有实际 Java 密钥库部署需求、引入其他认证协议、接入有外部效果的操作或发现握手开销主导查询耗时后，
分别复核凭据格式、初始化边界、可重试条件和连接复用。
