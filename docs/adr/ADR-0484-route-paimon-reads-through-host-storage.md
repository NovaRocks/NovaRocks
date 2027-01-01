---
id: ADR-0484
title: "Route Paimon reads through role-local host storage"
domain: [provider-spi, storage]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: approved PAI2-02 read-only storage integration"
code-anchors:
  - "novarocks/server/process/src/deployment_config/catalog_batch.rs (prepare_paimon)"
  - "novarocks/connector/paimon/src/access.rs (Installation)"
  - "novarocks/connector/paimon/src/file_io.rs (Provider)"
  - "novarocks/connector/paimon/src/file_io/service.rs (ReadOnly)"
  - "novarocks/storage/fs/src/access.rs (FileReference)"
  - "novarocks/connector/paimon/src/resources/reader_pool.rs (Pool)"
---

## 问题

SDK 的 FileIOProvider 返回可执行任意存储动作的 OpenDAL Operator。角色持有的 S3 客户端可以访问同桶的其他路径，直接暴露它会扩大仓库权限。SDK 还会读取清单、旧 Schema、索引和删除向量，这些读取需要与数据文件遵守相同的准入与停止规则。

## 背景与执行事实

延续 ADR-0138、ADR-0453 和 ADR-0483 的只读、交付计量和来源约束。使用 SDK 公开的 Provider 与 MemoryPool。目录属于 NovaRocks 静态声明。保留旧 file 仓库的展示能力，不授予本地文件访问权。对象存储使用 fs.s3.enabled、s3.endpoint、s3.region、s3.path-style-access 和成对的 s3.aws-access-key、s3.aws-secret-key。fs.cache.enabled 默认为 false。

## 考虑过的选项

SDK 默认存储构造器可以减少接入代码，但会绕开角色本地签名、请求准入和共享文件服务。按表名或快照号生成页键没有对象代际证明。单独维护 Paimon 缓存会产生额外的失效协议。

## 裁决

先冻结整批声明，再用角色本地环境解析。目录代次包含生效仓库和非敏感存储语义。凭据与其引用名均不进入版本。凭据变更按部署重装生效，每次安装获得新磁盘作用域。

每个请求建立自己的 FileIO，检查原始地址、相对键、每个实际操作和列表返回项。保留百分号字面量。拒绝会被重写或越界的键。只暴露列表、属性和范围读取。数据读者固定一次打开时取得的条件。只有可以按原条件重新请求时，才允许授权后的页复用。缺少可靠条件就直读，条件冲突时失败。禁止用快照存活或不可变元数据标签替代普通对象的代际。

FE 继承语句取消与准入。BE 还必须持有该进程扫描服务签发的来源绑定。属性和范围请求经过该服务，物理输入由原交付点结算。读者停止时不取消同一任务的其他来源。ReaderState 持有 SDK 估算的预留，解码输出另计。SDK 负责表格式，角色间不发送客户端、凭据或页绑定。

## 接受的妥协（诚实记录）

未知长度的打开可能需要两次属性请求。静态签名使用现有 deployment-static 凭据选择，已签发凭据的在线撤销依赖部署重装。磁盘缓存的合格命中与回源字节需要独立验证。SDK 的估算不等同于整个进程的内存上界。

## 何时重新评估

SDK 改变 Provider、缓存或 MemoryPool 合同时重查全部入口。引入临时凭证、跨仓库授权或新存储协议前单独评审。回退先关闭消费者，再撤销注册和条件对象分支，保留原有 FS 页键。来源切换按 ADR-0483 逐包执行。
