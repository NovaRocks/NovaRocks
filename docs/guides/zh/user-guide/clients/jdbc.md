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

# 在 Java 应用中使用 Trino JDBC 484

[客户端选择](README.md) · [Trino HTTP](http.md) · [身份与 TLS](../security/README.md)

按[驱动下载步骤](README.md#jdbc-484)准备 JDK 21 和 `trino-jdbc-484.jar`。用 `jdbc:trino://主机:端口/目录/Schema` 指定初始命名空间，属性放在 Properties 里。连接池复用前清理会话覆盖和预编译状态，调用者身份不同的连接不应混用。

| 选项 | 控制什么 | 注意事项 |
|---|---|---|
| `user`、`password` | 驱动向 FE 提供的身份 | 密码按实际认证设置通过安全来源注入，不放在 URL 和异常日志里 |
| `SSL=true`、`SSLVerification=FULL` | 驱动启用 TLS 并核对证书和主机名 | 使用服务证书覆盖的名字，按部署设置 SSLTrustStorePath。JVM 信任与 BE 内部信任分别配置 |
| `timezone` | 请求时区 | 默认取 JVM 时区。跨机器核对时显式指定 UTC，并检查服务端是否强制时区 |
| `sessionProperties` | 系统和目录属性初值 | 格式如 `enable_dynamic_filtering:false;lake.incremental_refresh_enabled:false`，需有这个目录。不同键用分号分隔 |
| `explicitPrepare` | 驱动准备参数化语句的方式 | 默认 true 使用显式 PREPARE。false 选择 EXECUTE IMMEDIATE 方式。下面页面和[参数例子](http.md#选择命令行还是应用连接)以实际执行的模式为准 |
| `validateConnection` | 建立连接时额外验证 | 自报模式下可能因 HEAD 缺少身份失败。应核对该方法的状态和实际 SQL 分别是否成功 |
| `Statement.setQueryTimeout` | 正整数秒，驱动将其传为 query_max_run_time | 与连接超时、应用总截止时间和服务端限制分开配置。放弃查询时由调用方保留 Statement 并请求 cancel |

## 按行验证类型与 NULL

保存为 `Rows.java`，执行 `java --class-path trino-jdbc-484.jar Rows.java`。

```java
import java.sql.*;
import java.util.Properties;

class Rows {
    public static void main(String[] args) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", "root");
        props.setProperty("timezone", "UTC");
        props.setProperty("sessionProperties", "enable_dynamic_filtering:false");
        props.setProperty("explicitPrepare", "true");
        String url = "jdbc:trino://127.0.0.1:18040/system/runtime";
        String sql = "SELECT x AS id, CAST(NULL AS INTEGER) AS missing, rpad('n',160,'r') AS label FROM (VALUES sequence(1,8000)) AS t(a) CROSS JOIN UNNEST(a) AS u(x) ORDER BY x";
        try (Connection c = DriverManager.getConnection(url, props);
             Statement s = c.createStatement()) {
            s.setQueryTimeout(30);
            try (ResultSet r = s.executeQuery(sql)) {
                ResultSetMetaData m = r.getMetaData();
                if (m.getColumnCount() != 3 || !"id".equals(m.getColumnLabel(1)) ||
                    !"missing".equals(m.getColumnLabel(2)) || !"label".equals(m.getColumnLabel(3)))
                    throw new SQLException("Unexpected columns");
                int count = 0;
                while (r.next()) {
                    if (r.getLong(1) != ++count || r.getObject(2) != null ||
                        r.getString(3).length() != 160)
                        throw new SQLException("Unexpected row");
                }
                if (count != 8000) throw new SQLException("Incomplete result");
                System.out.println(count);
            }
        }
    }
}
```

只在迭代结束、行数和各列均符合预期后输出 8000。驱动自动翻页，错误可能在 executeQuery 或读取后续行时抛出。用 getInt 等基本类型读取后立即调用 wasNull，或像上面一样用 getObject 保留 NULL。写入要区分结果集与更新计数，连接中断时按[发布结果](../connectors/iceberg/lake-publication.md)核查。

## 配置作业身份

使用[同一套 FE 配置](../security/README.md#oauth2-作业与预置访问令牌)。将以下连接属性传给驱动，将秘密留在受保护的作业环境中。

```java
Properties job = new Properties();
job.setProperty("SSL", "true");
job.setProperty("user", "etl");
job.setProperty("oauth2ClientId", "nightly");
job.setProperty("oauth2ClientSecret", System.getenv("TRINO_OAUTH2_CLIENT_SECRET"));
job.setProperty("oauth2Scope", "warehouse");
```

连接 `jdbc:trino://sql.example.com:8443`，检查 `SELECT current_user` 返回 `etl`。若由作业自行供给令牌，用 `accessToken` 替换这三个 OAuth2 属性。两个用户头都省略时 FE 使用映射名。连接检查成功后仍需验证实际提交是否有权代理。

**Job example** · Pass the properties above to the driver. Keep the secret out of the JDBC URL. Expect `etl` for `SELECT current_user`. To supply a token directly, replace the three OAuth2 properties with `accessToken`.

## 在 JDBC 中启用浏览器登录

以 `jdbc:trino://sql.example.com:443/lake/sales?SSL=true&externalAuthentication=true` 连接，设置连接属性 `user=alice`。路径中的 `lake`、`sales` 分别指定目录和库。代理前缀来自 FE 的[公开地址](../security/README.md#浏览器登录与回调登记)。用 `SELECT current_user` 检查实际身份。

Trino 484 JDBC 默认使用 `OPEN`。没有桌面时可设置 `externalAuthenticationRedirectHandlers=PRINT`，让用户从受保护的输出获取链接。默认等待两分钟。用 `externalAuthenticationTimeout=3m` 更改驱动的等待时间，FE 的 `challenge-timeout` 独立生效。

**Browser login** · Pass `user=alice` with the URL above. The path selects a catalog and schema. The proxy supplies the public prefix. JDBC uses `OPEN` by default. To print the URL, set `externalAuthenticationRedirectHandlers=PRINT`. The driver waits two minutes by default. Changing `externalAuthenticationTimeout` leaves the FE deadline unchanged.

### 会话缓存与续期

可在前述连接属性中设置 `externalAuthenticationTokenCache=MEMORY`。Trino 484 默认 `NONE`，`MEMORY` 在同一 JVM 内共享，`SYSTEM` 使用系统用户的持久缓存。只在相同信任范围内共享。FE [启用刷新](../security/README.md#交互会话续期)后，驱动可轮询取得新会话，再重发请求。并发连接可能直接复用另一连接刚取得的会话，因而省略一次轮询。提供方轮换刷新令牌时，并发请求也可能有一个收到授权拒绝。

连接检查成功后，实际 SQL 仍按当前请求判权。遇到授权拒绝，检查客户端结果并重新登录。浏览器回调的状态不能证明写入是否发生，重试写入前先核对原语句和表中结果。

**Session cache** · The default is `NONE`. Use `MEMORY` within one JVM or `SYSTEM` for a persistent user cache. Connections can reuse a renewed token or race on a single-use refresh grant. Check the query and its effects before retrying a write, even after a browser error.

## 向 Iceberg 目录提供额外凭据

将 `extraCredentials` 放在连接属性中，例如 `credential:<客户端ID>:<密钥>`。多个条目用分号分隔。请勿把真实值拼进 JDBC URL。SET 和 RESET SESSION AUTHORIZATION 不会替换这些属性，换用其他外部账号时请打开新连接。

SQL 登录与目录取权分别处理。目录拒绝时请核对目录凭据及其权限。默认目录不限制接收方，同一句涉及的多个目录可能使用同名键。接收范围不同请分开连接和查询。详见[选择顺序与角色限制](../connectors/iceberg/catalog.md#向-rest-目录提供额外凭据)。
