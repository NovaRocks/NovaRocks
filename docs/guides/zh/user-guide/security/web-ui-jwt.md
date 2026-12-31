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

# 用 JWT 登录 Web UI

先在 FE [安装 484 网页](../administration/web-ui.md)，配置 HTTPS。在已有 SQL 认证设置之外，在 FE 的 `config.properties` 加入下列配置，替换示例服务地址与受众。

```properties
web-ui.authentication.type=JWT
http-server.authentication.jwt.key-file=https://id.example.com/keys
http-server.authentication.jwt.required-issuer=https://id.example.com
http-server.authentication.jwt.required-audience=analytics
http-server.authentication.jwt.principal-field=email
http-server.authentication.jwt.user-mapping.pattern=^([^@]+)@example[.]com$
http-server.authentication.allow-insecure-over-http=false
```

SQL 可继续只用 PASSWORD。若 SQL 也使用 JWT，两个入口共用 FE 的验证器、密钥更新和映射。省略网页类型时，SQL 列表含 PASSWORD 则选择 FORM，其余按首项推导。没有新增会话属性。

## 从代理访问

让受信代理在每次 HTTPS 页面、登录信息和 API 请求上提供当前用户的 `Authorization: Bearer …`。覆盖客户端传来的身份头，隔离可绕过代理的入口。若在代理终止 TLS，按[转发配置](../configuration/http-keys.md)保留有效 HTTPS 来源。有效 HTTP 不读取 JWT。上例关闭用户名自报，未登录页面会转向禁用页。

令牌的 `email` 为 `alice@example.com` 时，`GET /ui/auth/info` 返回映射名 `alice`。查询授权用原主体代表 `alice`，读取她当前的组，再检查查看或终止权限。`X-Trino-User` 和 `X-Trino-Original-User` 只能影响 SQL。代理切换账号后下一次请求立即采用新身份，重新加载页面才能更新原页眉。

## 退出与迁移

退出菜单调用 `GET /ui/auth/logout`，有效 JWT 下返回 204。代理继续发同一令牌就仍能访问。请同时在代理结束登录。缺少或无效令牌得到 401 和 JWT 挑战，验证服务不可用得到 503。密钥刷新失败时仍可使用上一次成功加载的密钥。

与 Trino 484 的表单处理不同，HTTPS 下网页直接显示本次 JWT 映射用户，`POST /ui/auth/login` 即使携带有效 JWT 也返回 403，不建立表单会话。禁止明文自报时，浏览器转到禁用页。依赖表单 Cookie 或 SQL 用户头选择查看者的代理需先调整。
