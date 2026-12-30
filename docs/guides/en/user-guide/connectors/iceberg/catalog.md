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

# Iceberg REST catalog authentication

[中文目录指南](../../../../zh/user-guide/connectors/iceberg/catalog.md)

Set these catalog properties in `catalog/<name>.properties` on each role.
Both `iceberg.rest-catalog.security` and `iceberg.rest-catalog.session` default to
`NONE`. SQL session properties cannot override them.

## Per-user catalog access

Add these settings to a REST catalog with static storage credentials.

```properties
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.session=USER
iceberg.rest-catalog.session-timeout=1h
iceberg.rest-catalog.oauth2.credential=${ENV:LAKE_REST_CREDENTIAL}
iceberg.rest-catalog.oauth2.server-uri=auth/token
```

Set `LAKE_REST_CREDENTIAL` to the local client credential. The relative endpoint
appends to the catalog URI path. The default is `v1/oauth/tokens`. You may
also configure a trusted absolute HTTP(S) URI. OAuth2 requires a credential,
a bearer token (`iceberg.rest-catalog.oauth2.token`), or both. With both, the
token authenticates the initial client credentials request. Omit
`iceberg.rest-catalog.oauth2.scope` when configuring a token.

With `session=USER`, the coordinator requests access for the user reading
each object. The authorization server must authenticate the catalog service
as the actor and accept unsigned subject assertions from that actor. The
coordinator keeps SQL login tokens separate. An invoker view inherits its
caller. A definer view reads its dependencies as the owner. With
`security=NONE`, a user context alone provides no OAuth2 authentication.
Use `session=NONE` for catalog-vended storage credentials.

The idle timeout accepts nonnegative durations and defaults to `1h`. Use
`0ms` to disable subsequent reuse. Token expiry is independent of this cache.
Both `iceberg.rest-catalog.oauth2.token-refresh-enabled` and
`iceberg.rest-catalog.oauth2.token-exchange-enabled` default to `true`.
The exchange switch governs renewal. Initial delegation still requires
a successful exchange.

An object may supply its own authorization for refreshes and commits.
Failure to authorize the old definition stops view replacement before
publication. A new view or empty table can already exist when a later grant
fails. Inspect the catalog before issuing another create.

With `iceberg.rest-catalog.vended-credentials-enabled=true`, the catalog
client requests delegation by default, including on token requests, discovery,
listing, existence checks, mutations and independent credential requests.
Workers use their local credentials with the selected public route and policy.
Only the coordinator reads `/v1/config`.
