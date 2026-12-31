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

## Signing catalog requests

Set `iceberg.rest-catalog.security=SIGV4` and `s3.region` on each role.
For Glue, set `iceberg.rest-catalog.signing-name=glue` explicitly. The default
service name is `execute-api`. Configure role-local storage credentials.
Use `USER` only with a service that supports user token exchange.
The signed catalog request preserves delegated authorization in
`Original-Authorization`. The retry limit defaults to five additional attempts.
With `iceberg.rest-catalog.server-assigned-table-location-enabled=true`,
a CTAS without a predetermined location can leave an empty table if loading fails.

Set `iceberg.rest-catalog.vended-credentials-enabled=true` to use temporary
file credentials with SigV4. Each role still needs an AWS identity to sign
catalog requests. Only the grant for the selected table and path authorizes
file access. A staged CTAS needs a credential endpoint that workers can use
independently. If a published table lacks its initial grant, check its UUID,
location and snapshots before retrying the load.

Use an account ID for the Glue warehouse or, for an integrated table bucket,
a catalog ID such as `123456789012:s3tablescatalog/orders-bucket`. Both use the
Glue endpoint. Table buckets skip extended statistics on writes and reject
ANALYZE, snapshot expiration and orphan removal. Verify object reclamation
with the service. Live AWS acceptance is pending.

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
Both `USER` and `NONE` support catalog-vended storage credentials.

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

### Supplying extra credentials to REST catalogs

See [client settings](../../extra-credentials.md) for CLI, JDBC and HTTP examples.
Send `X-Trino-Extra-Credential` on the initial statement POST over HTTPS.
For example, use `token=<encoded-catalog-token>`. Separate entries with
commas and form-encode only the values using UTF-8. Encode literal plus
and equals signs as `%2B` and `%3D`. Keys are case-sensitive. The last
value for a key wins. The prefix `internal$` is reserved. Plain HTTP
returns 400 for nonempty entries. Keep headers out of logs and actual
credentials out of command history.

Use `credential=<client-id>:<secret>` with the CLI option
`--extra-credential`, or `credential:<client-id>:<secret>` with the JDBC
property `extraCredentials`. A secret alone also works. The first colon in
the value separates the client ID and secret. Both parts are trimmed.
Client properties use semicolons between entries and require nonempty
printable ASCII keys and values without spaces. Use native HTTP for type
keys containing colons.

With `USER` and `OAUTH2`, the first available entry wins.

| Key | Recipient |
|---|---|
| `token` | The catalog receives the bearer token directly. |
| `credential` | The token endpoint receives the client credentials. Initial acquisition inherits the parent authorization header, scope and configured audience and resource. |
| `urn:ietf:params:oauth:token-type:id_token`, then `urn:ietf:params:oauth:token-type:access_token` | The token endpoint exchanges the first available subject. |
| None of the above | The catalog uses the generated user assertion. |

If authorization fails or cannot be renewed, update the selected credentials.
The catalog never retries with a lower priority entry. Supplying
`urn:ietf:params:oauth:token-type:jwt` conflicts with the generated USER
assertion even with a direct token or `security=NONE`. A NONE session ignores
the input. Definer views read underlying tables without the caller's extra
catalog credentials, even when the names match.

**Multiple catalogs used by one statement can consume the same key.**
The default catalog does not restrict recipients. A MySQL login mapping can
also use that key. Use separate connections and statements for different
recipients. A worker cannot reload a table using private client credentials.
Use storage authorization that each role can obtain independently.

### File credentials for each table access

`iceberg.rest-catalog.vended-credentials-enabled` defaults to `false`.
Each role needs access to the table service or an approved credentials
endpoint. For a published table without an endpoint, each role requests
delegation for the original table and checks its UUID. With `USER`, each role
must obtain authorization for the original reader.

Catalog, table and prefix properties override individual keys in that order.
Each file uses the longest matching original prefix for its own table access.
Matching ignores trailing slashes, while precedence uses the original length
in UTF-16 units. Ties keep the first entry. Root credentials apply only when
no prefix matches. Failure of the selected grant ends the request.

- `client.refresh-credentials-endpoint` accepts a trusted absolute URL or
  `v1/...` relative to the catalog URI path. An independent OAuth2 GET uses
  the effective `token` first, then a nonempty `credential` if no token is
  present. A worker cannot use a coordinator-only grant or substitute a
  broader service identity. `security=NONE` does not infer OAuth2 from
  returned file properties.
- `client.refresh-credentials-enabled` defaults to `true`. Workers still
  acquire their first credentials when refresh is disabled. They stop using
  expired credentials. Omitting the signed Unix millisecond value
  `s3.session-token-expires-at-ms` disables prefetch.
- Staged CTAS requires an independent endpoint. If authorization fails
  after staging, inspect the staged target before retrying. Plain empty
  `CREATE TABLE` is unsupported with credential vending.
