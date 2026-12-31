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

# Check the login, SQL identity and Web UI viewer

[Migration](README.md) · [中文](../../../zh/user-guide/migration/governance.md)

## A1 Check which service consumes each setting

Merge these entries into the HTTPS coordinator's `config.properties`. Keep worker listeners and internal authentication protected. Only the coordinator uses SQL OAuth2. Enable authorization code flow and Client Secret Basic for `analytics`, register `https://sql.example.com/oauth2/callback` and inject the environment variable from your secret manager. This maps `proxy@example.com` to `proxy`.

```properties
http-server.authentication.type=OAUTH2
http-server.authentication.allow-insecure-over-http=false
http-server.authentication.oauth2.issuer=https://id.example.com
http-server.authentication.oauth2.client-id=analytics
http-server.authentication.oauth2.client-secret=${ENV:SQL_OAUTH_CLIENT_SECRET}
http-server.authentication.oauth2.scopes=openid,email
http-server.authentication.oauth2.principal-field=email
http-server.authentication.oauth2.user-mapping.pattern=^([^@]+)@example[.]com$
```

Run `bin/launcher run --etc-dir /etc/trino --print-config --format json` against a separate copy of each role configuration. Substitute its directory. Review the file and key in `required_changes`, then check discovery at startup and the first login. If either fails, restore the prior configuration and keep the original entry point.

- For keys under `http-server.authentication.oauth2.`, `oidc.discovery` defaults to true. Explicit `auth-url`, `token-url` and `jwks-url` override their respective discovered values. All three are required with discovery disabled. Only static mode accepts the optional `end-session-url`. Discovery reports it as unused. SQL login alone never visits that endpoint.
- `scopes` defaults to `openid` and `principal-field` to `sub`. The example requires an email claim. An effective UserInfo URL takes precedence. Set `oidc.use-userinfo-endpoint=false` for local JWT verification. Check both browser and job identities. SQL session properties cannot change authentication or catalog mode.

## A3 Test a denied switch on the original connection

Use the [client examples](clients.md) to authenticate as `proxy` with original user `alice`. Permit the principal to set the required users. Allow `proxy → alice` and `alice → reporter`, deny `alice → admin`. Use groups for access and resource selection. Filter the `east` group to `region = 'east'`. Mask `amount` with `CAST(NULL AS BIGINT)` for `reports`. SQL should let both users list `east_notes` so the catalog decides its visibility.

Seed a private copy of `orders(order_id BIGINT, region VARCHAR, amount BIGINT)` with only `(101, 'east', 80)` and `(102, 'west', 120)`. Run the script with [NONE and USER](lake.md) separately. Substitute the qualified names consistently for isolated catalogs or schemas. In JDBC, catch the expected denial and continue on the same connection.

```sql
SELECT current_user, current_groups();
SHOW TABLES FROM lake.sales;
SELECT order_id, amount FROM lake.sales.orders ORDER BY order_id;
SET SESSION AUTHORIZATION 'reporter';
SHOW TABLES FROM lake.sales;
SELECT order_id, amount FROM lake.sales.orders ORDER BY order_id;
SET SESSION AUTHORIZATION 'admin';
SELECT current_user, current_groups();
RESET SESSION AUTHORIZATION;
SELECT order_id, amount FROM lake.sales.orders ORDER BY order_id;
```

| Checkpoint | Expected result |
|---|---|
| First read | `alice` belongs to `east`. Only `(101, 80)` |
| Successful switch | `reporter` sees `(101, NULL)` and `(102, NULL)` with BIGINT amounts |
| Denied switch to admin | No identity change header. The next statement still reports `reporter` and `reports` |
| After RESET | Alice's first result returns. Recheck user and groups before pooling. Discard the connection on uncertainty |

By query ID, check each owner, resource group and permission to view or kill. Group membership stays fixed in the queue. SET checks the target at execution. Next authenticate as Alice on three fresh JDBC connections. SET to reporter, SET to analyst, then RESET. Allow Alice to impersonate both and deny reporter permission to impersonate analyst. The second switch succeeds with only `user=alice` or only `sessionUser=alice`. Omitting both leaves reporter after a denial. All three reset to Alice. The order is `sessionUser`, `user`, then the current effective user. See [connection reuse and protocol headers](../session-authorization.md).

## A7 Check Web UI access

Install unmodified 484 assets. Without `web-ui.authentication.type`, PASSWORD anywhere in the SQL list selects FORM. Otherwise the first method wins. The UI can select JWT or OAUTH2 independently. Use separate browser profiles, then verify [public routing](cutover.md).

- For [JWT](../security/web-ui-jwt.md), have a trusted proxy supply every request. Trino 484 login information uses the form session and may show an unauthenticated user with a Bearer alone. NovaRocks shows the current mapped user over HTTPS. Posting a login form with a valid Bearer returns 403 and creates no form cookie. Switch to Bob. Verify the next request as Bob, check `/ui/auth/info` and reload for the updated menu. Removing the token should give 401. End the proxy session on logout.
- With [OAuth2](../security/web-ui-oauth2.md) on both interfaces, CLI or JDBC browser login also signs in to the UI. **A 400 callback can follow successful client delivery.** Check the driver outcome, query registration and actual writes first. Menu logout clears browser cookies and can redirect to the provider. An active provider session may sign in automatically on return. Independent SQL queries remain on the original coordinator.
- Test owners, viewers and operators with kill privileges separately. SQL user headers cannot change the viewer. Denying the original principal permission to set the mapped user gives a query API 403. Group lookup failure gives 503. Login information and ready cluster summaries may still return 200. On excess access, stop exposing the UI and restore the prior proxy and access rules.
