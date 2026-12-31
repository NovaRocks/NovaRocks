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

# A2 Rehearse OAuth2 login and renewal with Trino 484 clients

[Migration](README.md) · [中文](../../../zh/user-guide/migration/clients.md)

Follow [A1](governance.md) and save the A3 script from that page as `orders.sql`. Start with a coordinator installation without `web-ui/`. The coordinator serves the browser callback result page itself. Sign in as `proxy`. Continue after an expected error only in an isolated rehearsal.

```bash
trino https://sql.example.com --user proxy --session-user alice \
  --external-authentication --file orders.sql --ignore-errors
```

Only the switch to admin should fail. Expect exit code 1 and check the identity after rejection and the data after RESET. If other statements fail, keep the original client settings. Check challenge order and the coordinators handling callback and polling.

For JDBC, connect to `jdbc:trino://sql.example.com:443` with these properties. Run the same script one statement at a time on the same connection.

```properties
SSL=true
user=proxy
sessionUser=alice
externalAuthentication=true
```

Test connection validation and submission separately. An actual JDBC validation HEAD without user headers should return 200 for a valid Bearer. Send a separate HEAD requesting unauthorized impersonation. Trino 484 can return 200 after authentication. NovaRocks returns 403. Submit valid SQL with the same unauthorized identity. Neither service executes it. Trino returns 200 with QUEUED, then FAILED on paging. NovaRocks returns 200 with FAILED and a query ID but no registration.

## Jobs and renewal

Use a dedicated `nightly` client with the `warehouse` scope and inject the job secret into the protected `TRINO_OAUTH2_CLIENT_SECRET` environment variable. An explicit scope overrides the challenge default. Expect `etl`. Omitting `--user` makes the CLI request the operating system user.

```bash
trino https://sql.example.com --user etl --oauth2-client-id=nightly \
  --oauth2-client-secret --oauth2-scope=warehouse --execute 'SELECT current_user'
```

Use `oauth2ClientId`, `oauth2ClientSecret` and `oauth2Scope` for JDBC jobs, or replace them with a preset `accessToken`. Send the job secret only to the trusted identity provider. Keep secrets out of command lines, URLs and logs.

- For interactive renewal, `http-server.authentication.oauth2.refresh-tokens` defaults to false. When enabled, request the scopes required by the provider. The issued session lifetime defaults to `1h`, independent of access token expiry and driver timeouts. Run `SELECT current_user` before and after expiry. A preset token can follow a poll-only challenge. Stop and update the credential if browser interaction is required.
- With valid `expires_in` and a missing `email` in UserInfo, disabling refresh can allow callback success followed by a 401 on retry. Enabling refresh gives a 400 callback and a poll error. Local JWT validation with the same missing claim should fail during code exchange in both cases. Fix issuance or mapping, sign in again and check prior writes before retrying.
- SQL and the UI can initially share a single-use refresh token. Background polling can renew it. If the driver wins, a UI API can return 401. If the UI wins, driver polling can fail. Sign in again on the affected side. Preserve existing query links.

## Native HTTP and connection properties

Send `X-Trino-Extra-Credential` on the initial HTTPS POST. Form-encode only the value once in UTF-8. The last value for a key wins. With authorized `SELECT 1` and an unused key, `=v`, `k=` and `k=%FF` are accepted. `k=%ZZ` and `k=%` return 400. With an authenticated request these format errors also precede impersonation denial.

Use `token=<value>` with CLI `--extra-credential` and `token:<value>` with JDBC `extraCredentials`. Separate JDBC entries with semicolons. Use [protected configuration](../extra-credentials.md) and respect the client's nonempty printable ASCII restrictions excluding spaces. Use native HTTP for type keys containing colons. SET and RESET retain catalog credentials. Reconnect before switching recipients and check [actual grants](lake.md).
