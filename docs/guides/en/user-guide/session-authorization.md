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

# Switch the SQL user on a pooled connection

[Guides](../../README.md) · [HTTP protocol](../../zh/user-guide/clients/http.md)

Use a Trino 484 CLI or JDBC session with permission to impersonate the target.
For example, configure `sessionUser=alice` in JDBC or `--session-user alice` in the CLI.
Run the following statements in order on the same connection.

```sql
SELECT current_user, current_groups();
SET SESSION AUTHORIZATION 'reporter';
SELECT current_user, current_groups();
RESET SESSION AUTHORIZATION;
SELECT current_user, current_groups();
```

Expect Alice, then reporter, then Alice again. The SET belongs to Alice and
the RESET belongs to reporter. Each request keeps its original query owner,
groups and resource group while queued. The coordinator checks the target
against the policy in effect when the command runs. A rejected change leaves
the previous user in place.

SET accepts an identifier or a string and preserves case. `DEFAULT` names a
user. Only RESET clears the override. The driver uses the session user, then
the configured connection user, for the original user header. With neither
configured, the effective user becomes the original user on each request.
After a switch to reporter, a second SET can therefore require reporter's
permission. The authenticated principal must also be allowed to set the target.

## Implement an HTTP client

Advertise `SESSION_AUTHORIZATION` in `X-Trino-Client-Capabilities`. On a
successful terminal response, use `X-Trino-Set-Authorization-User` verbatim
as the next `X-Trino-User`. Preserve the configured `X-Trino-Original-User`
if present. Return `X-Trino-Set-Original-Roles: NONE` as
`X-Trino-Original-Roles: NONE`. No other system role is supported.
A successful `X-Trino-Reset-Authorization-User: true` clears the override.
Multi-statement transactions are unsupported.

## Return a connection to the pool

Wait for RESET to succeed and verify the resulting user and groups. Discard
the connection if the outcome is uncertain. A connection health check cannot
confirm SQL identity. Check catalog credentials separately because changing
the SQL user does not clear them. Existing queries keep their original links
and cancellation permissions.
