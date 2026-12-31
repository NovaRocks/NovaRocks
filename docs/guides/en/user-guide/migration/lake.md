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

# Check Iceberg REST, file access and writes

[Migration](README.md) · [中文](../../../zh/user-guide/migration/lake.md)

## A4 Identify the catalog actor

Start with an existing Iceberg REST table. Use matching public settings in `catalog/lake.properties` on the coordinator and every worker. Substitute your URI, region and role-local secrets. This example requires the catalog to let the service exchange grants for the original user and vend file credentials to each role through the original table.

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://catalog.example
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.session=USER
iceberg.rest-catalog.oauth2.credential=${ENV:LAKE_REST_CREDENTIAL}
iceberg.rest-catalog.vended-credentials-enabled=true
fs.s3.enabled=true
s3.region=us-east-1
```

1. [REST authorization](../connectors/iceberg/catalog.md) is independent of SQL login. Both `security` and `session` default to `NONE`. Selecting `USER` alone does not enable OAuth2. Keep `security=OAUTH2` and change `session` to `NONE`. Let the shared account read the [A3](governance.md) orders. Both listings should include `east_notes`.
2. Restore `USER`. Allow only Alice to list `east_notes` in the catalog. The table disappears after switching to reporter. Allow Bob to read the warmed orders in SQL but deny him at the catalog. Check the actual catalog user and denial, even if a listing is empty. `iceberg.rest-catalog.session-timeout` accepts nonnegative durations and defaults to `1h`. Use `0ms` to disable reuse. Check token expiry separately. Compare `/v1/config` defaults, client settings and overrides in that order.
3. Next use role-local storage credentials to test [connection properties](clients.md). Under `USER` and `OAUTH2` the explicit client `token` precedes `credential`, then ID token, access token and generated user assertion. Denial of the selected input ends the request. A `NONE` session ignores these entries. Multiple catalogs can consume the same key in one statement. Reverse the order of direct access and a DEFINER view. Each needs authorization. Even a definer with the caller's name does not inherit the caller's explicit credentials.
4. Deny exchange for the prior definition. View replacement should fail before publication. Failure to exchange the response from a first create can leave a new view. Read its definition through an independent authorized session before proceeding. Check NovaRocks REST materialized views separately from Trino 484 ordinary views.

## A5 Check each file and role

[Credential vending](../connectors/iceberg/catalog.md) defaults to false. When enabled, check for `X-Iceberg-Access-Delegation: vended-credentials` on catalog requests, including token requests. Only the coordinator reads `/v1/config`. Have multiple workers read two tables sharing a prefix. Check role, table, reader, path and authorization at the catalog and object store. Reverse read order, vary expiry and deny one grant. The other table cannot lend its grant.

- Without an independent endpoint, reload the original published table and check its UUID. A separate `client.refresh-credentials-endpoint` uses its own GET. Catalog, table and prefix properties override individual keys. For OAuth2 the effective `token` precedes a nonempty `credential`. Client extra credentials do not become properties of that GET. Disabling `client.refresh-credentials-enabled` (default `true`) still requires first acquisition.
- Distinguish three failures. A worker that needs private client material or its private derivatives cannot support that combination. If only the coordinator holds a necessary table token, change the deployment. If an actual GET is denied, check endpoint access. Unused valid keys do not affect other paths. Long jobs need equivalent renewal. Never substitute a broader service grant.
- Match `s3://` and `s3a://` separately. Ignore trailing slashes for matching, rank by original UTF-16 length and keep the first tie. Use the table root only without a match. NovaRocks rejects actual `s3n://` access supported by 484. An unmatched prefix alone does not block other files. With vending enabled, ordinary empty table creation is unsupported. Staged CTAS requires an independent endpoint.

### Verify writes independently

Allow `etl` to read all original values and insert. Run once on separate two-row copies on each side. Expect exactly one added row, three rows total and amount 40 for order 103.

```sql
SELECT order_id, region, amount FROM lake.sales.orders ORDER BY order_id;
INSERT INTO lake.sales.orders VALUES (103, 'east', 40);
SELECT order_id, region, amount FROM lake.sales.orders ORDER BY order_id;
```

On clean copies, test authentication denial, catalog commit denial and a lost commit response separately. Check registration, actual commit attempts, target UUID, reference and independent readback. Distinguish the initial unknown result from later confirmation. For an uncertain outcome suspend retries and cleanup, preserve both copies and prior access settings, and reconcile before any resubmission.
