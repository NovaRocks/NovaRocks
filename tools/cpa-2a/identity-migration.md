# Identity migration

Use the scoped migration command for identity creation in reviewed Rust tests. It
prints the edits by default. Pass `--apply` to replace the legacy references in
those ranges, then review imports and format the changed source. Test ranges
exclude hosts, including executable harness code and development-only role faults.

```sh
tools/cpa-2a/migrate-test-identities.py --test-range path/to/tests.rs:20-36
```

Fixed identity and replay assertions keep their explicit bytes or seeds. Test
helpers use the development configuration, including integration tests built by
the development profile. They also support their owning crate's unit tests.

| Signing owner | Existing signing occasion |
| --- | --- |
| Coordinator application | One process identity at role startup |
| Coordinator failure lifecycle | One operation identity per participation when freezing its abort |
| Coordinator backend execution adapter | One new operation identity when acquiring a replacement admission |
| Worker application | One process identity at startup and one issuer UUID for its local ledger |
| Worker node ingress | One ticket nonce per acquisition request and one local operation identity per dynamic-filter or final-info lookup |
| Worker root reader and observation | One local operation identity per root read or status subscription |
| Worker protocol fault controls | One foreign process identity after claiming the selected fault |
| Cluster harness | One unique fixture environment identifier and the original synthetic role-trust identities |
| System runner | Original control-fixture, membership-admission, RPC and result-observation identities at their scenario owners |

Hosts obtain fresh UUIDv7 values at those occasions and use the checked identity
constructors. The ticket and issuer paths check their own original byte projection.
