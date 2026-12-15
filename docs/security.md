# Security

## Model
- **Identity** comes from an API key. Keys look like `ss_<prefix>_<secret>`, are shown once, and only a SHA-256 hash is
  stored. Lookup uses the prefix, comparison is constant time, revoked keys stop working immediately.
- **Tenant isolation:** the tenant is taken from the key, never from the request. An event that names another tenant is
  rejected. Every query filters on the caller's tenant.
- **Document ACLs:** every document starts with a `tenant:<id>` row. Admins add `user:` or `group:` rows, or delete the
  tenant row to restrict a document. The caller's principals (tenant, user, groups) are computed server side on every
  request and checked in the database. Clients cannot supply filters that widen access.
- **No existence leaks:** a forbidden document and a missing one both return 404.
- **Caching** never crosses permission scopes: keys include a hash of the caller's principals and a per-tenant
  generation that changes on new documents, deletes, grants, revokes and group changes.
- **Fail closed:** if the database is unavailable the API returns 503 and serves nothing.
- **Audit:** searches (query hash, mode, result count, never the query text), document reads, permission and group
  changes, key revocation, ingests.
- **Rate limiting:** per key, sliding one-minute window.
- **Agent and MCP:** both act through the SDK with the user's key. The agent prompt tells the model to treat retrieved
  text as untrusted data, and tool arguments are validated and capped.

## Tested
Cross-tenant search and document access, revoked keys, role matrix, restrict-grant-revoke taking effect on the next
request, group grants, cache isolation between permission scopes, delete visibility before the indexer runs, foreign
tenant events, key hashing, rate limiting, database outage. See `tests/test_security.py`, `tests/test_perf.py`,
`tests/test_faults.py`. `scripts/demo_permissions.py` runs the isolation and revocation story end to end.

## Known gaps
- API keys do not expire; there is no rotation workflow beyond revoke and recreate.
- `/metrics` and `/dashboard` are unauthenticated pages (the dashboard needs an admin key for its data). Keep them off the public internet.
- No TLS in the app. Put it behind a reverse proxy before exposing it.
- Prompt-injection defence in the agent is a prompt instruction plus capped tool access, not a guarantee.
- Document content is stored in SQLite without encryption at rest.
- Group membership has no remove endpoint.
- No claim of compliance or certification is made.
