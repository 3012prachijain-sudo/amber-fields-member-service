# Amber Fields member service

Synthetic assessment project: a tenant-scoped FastAPI service that ingests Quillon export pages, creates source-keyed golden records, and exposes a safe, prioritized call worklist.

## Run locally

```sh
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
export DATABASE_PATH=./amber-fields.sqlite3
export TENANT_TOKENS='{"amber-fields-demo":"replace-with-a-local-secret"}'
export COOKIE_SECURE=0
python -m app.seed
uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log
```

Exchange the tenant token for a 15-minute idle-timeout session:

```sh
curl -i -X POST http://127.0.0.1:8000/sessions \
  -H 'X-Tenant-ID: amber-fields-demo' \
  -H 'Authorization: Bearer YOUR_TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{"actor_id":"care-manager-01"}'
```

The response sets an HttpOnly, SameSite=Strict cookie. Use its cookie jar with `GET /worklist?care_manager=Brooks%20T.`, `GET /today?care_manager=Brooks%20T.`, or `GET /members/{opaque-record-id}`. `/today` returns at most 20 otherwise-contactable members, ranked by risk, gap count, urgent gap count, then contact recency. GSD and EED deadlines are December 31; urgency is calculated from the assessment snapshot date 2026-12-16, with gaps due in 0–29 days considered urgent. The endpoint includes per-gap timing and data-quality flags for missing or past dates. Member source IDs are returned in response bodies, never placed in URLs or service logs. `POST /outcomes` accepts `record_id` and a controlled `outcome` value in the JSON body plus an `Idempotency-Key` header. The API rejects attempts to record contact for blocked members. `POST /admin/ingest`, `GET /admin/status`, `GET /admin/identity-candidates`, and the minimal `GET /admin` view are tenant-scoped. `/healthz` and `/readyz` do not require a session.

Run tests with `python -m unittest discover -s tests -v`. For local development, SQLite remains the default. Build/run with Docker using `docker build -t amber-fields .`; the deployment image requires `DATABASE_URL` and `TENANT_TOKENS`.

## Render deployment

`render.yaml` defines a Docker web service on Render's free web plan, listening on port 8000 with `/healthz` as its health check and no disk. It requires a hosted Neon Postgres database: set `DATABASE_URL` from Neon directly in Render's secret environment-variable prompt. Use Neon’s pooled connection string and keep it private. `REQUIRE_DATABASE_URL=1` prevents the deployed app from silently falling back to ephemeral SQLite. Neon free-tier capacity, availability, and any payment-card requirement are controlled by Neon and can change; confirm them during account setup.

The Blueprint sets `COOKIE_SECURE=1` and `PORT=8000`. `DATABASE_URL` and `TENANT_TOKENS` are deliberately `sync: false`; enter them directly in provider dashboards and never put real credentials in this repository. For reviewer access, provide the deployed base URL, tenant ID, and a dedicated demo token via the assessment's private submission only, never in a public issue or commit. Render's free web service can spin down when idle; member records and outcomes remain in Neon and are not tied to the service filesystem.

The local SQLite backend is retained for the existing unit tests and development only. PostgreSQL transactions use a tenant-scoped idempotency-key lock and lock the member row while checking contactability and writing an outcome, so concurrent retries and concurrent opt-out updates are serialized.

The workspace `.vscode/mcp.json` connects VS Code to Neon's hosted MCP server over HTTP; it contains no API key. Enable the server and complete Neon OAuth in the browser, then reload the editor/agent session to expose its tools. When using Neon tools, specify the intended organization, project, and branch explicitly.

## Rules, assumptions, and data issues

- The assessment's literal ban on member identifiers in URLs conflicts with its required `GET /members/{id}` route. This service uses a random opaque service record UUID for that route, never the upstream `mbr_id`; the route therefore still contains an identifier, but source IDs are not placed in paths or service logs. The opaque ID is returned as `id` in authenticated response bodies and is needed for direct lookup.
- Every row is keyed by `(tenant, source, mbr_id)` with an opaque service-generated record ID. This makes source replays idempotent and keeps member IDs out of paths. Available exports contain one source and have no full DOB or address, so name/nickname plus birth-year cannot safely prove identity. Two candidate groups match normalized name/nickname, surname, and birth year; both are exposed for review but not auto-merged. Phone values repeat across unrelated source IDs and are not an identity key.
- Latest event timestamp wins. The exports lack a member event-time field, so the page `snapshot_date` is used as a coarse version. Changed records with tied, missing, or older timestamps are rejected/quarantined; no order is guessed. More restrictive opt-out/deceased values are merged monotonically and never cleared by a later feed.
- If an upstream source later supplies an explicit `deleted`, `is_deleted`, or `hard_deleted` signal, it is retained as a sticky tombstone and excluded from calling; no deletion signal exists in the supplied export, so absence from a page never deletes a record.
- Blank/unknown opt-out is non-contactable. Only explicit non-opt-out, non-deceased members with a phone can appear in the worklist or receive a logged outcome. The worklist sorts risk tier descending, then number of open GSD/EED gaps descending, then least-recent/no contact; this is a deterministic initial prioritization for Hector to validate.
- Claims are ingested idempotently but do not close gaps: the four supplied claims use codes with no documented GSD/EED mapping. Source files are dated 2026-12-10, while the brief says snapshot date 2026-12-16. The service uses the dates in the files and surfaces no inferred freshness.
- Auth exchanges a tenant-specific secret for an actor-attributed, 15-minute idle-expiring session. Configure HTTPS and `COOKIE_SECURE=1` in deployment; rotate secrets and provide a proper identity provider before production. Audit records store tenant, actor, action, and a hash of the opaque member key; operational logs contain only route templates, status, and timing. No names, phones, source IDs, query strings, or payloads are logged.
- SQLite is sufficient for the synthetic export and provides transactional upserts, tenant-keyed constraints, and serialized concurrent contact writes on one host. It is not a horizontally scalable, high-availability production store. The admin page is status-only; no merge-review UI, production IAM, SMS, or live Quillon fetcher is included.

## Scaling note (under 300 words)

At 5M records per tenant, I would retain the source-key and tenant uniqueness rules but move durable records and outcomes to managed PostgreSQL with tenant-aware indexes/partitioning and connection pooling. A queue (for example SQS) would buffer page-level ingest jobs after a manifest is validated; workers would process bounded batches with idempotent upserts and dead-letter malformed/conflicting rows. A token bucket would enforce Quillon's 5-request/second limit, honor `Retry-After`, and cap in-flight work. Queue depth, oldest-message age, retry counts, and database saturation would drive backpressure: pause fetching and scale workers only while database headroom remains. Read APIs would use indexed tenant-scoped queries and bounded pagination; replicas/caching are later options for read load, not a way to weaken eligibility checks. SQLite gives up multi-node writes, failover, managed backups, and elastic throughput; moving to Postgres costs operational complexity but removes those single-host constraints. Identity resolution remains conservative and human-reviewed until higher-confidence identifiers are contractually available.

## AI use

AI helped interpret stakeholder requirements, inspect the synthetic exports, draft the initial implementation, and design focused tests. I reviewed the matching and safety assumptions against the actual fields, kept uncertain identity matches from auto-merging, and validated idempotency, tenant scoping, and contact safeguards with tests. No real patient or employer data was used.
