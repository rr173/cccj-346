# Resumable Attachment Service

A self-contained Python service for **real-byte, resumable attachment uploads**
with article references, per-tenant logical-byte quotas, deadline expiry, safe
physical cleanup, and crash-safe restart. It uses only **FastAPI + SQLite +
local directories** — no object storage.

```
attachment_service/
  db.py        SQLite schema + durable write transactions
  storage.py   on-disk layout and real file I/O (pwrite/pread, link, fsync)
  service.py   upload/article/cleanup state machine and accounting
  proposals.py revision-proposal state machine, merge conflicts, file retention
  proposal_api.py  HTTP routes for revision proposals
  api.py       HTTP API (FastAPI)
publishing/    finalized-article externalization workflow (outbox + syncer)
partner_service/  standalone partner publication inbox service
remuneration/  royalty settlement ledger (splits, remittances, refunds, payouts)
tests/         regression suite, including SIGKILL restart tests
```

## Externalization workflow (new)

Editors can send a finalized article revision to preconfigured partner
publications and withdraw it later, independently of what happens to the
source article.  Acceptance freezes the revision's title, ordered attachment
list and real bytes into workflow-owned storage; the source can then be
edited or deleted (and its attachments cleaned up and capacity settled)
without affecting the accepted externalization.  A background syncer delivers
over HTTP with per-operation retries, fencing sequence numbers and full
request-id idempotency on both sides.  See **[PUBLISHING.md](PUBLISHING.md)**
for architecture, both services' startup and HTTP APIs, and the end-to-end
regression cases covering lost receipts, restarts and late stale requests.

## Royalty settlement (new)

Partners pay the platform per finalized article they carry.  Finance records
each remittance, refunds and per-line bank outcomes over HTTP; the platform
splits each remittance across the registered authors in integer cents and
reserves payout lines until the bank answers.  Settlement never talks to a
bank and never changes the partner inbox.  See
**[REMUNERATION.md](REMUNERATION.md)** for the allocation and refund
arithmetic, payout/refund/debt rules, the full HTTP API, idempotency and the
regression cases (including a partial refund meeting an unsettled payout).

## Running

```bash
# dependencies (FastAPI, uvicorn, httpx, pytest) in ./.pylibs
python3 -m pip install --target .pylibs fastapi uvicorn httpx pytest

PYTHONPATH=./.pylibs python3 -m attachment_service --root ./attachment-data --port 8000
# or with uvicorn directly:
PYTHONPATH=./.pylibs ATTACHMENT_ROOT=./attachment-data \
  python3 -m uvicorn attachment_service.api:create_app --factory
```

Interactive docs are served at `/docs`, OpenAPI at `/openapi.json`.

On every start the service runs `recover()`: completed files whose publish link
was lost are re-linked from their upload data file, stray links/temp files with
no DB row are removed, finished upload directories are removed, and pending
uploads whose bytes are gone have their coverage reset so clients re-send those
segments. Because completion publishes the file link *inside* the same write
transaction that records it, a committed `completed` row always has readable
bytes.

## Data model and guarantees

* **Quota** — each tenant has an integer `capacity_bytes`. Space is charged by
  the declared *logical* length of each upload, independent of content
  deduplication. `available = capacity - used - reserved`.
* **Reservation** — starting an upload reserves the full declared length.
  Completing it moves exactly that amount from `reserved_bytes` to
  `used_bytes` (never both). Cancelling or expiring releases the reservation.
* **Segments** — every `PUT …/segments?start=A&end=B` writes the request body at
  `[A, B)` in the upload's file. `len(body)` must equal `B-A`. Segments may
  arrive out of order, adjacent, or overlapping. Re-sending identical bytes over
  an already-stored range is accepted; if *any* overlapping byte differs, the
  whole request is rejected with `409 segment_conflict` and no part of it is
  written. Bytes are written with `pwrite` + `fsync` before the segment row is
  committed.
* **Completion** — allowed only when the stored ranges cover `[0, total)` with
  no gaps *and* the SHA-256 of the assembled file matches the declared digest.
  Incomplete uploads cannot be downloaded (they have no file record at all).
* **Deadline** — the upload fails once the caller-supplied monotonic simulated
  time reaches `deadline`. The clock never moves backwards per tenant
  (`409 time_regression`). A late segment returns `410 upload_expired` and
  cannot revive the upload. Completion and expiry are decided inside one
  serialized `BEGIN IMMEDIATE` transaction, so exactly one wins. Arriving at
  the deadline counts as expiry.
* **Download** — `GET /v1/files/{id}/content` streams real bytes from disk and
  returns `X-Content-SHA256`/`ETag`. Pending-cleanup and deleted files return
  `410`; unknown files return `404`.
* **Articles** — each has a stable id and an integer revision. Replacing the
  full attachment list requires the current `expected_revision`; on success the
  revision increments and the new list is immediately readable. Referenced files
  must be `completed` and belong to the same tenant. Files dropped from one
  article are untouched and remain usable by other articles. A retried replace
  with the same stale-but-previous revision and identical file list is replayed
  idempotently.
* **Cleanup** — `POST /v1/files/{id}/pending-cleanup` moves an *unreferenced*
  file to `pending_cleanup` (referenced files are refused with `409`). From then
  on it cannot be newly referenced or downloaded. `POST /v1/maintenance/cleanup`
  physically unlinks such files, releases `used_bytes`, removes non-pending
  upload directories, and sweeps orphan files and `.tmp` leftovers. It is
  idempotent and safe to run repeatedly/concurrently.
* **Revision proposals** — editors can draft changes against a specific article
  revision and preview each other's drafts (title plus ordered attachments,
  with real-byte downloads) while the formal article keeps being edited. An
  open proposal retains every file its preview needs, so dropping a formal
  reference cannot push such a file into cleanup or return its capacity early.
  Merging applies the still-mergeable changes against the current formal
  article in one transaction (new revision; conflicts leave both sides
  untouched); abandoning or deleting the article closes proposals and releases
  their retention. See **[PROPOSALS.md](PROPOSALS.md)** for the full API,
  conflict and idempotency rules and the regression cases.
* **Races** — all state transitions are single SQLite write transactions.
  Reference-vs-cleanup, article-replace-vs-delete, complete-vs-expire therefore
  have one serialized winner: a referenced file is never deleted, and a deleted
  file is never successfully referenced.
* **Crash safety** — SQLite runs in WAL mode with `synchronous=FULL`. Any
  request whose response was returned has committed state; a request with no
  returned response can be retried (client-chosen `upload_id`, or
  `Idempotency-Key` for replays) and yields a consistent result. Segment retries
  are naturally idempotent because range merging is by content.

## HTTP API

All tenant-scoped routes require `X-Tenant-Id`. Mutating routes accept
`Idempotency-Key`; replaying a completed key returns the stored response with
`Idempotent-Replayed: true` without re-executing or re-advancing the clock.
Simulated time is passed explicitly (no server wall clock) so tests are
deterministic; each tenant's clock is monotonic. A failed request still commits
any clock advance/expiry it performed, so time never jumps backwards.

### Tenants

| Method | Path | Body / query | Notes |
|---|---|---|---|
| `POST` | `/v1/tenants/{tenant_id}` | `{capacity_bytes, now?}` | Creates, or returns existing if capacity matches. |
| `GET` | `/v1/tenants/{tenant_id}` | — | `used_bytes`, `reserved_bytes`, `available_bytes`, `simulated_now`. |

### Uploads

| Method | Path | Body / query | Notes |
|---|---|---|---|
| `POST` | `/v1/uploads` | `{total_bytes, sha256, deadline, now?, upload_id?, filename?, content_type?}` | Reserves `total_bytes`. Reuse `upload_id` to retry safely. |
| `GET` | `/v1/uploads/{id}?now=` | — | Status, coverage ranges, `received_bytes`, `complete`. |
| `PUT` | `/v1/uploads/{id}/segments?start&end&now` | raw bytes (body length = `end-start`) | Half-open `[start, end)`. |
| `POST` | `/v1/uploads/{id}/complete` | `{now}` | Returns the file record. |
| `POST` | `/v1/uploads/{id}/cancel` | `{now}` | Releases reservation and deletes partial bytes. |

### Files and articles

| Method | Path | Body / query | Notes |
|---|---|---|---|
| `GET` | `/v1/files/{file_id}` | — | File metadata. |
| `GET` | `/v1/files/{file_id}/content` | — | Streams real bytes. |
| `POST` | `/v1/files/{file_id}/pending-cleanup` | `{now}` | Refused if referenced. |
| `POST` | `/v1/articles/{article_id}` | `{title?, now?}` | Creates at revision 1. |
| `GET` | `/v1/articles/{article_id}` | — | Current revision + ordered attachments. |
| `PUT` | `/v1/articles/{article_id}/attachments` | `{expected_revision, file_ids, now?}` | Replaces the full list atomically. |
| `DELETE` | `/v1/articles/{article_id}?expected_revision=&now=` | — | Releases references; files remain; closes open proposals. |
| `POST` | `/v1/articles/{article_id}/proposals` | `{request_id, base_revision, change_title?, title?, operations?, append_file_ids?, now?}` | Opens a revision proposal (tenant-scoped request id). |
| `GET` | `/v1/articles/{article_id}/proposals` | — | Lists open and closed proposals. |
| `GET` | `/v1/proposals/{proposal_id}` | — | Proposal state, base/preview snapshots and conclusion. |
| `GET` | `/v1/proposals/{proposal_id}/files/{file_id}/content` | — | Real bytes of an open proposal's preview attachment. |
| `POST` | `/v1/proposals/{proposal_id}/merge` | `{request_id, now}` | Applies mergeable changes; `409 merge_conflict` otherwise. |
| `POST` | `/v1/proposals/{proposal_id}/abandon` | `{request_id, now}` | Closes an open proposal and releases its retention. |
| `POST` | `/v1/maintenance/cleanup` | `{now?}` | Repeatable physical cleanup. |

Error responses are `{"error": {"code", "message", ...}}`.

### Typical flow

```bash
H='-H X-Tenant-Id:acme'
curl $H -X POST localhost:8000/v1/tenants/acme -d '{"capacity_bytes":1000000}'
# 1. declare length + digest + deadline
curl $H -X POST localhost:8000/v1/uploads -d '{"total_bytes":10244,"sha256":"<hex>","deadline":1000,"upload_id":"u1"}'
# 2. send out-of-order segments (body length must equal end-start)
curl $H -X PUT 'localhost:8000/v1/uploads/u1/segments?start=5000&end=10244&now=1' --data-binary @chunk2
curl $H -X PUT 'localhost:8000/v1/uploads/u1/segments?start=0&end=5000&now=2'   --data-binary @chunk1
# 3. complete -> file_id
curl $H -X POST localhost:8000/v1/uploads/u1/complete -d '{"now":3}'
# 4. attach to an article
curl $H -X PUT localhost:8000/v1/articles/a1/attachments -d '{"expected_revision":1,"file_ids":["<file_id>"],"now":4}'
# 5. download real bytes
curl $H localhost:8000/v1/files/<file_id>/content -o out.bin
```

## Tests

```bash
PYTHONPATH=./.pylibs:. python3 -m pytest tests -q
```

The suite exercises actual files on disk (`test_uploads`, `test_articles`) and
spawns child processes killed with `SIGKILL` to verify that acknowledged
segments, completed files, article revisions and pending-cleanup state survive
restart, and that retries do not double-reserve (`test_durability`).
