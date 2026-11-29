# Revision Proposals

Two editors often start editing from the same article revision.  Revision
proposals let one editor publish a *draft* change that others can preview, and
later apply — in one merge — only the parts that still merge cleanly, keeping
the edits that landed on the formal article in the meantime.

A proposal is always created against an explicit tenant, article and **base
revision**.  It can:

* change the title;
* **replace** or **remove** a specific original attachment, addressed by that
  attachment's file id; at most one operation per original attachment;
* **append** attachments, in a given order, after everything else.

The attachment list produced by a proposal must contain no duplicate files.
Only `completed` files of the same tenant that have not entered cleanup are
accepted.

All routes require the `X-Tenant-Id` header.  Create / merge / abandon carry a
tenant-scoped **request number** (`request_id` in the body): re-sending the
same request returns the original stored result (`Idempotent-Replayed: true`);
a number already accepted for another operation or different parameters is
rejected with `409 idempotency_key_reuse`.  Requests that fail validation or a
merge conflict are **not** accepted and do not consume the request number.

## Data model

* `revision_proposals` — one row per proposal: base revision, base and preview
  title, state (`open` / `merged` / `abandoned` / `article_deleted`),
  conclusion, timestamps, and two immutable JSON snapshots (the base revision
  and the proposal's preview).
* `proposal_operations` — ordered `replace` / `remove` operations, each keyed
  to one original `target_file_id` (a replace also stores its replacement).
* `proposal_appends` — ordered appended file ids.
* `proposal_file_retention` — one row per file an **open** preview still needs.

Every mutation is one `BEGIN IMMEDIATE` SQLite transaction, so article edits,
proposal merges, closes and cleanup have one serialized winner: every
successful result corresponds to some serial order.

## HTTP API

### Create a proposal

`POST /v1/articles/{article_id}/proposals`

```json
{
  "request_id": "req-001",
  "base_revision": 2,
  "change_title": true,
  "title": "New headline",
  "operations": [
    {"kind": "replace", "target_file_id": "<file-a>", "replacement_file_id": "<file-d>"},
    {"kind": "remove",  "target_file_id": "<file-b>"}
  ],
  "append_file_ids": ["<file-e>", "<file-f>"],
  "now": 22
}
```

`change_title` defaults to `false`; when false, `title` is ignored and the
preview keeps the base revision's title.  `operations` and
`append_file_ids` default to empty lists.  Returns `201` with the full
proposal record, including:

* `base_revision`, `base_title`, `preview_title`;
* `base_snapshot` — title and ordered attachments of the base revision;
* `preview` — title and ordered attachments the proposal would produce;
* `operations`, `append_file_ids`, `retained_file_ids`;
* `state` (`open`) and `conclusion` (`null`).

Errors: `409 revision_conflict` (base revision is not current),
`422 unknown_operation_target` (an operation addresses a file absent from the
base revision), `422 duplicate_operation_target` (two operations on one
attachment), `422 duplicate_file_ids` (duplicate appends or a duplicate result
list), `422 attachment_unavailable` (unknown / foreign / not-completed file),
`409 attachment_pending_cleanup`.

### List proposals for an article

`GET /v1/articles/{article_id}/proposals` — open and closed records, oldest
first.  Closed records keep their state and conclusion for historical queries.

### Get one proposal

`GET /v1/proposals/{proposal_id}` — the same record shape as creation.

### Preview an attachment's real bytes

`GET /v1/proposals/{proposal_id}/files/{file_id}/content`

Streams the real bytes of a file listed by an **open** proposal's preview,
with `X-Content-SHA256` / `ETag`.  A file not in the preview is `404
file_not_in_preview`; once the proposal is closed the download is `410
proposal_closed` even though the record stays queryable.

### Merge a proposal

`POST /v1/proposals/{proposal_id}/merge`

```json
{"request_id": "req-002", "now": 30}
```

The merge is computed against the **current formal article**, not the base
revision:

* attachments the proposal does not touch keep their files and relative order;
* every replace/remove target must still be present — the replacement is put
  exactly where that attachment currently sits;
* appends are placed after the end of the current formal article.

On success (`200`) the formal article gets a new revision, the response
contains the resulting title and ordered attachments, and the proposal is
closed with `state=merged`, `conclusion=merged`, `merged_revision=<n>`.

A conflict returns `409 merge_conflict` and changes **neither** the formal
article nor the proposal.  The `conflicts` array lists each item:

| `type` | Meaning |
|---|---|
| `target_attachment_missing` | a replace/remove target is no longer in the formal article |
| `title_conflict` | both sides changed the base title to different new values |
| `duplicate_attachment` | the merged attachment list would contain a duplicate file |
| `attachment_unavailable` | a result file is missing or already in cleanup (defensive) |

The same new title chosen independently is not a title conflict.  A proposal
that changes no title always keeps the formal article's current title.

### Abandon a proposal

`POST /v1/proposals/{proposal_id}/abandon` — body `{"request_id", "now"}`.
Closes an open proposal with `state=abandoned`, `conclusion=abandoned`.
Merging or abandoning a non-open proposal returns `409 proposal_not_open`.

## Retention and cleanup

While a proposal is open, every file its preview can serve has a
`proposal_file_retention` row.  That row has two effects inside the same
serialized transactions the rest of the service uses:

* `POST /v1/files/{id}/pending-cleanup` is refused with
  `409 file_retained_by_proposal`, even after the formal article dropped the
  reference;
* the physical maintenance cleanup never deletes the file and never returns
  its capacity while an open preview needs it.

Closing a proposal (merge, abandon, or article deletion) deletes only its own
retention rows.  Files still referenced by the formal article or retained by
another open preview stay available and keep their capacity reserved; the
last claimant gone, the normal pending-cleanup → cleanup flow reclaims them.

## Article deletion

`DELETE /v1/articles/{id}` closes all of the article's open proposals in the
same transaction (`state=article_deleted`, `conclusion=article_deleted`; the
delete response reports `closed_proposals`).  Their previews stop serving
downloads immediately and their retention is released.  If an article is later
recreated with the same id, the old proposals remain closed and can neither be
previewed nor merged; new proposals are independent.

## Concurrency and restart

All state transitions are single SQLite write transactions, so concurrent
article edits, merges, abandons, deletions and cleanups each have exactly one
serialized outcome — for example, an article edit that removes a target
attachment before the competing merge commits makes that merge return
`target_attachment_missing` while leaving the proposal open.  SQLite runs in
WAL mode with `synchronous=FULL`: every acknowledged proposal, retention row
and stored request result survives a process restart, including valid preview
downloads and idempotent request replays.
