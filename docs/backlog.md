# Backlog

Known gaps and ideas, with why they are not done.

| Item | Why deferred |
| --- | --- |
| Redis storage adapter | Cannot be transactional with a SQL database; only meaningful when Redis is the system of record. The `Outboxer.Storage` behaviour is ready for it. See `guides/storage.md` |
| Changing `partitions` on a live backlog | Needs slot-based partitioning (fixed slot count, workers own slot ranges). Documented as "drain first" for now |
| Kafka-compatible partitioner (murmur2) | Outboxer hashes keys with `phash2`. Only matters when other producers write the same keys. A `:partitioner` function is the escape hatch |
| MySQL storage | No demand yet. Would use `GET_LOCK` or `SKIP LOCKED` per partition row |
| Metrics helper (periodic `counts/2` as telemetry) | Easy to do in user land with `:telemetry_poller`; worth adding once the shape is clear |
| Outbox-level pause/resume | Possible through the registry; no use case yet |
| Rename `delivered_at` to `settled_at` | It also holds the time a message died. Proposed to the owner, not decided |
| `group_key` as `text` instead of `varchar(255)` | Long group keys fail on Postgres. Proposed to the owner, not decided |
| Pruning dead messages after N days | Dead messages are never removed automatically, on purpose; an opt-in setting was offered, not requested |
| Per-outbox `prune_interval` | Instance-level today |
| Cross-node config check | A publisher and a relay with different `partitions` or `table` silently strand rows. A stored config fingerprint could detect it |
| Cheaper polls behind a deep blocked group | A poll steps over every row queued behind a failed head (15 ms at 100,000 rows, see `mix bench`). An index-only pre-selection of ids, or a per-group "blocked" marker, could avoid it. Pathological case, documented in the operations guide |
| GitHub remote, first Hex release | Waiting for the owner's go-ahead |
| elixir-scaffold GitHub path | The scaffold skill is GitLab-only; this repo's GitHub Actions file was written by hand |
| Upgrade to `ecto` / `ecto_sql` 3.15 | Held on 2026-12-01: with `ecto_sqlite3` 0.26.0, `Repo.all` on a join query raises `FunctionClauseError` on SQLite (the adapter matches `JoinExpr.on` as a `QueryExpr`; 3.15 makes it a `BooleanExpr`). The test suite stays green because Outboxer runs no joins. Retry once an `ecto_sqlite3` release handles it |
