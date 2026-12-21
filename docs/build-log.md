# Build log

## 2026-11-12: initial build

Built in one session from the design in `superpowers/specs/2026-11-12-outboxer-design.md`.

Order: core (message, storage, workers, function relay, demo) → failure semantics and retention →
Kafka/SQS/Oban relays against fakes → Postgres NOTIFY and multi-node tests → Docker integration
tests → docs.

What went wrong, and what it taught:

- **`outbox` was taken on Hex**, hence `outboxer`.
- **First design had SKIP LOCKED competing consumers** for unordered outboxes and partitions for
  ordered ones. Collapsed into "everything is a partition": one algorithm, and SQLite (no SKIP
  LOCKED, one writer) fits the same model.
- **A test read table state right after a delivery and failed on Postgres only.** The relay runs
  before the batch commits. Tests now use `eventually/2` for table state.
- **`Outboxer.Testing.drain/2` looped forever** when a message kept failing with zero backoff. It
  now stops when a pass makes no progress.
- **The notifier crashed on start**: `Postgrex.Notifications.listen/2` returns `{:ok, ref}` when
  already connected, not only `{:eventually, ref}`.
- **Racing SQLite connections on a fresh file** logged "database is locked"; the test helper now
  migrates through a single connection first.
- **MiniStack returned no message attributes**; the cause was the receive request ex_aws_sqs
  builds, not the relay. See `constraints.md`.
- Rough throughput on a laptop (Postgres in Docker): ~3,300 single-message transactions/s
  published with 8 writers; ~39,000 messages/s relayed with 4 partitions and a no-op relay.
- **Flaky `DeliveryTest` "a failing message blocks its group but not the others"** (one CI failure,
  run 50373302472, Elixir 1.20.4 / OTP 29.0, seed 60320, Postgres). `list_pending` returned all five
  messages with `attempts: 0` more than 200 ms after the three deliveries (the test's
  `refute_receive` is a 200 ms wait). **Cause not confirmed**: no Postgres was available where this
  was looked at, so it was neither reproduced nor timed. What follows is read from the code.
  `Sink` reports a delivery from inside `relay.deliver`, in the open batch transaction; `settle`
  (ack, then the failure update) and the commit follow. Paths that could leave the table unchanged
  with no redelivery within 200 ms:
  1. The ack/fail statements or the commit were slow, e.g. CPU starvation or fsync on a loaded runner.
  2. `settle` or the commit raised and the batch rolled back. `Worker.run/3` logs and retries on the
     next poll (20 ms here), which normally redelivers 2/4/5 and trips the `refute_receive`. A runner
     stalled enough for (1) can delay that retry past 200 ms too.
  3. The connection dropped during `settle`. The retry uses another pooled connection, but the old
     backend can hold the partition's advisory lock until Postgres notices the disconnect. Until then
     `with_partition/4` returns `:busy` and the worker waits for the next poll without logging, so
     the batch is neither committed nor redelivered.

  (2) and (3) log "Outboxer worker ... failed" when the first attempt raises, so looking for that line
  in the failed run's log should help tell them from (1). The log has not been checked.

  The test now waits with `eventually/2` (5 s bound), so a stall of 200 ms to 5 s passes unnoticed; a
  rollback followed by redelivery should still fail the later `collect(2) == [1, 3]`. The maintainer
  accepted that risk and the unconfirmed cause rather than hold the change for a measurement. Still to do, on
  Postgres 17 with constrained CPU: `mix test test/outboxer/delivery_test.exs:95 --seed 60320`, then
  the same with `--repeat-until-failure 500`, timing delivery to commit.

  The other tests in the file were checked for a fixed wait followed by a table read. "a relay that
  raises is treated as a failed batch" read the table without waiting for the commit and got the same
  change. The all-or-nothing test reads `pending: 4` after a fixed wait, which holds before and after
  the commit. No others.
