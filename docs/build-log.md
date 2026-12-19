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
  Elixir 1.20.4 / OTP 29.0, seed 60320, Postgres). `list_pending` returned all five messages with
  `attempts: 0` more than 200 ms after the three deliveries (the test's `refute_receive` is a
  200 ms wait). Investigation: not reproduced (no Postgres was available where this was looked at,
  and SQLite does not show it), so the cause is inferred from the code, not measured.
  `Sink` reports a delivery from inside `relay.deliver`, in the open batch transaction; `settle`
  (ack, then the failure update) and the commit follow. Two paths could leave the table unchanged
  after the batch was delivered: (1) an exception in `settle` rolls the batch back, but
  `Worker.run/3` retries on the next poll (20 ms), which redelivers 2/4/5 and would have tripped
  the `refute_receive`; it did not, so this path is ruled out; (2) the ack/fail statements or the
  commit were delayed, e.g. by CPU starvation or fsync on a loaded runner with `max_cases: 8`.
  Only (2) fits the failure, and no code path exists that neither commits nor redelivers. The test
  now waits with `eventually/2` (5 s bound). If it still fails there, treat it as a real stall and
  add telemetry timing around `Dispatcher.settle/4` and the commit.
