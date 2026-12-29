# Changelog

All notable changes to `com.babelqueue:babelqueue-redis` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.5.2] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description and the README introduction use the canonical BabelQueue
  wording, and the README install snippet points at 1.5.2.

## [1.5.1] - 2026-12-09

Conformance suite 1.14.0 (plan `2026-12-09-x29-followup-rust-mq`, phase 08c). The envelope stays at `schema_version: 1`.

### Fixed

- Zset layout reserve: a poison head (undecodable body, non-numeric `attempts`, or one lua-cjson cannot re-encode) now
  consumes its wake-up `:notify` token like a decodable head does (broker-bindings §1.1). It used to leave the token
  behind, so a worker was woken for a message that was no longer there. Pinned by the 14 `redis_layout.pcall_poison`
  cases (`expect.notify: 0`) of conformance 1.14.0.

### Changed

- The vendored conformance suite is 1.14.0 and the runner implements the new `retry` op and the `processing_json` /
  `ready_json` / `raw_json` expectations for `redis_layout.legacy_retry_delay` (12 cases). The consumer already re-armed
  a legacy handler failure with the first of `failureDelaySeconds`, the retry backoff and `retry_after` that is greater
  than 0, so no consumer change was needed; the `on_unknown_urn: fail` row is a reported `skip` citing ADR-0044 (this
  consumer has no unknown-URN strategy option).

## [1.5.0] - 2026-12-05

Requires `babelqueue-core` 1.17.0 (was 1.15.0), so a body with a lone surrogate escape is poison (ADR-0045).

Implements ADR-0044 (ACTION_PLAN X-29, conformance 1.13.0). The envelope stays at `schema_version: 1`; nothing changes
on the wire. `babelqueue-core` stays at the published 1.15.0 (no new core API is needed).

### Added

- `RedisConsumer.Builder.maxTries(int)` (default 3, must be `>= 1`): the number of deliveries a failing handler gets.
  The count is the stored `attempts` plus one for the current delivery, in both layouts. At the cap the message is
  exhausted: it is moved to `<queue>.dlq` annotated `dead_letter.reason = "failed"` (`attempts` = the count,
  `error`/`exception` from the handler failure; the legacy layout keeps the header frame so a `traceparent`
  survives) and the `DeadLetterObserver` is told with reason `failed`.
- `RedisConsumer.Builder.deadLetterEnabled(boolean)` (default `true`, so the default behaviour is unchanged): with
  `false` an exhausted message and a URN with no handler are acked and dropped, nothing is written to `<queue>.dlq`,
  and each drop writes exactly one `WARNING` through `System.Logger` (`com.babelqueue.redis.RedisConsumer`):
  `Terminal drop: reason=<exhausted|dead_letter_disabled> meta_id=... trace_id=... queue=... attempts=...`. A poison
  body is still dead-lettered in every configuration; an `onUnknownUrn` hook still acks silently.

### Changed

- **A handler that keeps failing no longer loops without end.** Before, this consumer had no max attempts: a
  throwing handler left the reservation to be recovered after `retry_after` (legacy: with `attempts` unchanged, so
  forever). It is now exhausted after `maxTries` deliveries (see above). **Legacy layout:** a retry below the cap
  keeps the wait it always had. The reservation is *re-armed* in place by one gated Lua script
  (`RedisQueueOps.rearm`): the stored body is re-encoded with `attempts + 1` (a legacy reserve never incremented it;
  the header frame is kept) under a new deadline `floor(now) + delay`, and the ordinary sweep returns it to the ready
  list when that deadline passes. The delay is the **first step greater than zero** of the explicit
  `failureDelaySeconds`, the retry backoff for the delivery number and the `retry_after` lease (default 90 s); a zero or
  unset step is skipped, so `failureDelaySeconds(0)`, or a policy that returns 0, does not retry at once. A transient
  failure therefore cannot burn `maxTries` deliveries in milliseconds. `failureDelaySeconds` and `retryBackoff*` now
  apply to the legacy layout too (they were zset-only). Only with `retry_after` disabled (`retryAfterDisabled()`) or 0
  and every earlier step 0 or unset is there nothing to wait for: the attempt is counted and the message is released to
  the ready list at once through a dedicated retry release (never the transport's explicit `release`, so the two can
  change independently; it is never stranded in `:processing`). Zset layout: unchanged below the cap
  (`failureDelaySeconds(0)` still releases at once; delay, backoff or the `retry_after` recovery).
- The `retryBackoff(IntToDoubleFunction)` javadoc no longer cites the stale "core pin 1.11.0"; the module simply takes the
  plain function and does not reference the core `RetryBackoff` class.
- `RedisConsumer.handle(Reservation)` is package-private (it was private) so the conformance runner can drive a given
  reservation through the real consumer path.
- Vendored conformance suite bumped 1.12.0 to 1.13.0 (CI pin included): the new `redis_layout.dlq_disabled` (3 zset
  cases) and `legacy_dlq_disabled` (3 legacy cases) blocks run against live Redis in `RedisLayoutConformanceTest`
  (the `terminal` op). The two `on_unknown_urn: fail` rows are reported as `skip` citing ADR-0044: this consumer has no
  unknown-URN strategy option, its fixed strategy is `dead_letter`. `.github/scripts/check-conformance-results.py`
  accepts exactly those two skips (the manifest rows with `on_unknown_urn: fail`, and only with a reason that cites ADR-0044) and still rejects any other. `fetch.sh --check`
  stays red until the 1.13.0 release asset is published.

## [1.4.0] - 2026-12-05

### Fixed

- The zset reserve now classifies a body without a supported `meta.schema_version` as poison at reservation
  (error-handling.md section 7, message-envelope.md section 8 rule 2): no `meta`, a `meta` without
  `schema_version`, a `null` one, or a value other than `1`. Such a body is dead-lettered raw (`reason: poison`) in
  every configuration and never reaches a handler; `:reserved` still holds the member with `attempts + 1` and the
  reported delivery count is `1`. Wire format unchanged (`schema_version: 1`).

### Changed

- **Zset layout: the default DLQ moves to `queues:<queue>.dlq` (+ `queues:<queue>.dlq:notify`)** (ADR-0043,
  conformance 1.12.0 `redis_layout.dlq_key`). The DLQ is an ordinary queue `<queue>.dlq` written with its queue's
  layout, so in the zset layout `RedisQueueOps.deadLetter` (poison, unknown URN) now pushes the record on the
  prefixed ready list `<keyPrefix><queue>.dlq` and one token on `<keyPrefix><queue>.dlq:notify`, in the same
  atomic, reservation-gated script. Before this change the zset layout wrote the bare `<queue>.dlq` with no
  notify, so Laravel, Go, Python, .NET and Rust workers on `<queue>.dlq` never saw it. The legacy layout is
  unchanged (bare `<queue>.dlq`, no notify; `legacy_dlq_key`). Wire format unchanged (`schema_version: 1`). This is a MINOR, not a PATCH, because the key a
  consumer must read changes (ADR-0043).
  **Migration:** records already dead-lettered by the zset layout sit on the bare `<queue>.dlq`; move them once,
  e.g. repeat `LMOVE <queue>.dlq queues:<queue>.dlq LEFT RIGHT` (Redis >= 6.2; `RPOPLPUSH` earlier) until it
  returns nil, and push one `queues:<queue>.dlq:notify` token per moved record if a
  consumer should wake on them. Tooling that read the zset DLQ from `<queue>.dlq` must read the prefixed key.
- Vendored conformance suite bumped 1.6.0 to 1.12.0 (CI pin included); `redis_layout.reserve` gains the
  `schema-version-2-is-poison`, `schema-version-missing-is-poison`, `schema-version-null-is-poison` and
  `meta-missing-is-poison` cases, plus the new `redis_layout.dlq_key` (3 zset cases) and `legacy_dlq_key` (2 legacy
  cases) blocks, all run against live Redis by `RedisLayoutConformanceTest`. `fetch.sh --check` stays red until the 1.12.0 release asset is published.

## [1.3.0] - 2026-11-03

### Added

- `RedisConsumer.Builder.deadLetterObserver(DeadLetterObserver)` (ADR-0039 section 5.1, opt-in): the observer is
  called exactly once for every record this consumer moves to `<queue>.dlq` - a poison value (`poison`) and an unknown
  URN without an `onUnknownUrn` hook (`unknown_urn`), on both layouts - after the atomic move is confirmed. The event
  carries the source queue (the envelope's `meta.queue` for an unknown URN, else the consumer's queue name; a poison
  value always reports the consumer's queue), `<queue>.dlq` and the `dead_letter.reason`. It is not called when the move wrote
  nothing (the reservation was already swept or settled), for a handler failure (released or left to expire, never
  dead-lettered by this consumer), or when an `onUnknownUrn` hook acks the message. An observer that throws is logged
  and swallowed; the ack, release and DLQ outcome are unchanged. Unset (the default) behaviour is byte-for-byte
  unchanged. Wire format unchanged.
- Requires a `babelqueue-core` that carries `DeadLetterObserver` / `DeadLetterEvent` (core 1.15.0, the version this release pins).

## [1.2.1] - 2026-10-26

### Changed

- The poison `dead_letter` block is now built by core `PoisonRecord.build(body, originalQueue, attempts, error, exception)` (babelqueue-core 1.14.0) instead of by hand; the DLQ record is byte-for-byte unchanged (`reason: "poison"`, `failed_at`, `lang: "java"`). The local `PoisonRecord` copy was removed.

## [1.2.0] - 2026-10-24

### Added
- **Laravel-compatible zset layout (`RedisLayout.ZSET`, ADR-0033, conformance 1.6.0).** Keys
  `queues:<q>`, `:delayed`, `:reserved`, `:notify`; reserve / release / migrate / dead-letter are
  single Lua scripts run through `EVALSHA` with an `EVAL` fallback on `NOSCRIPT` (`LuaExecutor`);
  both `cjson` calls of the reserve script (decode and re-encode) are `pcall`-guarded, so a body that
  cannot be decoded or re-encoded (e.g. `1e400`, `NaN`) takes the poison path (stored raw in
  `:reserved`, then dead-lettered) instead of failing the script after the pop. `RedisPublisher.publishDelayed` scores
  `floor(now) + ceil(delay)`. Limit: no `__bq_frame` / `traceparent` in this layout (ADR-0033 §5).
- **Legacy `:processing` sweep.** `<q>:processing:deadlines` sorted set (member
  `<32-hex token>:<raw>`), a Lua sweep before every reserve, and ack/release/DLQ gated on the
  deadline removal (a late ack is a no-op). `retryAfterSeconds` (default 90) /
  `retryAfterDisabled()` / `migrationBatchSize` on the consumer builder.
- Conformance runner for the `redis_layout` and `redis_delay` sections (pure cases always run;
  behavioural cases run against a live Redis, `BQ_REQUIRE_REDIS` turns an unreachable Redis into a
  failure). CI and release run against a `redis:7` service container. The runner writes a
  `results.json` (ADR-0032) when `BQ_CONFORMANCE_RESULTS` is set, which CI validates.

- **Zset handler-failure retry backoff (ADR-0034 §9).** `RedisConsumer.Builder` gains
  `retryBackoff(double)`, `retryBackoffMultiplier`, `retryBackoffMax`, `retryJitter("none"|"full")` and a
  pluggable `retryBackoff(IntToDoubleFunction)` policy: `d(n) = min(max, base * multiplier^(n-1))`, `n` the
  1-based delivery number. Delays are capped at `RedisConsumer.MAX_FAILURE_DELAY_SECONDS` (30 days);
  `failureDelaySeconds` now rejects `NaN`/infinite values.

### Changed
- **Zset layout: a throwing handler is released to `:delayed` (`attempts + 1`) when `failureDelaySeconds` or a
  retry backoff is configured**, with that delay (explicit `failureDelaySeconds` wins over the backoff). With
  neither configured the reservation is left alone and the message is redelivered after `retry_after`, as in
  the `LEGACY` layout (ADR-0034 §9, .NET `Leave` parity). This module has no max-attempts, so a permanently
  failing message is redelivered indefinitely; configure a backoff and bound retries on the Laravel side.
- Depends on `babelqueue-core` 1.13.0 (was 1.5.0). The envelope is unchanged (`schema_version: 1`).
- In the default `LEGACY` layout a non-conformant envelope (valid JSON that fails `EnvelopeCodec.accepts`) is
  now dead-lettered to `<queue>.dlq` (raw body, no `dead_letter` block). Before, it was left in
  `<queue>:processing`; with the new deadline sweep it would have been redelivered forever.

### Fixed
- **Invalid UTF-8 is poison in both Redis layouts (broker-bindings section 1.1).** A stored value (or zset `:reserved` member) that is not valid UTF-8 is dead-lettered on first delivery as the ADR-0035 `raw`/`raw_encoding: "base64"` wrapper, even when the codec or `cjson` could decode it: it is never handed to a handler and never retried, released or re-published, and the exact stored bytes are used for the settle script, so no byte is rewritten.
- The Redis poison dead-letter element is now the ADR-0035 record (raw splice, or the `raw`/`raw_encoding` wrapper) carrying a `dead_letter` block, instead of the bare element (broker-bindings section 1). Uses a local `PoisonRecord` copy (KEEP IN SYNC with `babelqueue-core`) until the dependency is bumped.
- **Poison and non-UTF-8 values are read as bytes.** Reserve runs through a `ByteArrayCodec` Lettuce dispatch, so a stored body that is not valid UTF-8 reaches the ADR-0035 record as the base64 wrapper instead of carrying U+FFFD, and ack / release / dead-letter (including the zset `ZREM` member) send the exact stored bytes back. Valid UTF-8 values keep the text path; the public `RedisCommands<String, String>` API is unchanged.
- **A URN with no handler and no `onUnknownUrn` hook is now dead-lettered instead of redelivered forever.**
  It used to be reported to `onError` and left reserved, so it came back after `retry_after` (or, in the zset
  layout, after the reservation expired) and looped. It now gets the `onError` callback (if any) and an
  annotated record on `<queue>.dlq` (`dead_letter.reason = "unknown_urn"`, `original_queue`, `attempts`, the
  error and `UnknownUrnException`; the legacy layout keeps the `__bq_frame` header frame so `traceparent`
  survives). The reservation is removed by the same gated Lua script that writes the DLQ record (no ack),
  atomically, in both the legacy `:processing` and the zset `:reserved` layouts (.NET Faz 15 parity).
  With an `onUnknownUrn` hook registered the behaviour is unchanged: the hook runs, then the message is acked
  with no DLQ record. There is no option to disable the dead-lettering. Covered by unit tests in both layouts
  and live Redis tests (`RedisUnknownUrnLiveTest`, skipped without Redis, run in CI).

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry `traceparent` transport wiring (ADR-0028, v0.2).** Redis lists have no
  native per-message metadata channel and the reliable-queue stores the bare body (the
  `LREM` ack handle *is* the stored value), so to carry an out-of-band header (e.g. a W3C
  `traceparent`) beside the frozen envelope the transport now uses a self-contained,
  transport-owned JSON frame distinct from the wire envelope:
  `{"__bq_frame":1,"headers":…,"body":<raw envelope>}` (`RedisFrame`, mirroring the Go/PHP
  `__bq_frame`). `RedisPublisher.publishWithHeaders(Envelope, Map<String,String>)` is the
  produce-side seam the optional core `com.babelqueue.otel.HeaderSender` wires to: with
  usable headers it `RPUSH`es the frame; with none it `RPUSH`es the bare envelope
  byte-for-byte (back-compat). `RedisConsumer` transparently unframes a reserved value —
  bare-value back-compat detection via the reserved `__bq_frame` sentinel (a frozen
  envelope never carries it), the `LREM` ack handle stays the stored value — and surfaces
  the headers to a new header-aware `RedisConsumer.HeaderHandler` (`(envelope, body,
  headers)`), the consume-side seam for `Tracing.wrapHandler(tracer, handler, Supplier)`.
  The existing `(envelope, body)` `BabelHandler` registration is unchanged. The wire
  envelope is never touched (GR-1); `trace_id` is preserved (GR-4); `schema_version` stays
  **1**. No new runtime dependency — the frame codec is self-contained and the header seam
  is a plain `Map<String,String>` (GR-7).

### Changed
- Require `com.babelqueue:babelqueue-core 1.5.0` (the out-of-band header-carrier seam).

## [1.0.0] - 2026-06-14

### Added
- Initial release. A Redis transport on `babelqueue-core` + the Lettuce client,
  implementing §1 of the broker-bindings contract (the reliable-queue list pattern):
  `RedisPublisher` (produce = `RPUSH` the canonical envelope JSON byte-for-byte, no
  wrapping and no property projection — Redis lists carry no native metadata) and
  `RedisConsumer` (reserve = `BLMOVE <queue> <queue>:processing LEFT RIGHT` so an
  in-flight message survives a worker crash → URN-routed `BabelHandler`s → ack via
  `LREM`; at-least-once, a throwing handler leaves the message on the processing list;
  `onError`/`onUnknownUrn` hooks; `attempts` taken from the body unchanged since Redis
  has no native delivery counter). Java 17, JUnit 5, Mockito, JaCoCo ≥90% line coverage
  (currently 100%); unit tests mock the `RedisCommands` seam (no Redis, no network) and
  capture the `RPUSH`/`BLMOVE`/`LREM` calls. The envelope is unchanged
  (`schema_version: 1`); Redis is purely additive. This is a Java-owned reliable queue;
  full parity with Laravel's reserved-sorted-set reservation on a shared Redis queue is
  a separate task (broker-bindings §1.4).

[1.1.0]: https://github.com/BabelQueue/babelqueue-java-redis/releases/tag/v1.1.0
[1.0.0]: https://github.com/BabelQueue/babelqueue-java-redis/releases/tag/v1.0.0
