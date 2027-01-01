# BabelQueue — Redis (Java)

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

`com.babelqueue:babelqueue-redis` — a Redis transport for
[BabelQueue](https://babelqueue.com), built on the [Lettuce](https://lettuce.io)
client and the framework-agnostic
[`babelqueue-core`](https://github.com/BabelQueue/babelqueue-java).

A canonical-envelope **publisher** and a URN-routed **consumer**, so a Redis-based Java
service speaks the same wire contract (envelope shape, URN identity, trace propagation)
as the PHP/Laravel, Python, Go, Node and .NET SDKs. Implements
[§1 of the broker-bindings contract](https://babelqueue.com) — the reliable-queue list
pattern.

## Install (Maven)

```xml
<dependency>
  <groupId>com.babelqueue</groupId>
  <artifactId>babelqueue-redis</artifactId>
  <version>1.5.2</version>
</dependency>
```

It pulls `babelqueue-core` and `io.lettuce:lettuce-core` transitively.

## Use

```java
RedisClient client = RedisClient.create("redis://localhost:6379");
RedisCommands<String, String> redis = client.connect().sync(); // the command seam

// produce
String id = RedisPublisher.create(redis, "orders")
    .publish("urn:babel:orders:created", Map.of("order_id", 1042));

// consume
RedisConsumer consumer = RedisConsumer.builder(redis, "orders")
    .handler("urn:babel:orders:created", (env, body) -> {
        // env.data(), env.traceId(), env.attempts() ...
    })
    .onError((err, env, body) -> log.warn("bad message", err))
    .build();
consumer.run(); // blocking-reserves until the thread is interrupted
```

Point the `RedisClient` at any Redis (local, cluster via the appropriate client, or a
managed instance). The command seam is Lettuce's `RedisCommands<String, String>`
interface, so it is trivially mockable in your own tests.

## Contract mapping (§1)

| Envelope | Redis |
| :--- | :--- |
| body | the list element — the canonical envelope JSON, **byte-for-byte, no wrapping** |
| `job` (URN) | read from the body and routed consumer-side (Redis lists carry no native metadata) |
| produce | `RPUSH <queue> <envelope>` |
| reserve | `BLMOVE <queue> <queue>:processing LEFT RIGHT` (head → tail; crash-safe in-flight) |
| ack | `LREM <queue>:processing 1 <envelope>` |
| `attempts` | taken from the body unchanged (Redis has no native delivery counter) |

Redis lists have **no native attribute channel**, so — unlike the SQS/RabbitMQ/Kafka
bindings — there is **no property projection**. The single cross-SDK invariant is
**payload identity**: the stored element is the exact envelope bytes, with no outer
job-structure and no added fields.

Retry is **at-least-once and bounded** (ADR-0044): a successful handler `LREM`s the reservation; a throwing handler
is retried until the delivery count reaches `maxTries` (default **3**; the count is the stored `attempts` plus one for
the current delivery). A retry waits: the zset layout releases the message to `:delayed` after the configured delay, and
the default (legacy) layout re-arms the reservation with `attempts + 1` and a new deadline, so the recovery sweep returns it
once the first positive of `failureDelaySeconds`, `retryBackoff*` and the `retry_after` lease has passed; see below. At the cap the message is
**exhausted**: it is dead-lettered to `<queue>.dlq` with `dead_letter.reason = "failed"` and `attempts` set to the
count. The poll loop never stops on a bad message — observe via `onError` / `onUnknownUrn`.

**DLQ off.** `deadLetterEnabled(false)` (default `true`) switches the consumer's own dead-lettering off. An exhausted
message and a URN with no handler are then **acked and dropped** — nothing is written to `<queue>.dlq` — and each drop
writes exactly one `WARNING` through `System.Logger` (logger `com.babelqueue.redis.RedisConsumer`):
`Terminal drop: reason=<reason> meta_id=<id> trace_id=<id> queue=<queue> attempts=<n>`, with `reason` `exhausted`
(a failing handler at the cap) or `dead_letter_disabled` (an unmapped URN: this consumer's fixed strategy is
`dead_letter`, which never writes while the DLQ is off). A **poison** body is still dead-lettered in every
configuration, and an `onUnknownUrn` hook acks without a warning (you chose to handle the URN).

```java
RedisConsumer.builder(redis, "orders")
    .maxTries(5)                    // default 3
    .deadLetterEnabled(false)       // exhausted / unmapped URN: ack + one warning, no <queue>.dlq record
    .handler("urn:babel:orders:created", (envelope, body) -> process(envelope))
    .build();
```

A message whose URN has **no handler** is not retried: with no `onUnknownUrn` hook it is reported to `onError`
and **dead-lettered** to `<queue>.dlq` with `dead_letter.reason = "unknown_urn"` (the reservation is removed
atomically by the same script that writes the DLQ record, in both layouts), so it cannot loop after
`retry_after`. The DLQ is an ordinary queue named `<queue>.dlq`, written with its queue's layout (ADR-0043):
the bare list `<queue>.dlq` in the legacy layout (no notify), and `queues:<queue>.dlq` plus one
`queues:<queue>.dlq:notify` token in the zset layout (the prefix follows `keyPrefix`) — the same keys Go, Python,
.NET, Rust and Laravel write, so a Laravel worker on `<queue>.dlq` consumes it. If you register an `onUnknownUrn` hook, it takes over: the hook runs and the message is acked
(no DLQ record).
The envelope is unchanged (`schema_version` stays `1`); Redis is purely additive.

> **Scope.** The default (`RedisLayout.LEGACY`) is a **Java-owned reliable queue**,
> mirroring the Go runtime's reliable-queue mechanism. For a queue **shared with the Laravel
> driver** use the zset layout below.

## Laravel-compatible layout (`RedisLayout.ZSET`, ADR-0033)

```java
RedisPublisher publisher = RedisPublisher.builder(redis, "orders")
    .layout(RedisLayout.ZSET).build();                      // keys: queues:orders[:delayed|:reserved|:notify]
publisher.publishDelayed("urn:babel:orders:created", Map.of("order_id", 1), 30);

RedisConsumer consumer = RedisConsumer.builder(redis, "orders")
    .layout(RedisLayout.ZSET)
    .retryAfterSeconds(90)            // reservation lease; .retryAfterDisabled() turns recovery off
    .migrationBatchSize(1000)         // optional cap per migrate pass (default: unbounded)
    .handler("urn:babel:orders:created", (env, body) -> { /* ... */ })
    .build();
```

- Reserve, release, migrate and dead-letter are each **one Lua script** (`EVALSHA`, with an
  `EVAL` fallback on `NOSCRIPT`), so a crash can never lose or duplicate a message in transit.
  Due `:delayed` members and expired `:reserved` members are migrated back to the ready list
  before every reserve. A non-JSON member is dead-lettered instead of blocking the queue.
- A delayed publish scores the member `floor(now) + ceil(delay)` (seconds).
- A throwing handler is **released** to `:delayed` with `attempts + 1` (design A2) as soon as a delay
  source is configured. The delay is, in order of precedence:
  1. `failureDelaySeconds(n)` &mdash; a constant `n` seconds (an explicit value always wins);
  2. the retry backoff (ADR-0034 §9), `d(k) = min(max, base * multiplier^(k-1))` with `k` the 1-based
     delivery number (the `attempts` the handler saw): `retryBackoff(base)`,
     `retryBackoffMultiplier(m >= 1)`, `retryBackoffMax(max)` (`0` = unlimited) and
     `retryJitter("none" | "full")` (`full` = `uniform(0, d(k))`); or a custom policy,
     `retryBackoff(IntToDoubleFunction)` (overrides the scalar knobs; shaped so the core
     `RetryBackoff::delaySeconds` plugs in once the pinned core carries it);
  3. otherwise nothing is released: the reservation is **left alone** and the message is redelivered
     once `retry_after` expires (default 90 s), the same wait the legacy layout gives a failed message (ADR-0034 §9; .NET
     `Leave` parity); the legacy layout also counts the attempt, see below. A scalar `retryBackoff(0)` base counts as "not set"; in the zset layout
     `failureDelaySeconds(0)` releases immediately.

  The retries are bounded by `maxTries` (above), so a message whose handler always fails ends in
  `<queue>.dlq` (or a logged drop) instead of looping. With the default `retry_after` lease a failing
  message is redelivered only after the lease; set a backoff (or `failureDelaySeconds`) to retry sooner.
  A delay is capped at `RedisConsumer.MAX_FAILURE_DELAY_SECONDS` (30 days);
  `failureDelaySeconds` rejects `NaN`/infinite values and a policy returning `+Infinity` is clamped to
  that cap (a negative or `NaN` policy result counts as 0).

  ```java
  RedisConsumer.builder(redis, "orders")
      .layout(RedisLayout.ZSET)
      .retryBackoff(2).retryBackoffMultiplier(2).retryBackoffMax(60).retryJitter("full")
      .handler("urn:babel:orders:created", (envelope, body) -> process(envelope))
      .build();
  ```

  The `LEGACY` layout has no `:delayed` set, so a throwing handler below `maxTries` stays in `:processing`, re-encoded
  with `attempts + 1`, and the sweep returns it to the ready list when its deadline passes. The wait is the **first step
  that is greater than zero** of `failureDelaySeconds`, the retry backoff (`retryBackoff*`, by delivery number) and the
  `retry_after` lease; a zero or unset step is skipped, so `failureDelaySeconds(0)` does **not** retry at once (it falls
  through to the backoff, then the lease, and a backoff policy that returns 0 falls through to the lease). Only when
  `retry_after` is disabled (`retryAfterDisabled()`) or 0 and every earlier step is 0 or unset is there nothing to wait
  for: the attempt is counted and the message goes straight back to the ready list.
- **Limit (design A3):** the zset layout stores the bare envelope, so it carries **no**
  `__bq_frame` / `traceparent` headers; trace propagation (below) works in the legacy layout only.
  `trace_id` inside the envelope is still preserved (GR-4).

### Legacy layout: crash recovery

The legacy `<queue>:processing` list is paired with a `<queue>:processing:deadlines` sorted set
(member `<32-hex token>:<raw envelope>`, score `floor(now) + retryAfter`). Before every reserve a
Lua sweep requeues expired reservations byte-for-byte (`attempts` unchanged); ack, release and
dead-letter are gated on removing the deadline member, so a **late ack after a sweep is a
no-op** and never removes a redelivered copy. With `retryAfterDisabled()` a reservation has no
deadline (`+inf`) and is never swept. Default `retryAfterSeconds` is 90.

## Trace propagation (OpenTelemetry `traceparent`, ADR-0028)

Redis lists carry no native metadata channel, so to propagate a W3C `traceparent` (out of
band, beside the frozen envelope — GR-1) the transport wraps the bare envelope in a small,
transport-owned JSON frame distinct from the wire envelope:
`{"__bq_frame":1,"headers":…,"body":<raw envelope>}` (the same `__bq_frame` Go and PHP
use). The optional core `com.babelqueue.otel` module drives it:

```java
// produce: HeaderSender -> RedisPublisher.publishWithHeaders (frames only when headers exist)
RedisPublisher publisher = RedisPublisher.create(redis, "orders");
Tracing.publish(tracer, "urn:babel:orders:created", Map.of("order_id", 1042), "orders",
    (envelope, headers) -> publisher.publishWithHeaders(envelope, headers));

// consume: a header-aware handler receives the surfaced headers for wrapHandler's Supplier
RedisConsumer.builder(redis, "orders")
    .handler("urn:babel:orders:created", (env, body, headers) ->
        Tracing.wrapHandler(tracer, h, () -> headers).handle(env))
    .build();
```

A header-less `publish(...)` stores the bare envelope **byte-for-byte**; a bare
(un-framed) value still consumes — the consumer detects a frame by the reserved
`__bq_frame` sentinel (a frozen envelope never carries it), and the `LREM` ack handle
stays the stored value, so cross-version queues interoperate. The existing
`(env, body)` handler keeps working. Requires `babelqueue-core` ≥ 1.5.0 (this release builds on 1.15.0); no new runtime
dependency (the frame codec is self-contained, the seam is a plain `Map<String,String>`).

## Build & test

```bash
mvn verify
```

Unit tests mock the `RedisCommands` seam (no Redis, no network) with Mockito. The cross-SDK
conformance suite's `redis_layout` / `redis_delay` behavioural cases (Lua scripts, sweep, delayed
window) need a live Redis: set `BQ_REDIS_URL` (default `redis://localhost:6379`). Without Redis
they are skipped; with `BQ_REQUIRE_REDIS=1` (as in CI, a `redis:7` service) an unreachable Redis
fails the build. The pure cases (key names, the delayed-score formula) always run. JaCoCo gates
the build at ≥90% line coverage.

## License

MIT
