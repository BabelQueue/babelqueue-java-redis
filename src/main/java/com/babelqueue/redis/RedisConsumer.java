package com.babelqueue.redis;

import com.babelqueue.BabelQueueException;
import com.babelqueue.DeadLetterEvent;
import com.babelqueue.DeadLetterObserver;
import com.babelqueue.DeadLetters;
import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import com.babelqueue.PoisonRecord;
import com.babelqueue.UnknownUrnException;
import io.lettuce.core.RedisCommandInterruptedException;
import io.lettuce.core.api.sync.RedisCommands;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.function.IntToDoubleFunction;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * Reserves messages from a Redis queue, decodes and validates each, routes it to the handler
 * registered for its URN, and acks it on success. Two layouts are supported ({@link RedisLayout}):
 *
 * <ul>
 *   <li><b>{@code LEGACY}</b> (default) &mdash; the Java-owned reliable queue. A Lua script atomically
 *       {@code LMOVE}s the head of {@code <queue>} to {@code <queue>:processing} and records a deadline
 *       member {@code <token>:<raw>} in {@code <queue>:processing:deadlines}. A successful handler acks
 *       with a gated script (the deadline member must still exist, so a late ack by a worker whose
 *       reservation was already swept touches nothing). Before every reserve the consumer <em>sweeps</em>
 *       expired deadline members back to the ready list, so a message held by a killed worker is
 *       redelivered after {@code retry_after} (default 90 s) with its body unchanged. The ready list is
 *       polled non-blockingly with a 100 ms &rarr; 1 s backoff.</li>
 *   <li><b>{@code ZSET}</b> (opt-in) &mdash; Laravel's layout on a shared queue ({@code queues:<queue>},
 *       {@code :delayed}, {@code :reserved}, {@code :notify}). Reserve is Laravel's pop script: it
 *       increments {@code attempts} and records the re-encoded job in {@code :reserved} with a deadline;
 *       the handler still sees the job exactly as stored, with {@code attempts} reported as the stored
 *       value + 1. Due {@code :delayed} and expired {@code :reserved} members are migrated back to the
 *       ready list before every reserve (an unacknowledged message is redelivered with one more attempt).
 *       A body the script cannot decode is dead-lettered to {@code <queue>.dlq} (zset: the prefixed
 *       {@code queues:<queue>.dlq} list plus a {@code :notify} token, ADR-0043).</li>
 * </ul>
 *
 * <p>The poll loop never stops on a bad message &mdash; observe via {@code onError}/{@code onUnknownUrn}.
 * A non-conformant envelope is reported and moved to {@code <queue>.dlq}. A URN with no handler (and no
 * {@code onUnknownUrn}) is reported and moved to {@code <queue>.dlq} too, annotated
 * {@code dead_letter.reason = "unknown_urn"}, by the same atomic gated script (no ack).
 *
 * <p>A throwing handler is reported, then the delivery is <em>counted</em> (ADR-0036 decision 8: the stored
 * {@code attempts} plus one for this delivery, which is the {@code attempts} a zset handler sees). While the count
 * is below {@link Builder#maxTries(int) maxTries} (default 3):
 * <ul>
 *   <li><b>zset layout</b> &mdash; the message is released to {@code :delayed} with {@code attempts + 1}
 *       (A2) once a delay source is configured. The delay is, in order of precedence: the explicit {@code failureDelaySeconds} (a constant);
 *       else the retry backoff {@code d(n) = min(max, base * multiplier^(n-1))} with {@code n} the 1-based
 *       delivery number the handler saw (ADR-0034 section 9, see {@code retryBackoff*}). When neither is
 *       configured the reservation is left alone and the message is redelivered once {@code retry_after}
 *       expires (the reserve script has already incremented {@code attempts}, so the count still grows). A
 *       resulting delay is capped at {@link #MAX_FAILURE_DELAY_SECONDS}.</li>
 *   <li><b>legacy layout</b> &mdash; there is no {@code :delayed} set, so the reservation is <em>re-armed</em> in place:
 *       the stored body is re-encoded with {@code attempts + 1} (a legacy reserve does not increment it) under a new
 *       deadline, and the ordinary sweep returns it to the ready list when that deadline passes. The wait is the first
 *       step that is <em>greater than zero</em> of: the explicit {@code failureDelaySeconds}, the retry backoff for the
 *       delivery number, and the {@code retry_after} lease (default 90 s, the wait a failed legacy message had before
 *       {@code maxTries} existed); a zero or unset step is skipped, so {@code failureDelaySeconds(0)} does not release at
 *       once. A transient failure therefore cannot burn all {@code maxTries} deliveries in milliseconds. Only when
 *       {@code retry_after} is disabled ({@link Builder#retryAfterDisabled()}) or 0 and every earlier step is 0 or unset
 *       is there nothing to wait for: the attempt is counted and the message is released to the ready list at once.</li>
 * </ul>
 * When the count reaches {@code maxTries} the message is <em>exhausted</em> (ADR-0044): with the DLQ on it is moved
 * to {@code <queue>.dlq} annotated {@code dead_letter.reason = "failed"}; with the DLQ off
 * ({@link Builder#deadLetterEnabled(boolean) deadLetterEnabled(false)}) it is acked and dropped, with exactly one
 * warning log (see below). The retry is therefore bounded; it never loops without end.
 *
 * <p><b>Terminal drop log (ADR-0044).</b> With the DLQ off, an exhausted message ({@code reason=exhausted}) and an
 * unmapped URN ({@code reason=dead_letter_disabled}; this consumer's fixed strategy is {@code dead_letter}) are acked
 * and written to no queue, so each one is logged once at {@code WARNING} through {@link System.Logger} (logger name
 * {@code com.babelqueue.redis.RedisConsumer}): {@code Terminal drop: reason=<reason> meta_id=<meta.id>
 * trace_id=<trace_id> queue=<queue> attempts=<counted>}. A poison body is never dropped: it is dead-lettered in every
 * configuration (ADR-0037 decision 5).
 *
 * <p>A legacy reserved value carrying out-of-band headers (e.g. a W3C {@code traceparent}, ADR-0028) is
 * wrapped in a transport-owned {@link RedisFrame}; the consumer unframes it transparently and surfaces
 * the headers to a {@link HeaderHandler}. The zset layout carries no frames or headers: Laravel's
 * script re-encodes the job with cjson, so there is no out-of-band channel on a shared queue (A3) &mdash;
 * the {@code trace_id} still travels in the envelope.
 */
public final class RedisConsumer {

    /** Notified of a non-conformant envelope, an unmapped URN (no {@code onUnknownUrn}; then dead-lettered), or a throwing handler. */
    @FunctionalInterface
    public interface ErrorHandler {
        void onError(Throwable error, Envelope envelope, String body);
    }

    /**
     * Called instead of dead-lettering when a URN has no handler; the message is then acked (no DLQ record, and no
     * terminal-drop warning: the caller chose to handle the URN, ADR-0044 decision 5).
     */
    @FunctionalInterface
    public interface UnknownUrnHandler {
        void onUnknownUrn(Envelope envelope, String body);
    }

    /**
     * A header-aware handler: like {@link BabelHandler} but also receives the message's
     * out-of-band transport headers (e.g. a carried {@code traceparent}; empty when none).
     * It is the consume-side seam for the optional core
     * {@code com.babelqueue.otel.Tracing#wrapHandler(io.opentelemetry.api.trace.Tracer,
     * com.babelqueue.idempotency.Handler, java.util.function.Supplier)}:
     *
     * <pre>{@code
     * RedisConsumer.builder(redis, "orders")
     *     .handler(urn, (env, body, headers) -> Tracing
     *         .wrapHandler(tracer, h, () -> headers)
     *         .handle(env))
     *     .build();
     * }</pre>
     */
    @FunctionalInterface
    public interface HeaderHandler {
        void handle(Envelope envelope, String body, Map<String, String> headers) throws Exception;
    }

    /** Internal adapter so a {@link BabelHandler} and a {@link HeaderHandler} share one dispatch path. */
    @FunctionalInterface
    private interface Registered {
        void handle(Envelope envelope, String body, Map<String, String> headers) throws Exception;
    }

    /**
     * Upper bound on a failure delay, in seconds (30 days). A larger or infinite delay (a "park it"
     * policy) is clamped here so the {@code :delayed} score can never overflow into an instant redelivery.
     */
    public static final double MAX_FAILURE_DELAY_SECONDS = 30d * 24 * 3600;

    /** Default for {@link Builder#maxTries(int)}: the ADR-0036 default of three deliveries. */
    public static final int DEFAULT_MAX_TRIES = 3;

    private static final System.Logger LOG = System.getLogger(RedisConsumer.class.getName());

    private static final long BACKOFF_START_MS = 100;
    private static final long BACKOFF_CAP_MS = 1000;

    private final RedisQueueOps ops;
    private final String queue;
    private final Map<String, Registered> handlers;
    private final long blockTimeoutSeconds;
    private final Double failureDelaySeconds;
    private final IntToDoubleFunction retryDelay;
    private final ErrorHandler onError;
    private final UnknownUrnHandler onUnknownUrn;
    private final DeadLetterObserver deadLetterObserver;
    private final int maxTries;
    private final boolean deadLetterEnabled;
    private final Consumer<String> warnSink;
    private final LongSupplier nanoClock;
    private final LongConsumer sleeper;
    private long backoffMs = BACKOFF_START_MS;

    private RedisConsumer(Builder builder) {
        this.queue = builder.queue;
        this.ops = builder.ops != null
            ? builder.ops
            : new RedisQueueOps(
                builder.redis,
                builder.queue,
                builder.layout,
                builder.keyPrefix,
                builder.retryAfterSeconds,
                builder.migrationBatchSize,
                builder.clock);
        this.handlers = Map.copyOf(builder.handlers);
        this.blockTimeoutSeconds = builder.blockTimeoutSeconds;
        this.failureDelaySeconds = builder.failureDelaySeconds;
        this.retryDelay = builder.resolveRetryDelay();
        this.onError = builder.onError;
        this.onUnknownUrn = builder.onUnknownUrn;
        this.deadLetterObserver = builder.deadLetterObserver;
        this.maxTries = builder.maxTries;
        this.deadLetterEnabled = builder.deadLetterEnabled;
        this.warnSink = builder.warnSink != null ? builder.warnSink : message -> LOG.log(System.Logger.Level.WARNING, message);
        this.nanoClock = builder.nanoClock;
        this.sleeper = builder.sleeper;
    }

    public static Builder builder(RedisCommands<String, String> redis, String queue) {
        return new Builder(redis, queue);
    }

    /**
     * Reserve at most one message, route it, and ack it when handled. Waits up to the configured
     * block timeout (in slices of at most one second, so a due delayed or expired reservation is noticed
     * promptly) for a message to arrive. Returns the number of messages reserved this call (0 or 1).
     */
    public int poll() {
        long startNanos = nanoClock.getAsLong();
        long timeoutNanos = blockTimeoutSeconds * 1_000_000_000L;
        while (true) {
            Reservation reservation = ops.reserve();
            if (reservation != null) {
                backoffMs = BACKOFF_START_MS;
                handle(reservation);
                return 1;
            }
            long remainingNanos = blockTimeoutSeconds <= 0
                ? Long.MAX_VALUE
                : timeoutNanos - (nanoClock.getAsLong() - startNanos);
            if (remainingNanos <= 0 || Thread.currentThread().isInterrupted()) {
                return 0;
            }
            try {
                waitForWork(remainingNanos);
            } catch (RedisCommandInterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return 0;
            }
        }
    }

    /** Wait one slice (&le; 1 s, &le; the remaining budget): a notify block (zset) or a backoff sleep (legacy). */
    private void waitForWork(long remainingNanos) {
        if (ops.layout() == RedisLayout.ZSET) {
            double slice = Math.min(1.0, remainingNanos / 1e9);
            ops.awaitNotify(slice);
            return;
        }
        long sliceMs = Math.max(1, Math.min(backoffMs, remainingNanos / 1_000_000L));
        sleeper.accept(sliceMs);
        backoffMs = Math.min(backoffMs * 2, BACKOFF_CAP_MS);
    }

    /** Poll until the current thread is interrupted (each poll waits, so this does not busy-loop). */
    public void run() {
        run(() -> !Thread.currentThread().isInterrupted());
    }

    /** Poll while {@code shouldContinue} returns true. */
    public void run(BooleanSupplier shouldContinue) {
        while (shouldContinue.getAsBoolean()) {
            poll();
        }
    }

    /** Settles one reserved message (package-private: the conformance runner drives a given reservation). */
    void handle(Reservation reservation) {
        boolean zset = ops.layout() == RedisLayout.ZSET;
        // Legacy: the stored value may be a transport-owned header frame (ADR-0028) or a bare envelope.
        // Zset: Laravel's layout has no frame (A3) - the value is the job as stored.
        // A stored value that is not valid UTF-8 is never an envelope and carries no readable frame: keep it as stored.
        RedisFrame.Unframed unframed = zset || reservation.hasInvalidUtf8()
            ? new RedisFrame.Unframed(reservation.body(), Map.of())
            : RedisFrame.unframe(reservation.body());
        String body = unframed.body();
        Map<String, String> headers = unframed.headers();
        // The zset reserve already decoded the stored value to classify it; reuse that instead of parsing twice.
        Envelope envelope = zset && reservation.decoded() != null ? reservation.decoded() : EnvelopeCodec.decode(body);

        if (reservation.poison() || reservation.hasInvalidUtf8()) {
            boolean undecodable = reservation.hasInvalidUtf8() || reservation.decoded() == null;
            report(new BabelQueueException(undecodable
                    ? "Dead-lettered a Redis job the reserve script could not decode."
                    : "Rejected a BabelQueue envelope from Redis without a supported meta.schema_version."),
                envelope, body);
            deadLetter(reservation, poisonRecord(reservation, body), "poison", queue);
            return;
        }
        if (!EnvelopeCodec.accepts(envelope)) {
            report(new BabelQueueException("Rejected a non-conformant BabelQueue envelope from Redis."),
                envelope, body);
            deadLetter(reservation, poisonRecord(reservation, body), "poison", queue);
            return;
        }
        if (zset) {
            // Laravel's reserve incremented attempts in the stored copy; hand the handler stored + 1.
            envelope = envelope.withAttempts(Math.max(envelope.attempts(), 0) + 1);
        }

        String urn = EnvelopeCodec.urn(envelope);
        Registered handler = handlers.get(urn);
        if (handler == null) {
            if (onUnknownUrn != null) {
                onUnknownUrn.onUnknownUrn(envelope, body);
                ops.ack(reservation);
            } else {
                // error-handling.md section 6 / ADR-0009: an unroutable message is dead-lettered (reason
                // unknown_urn), not left to lapse and be redelivered forever. With the DLQ off (ADR-0044) it is
                // acked and dropped with a warning: the fixed strategy is dead_letter, so the reason is
                // dead_letter_disabled.
                UnknownUrnException error = new UnknownUrnException(urn);
                report(error, envelope, body);
                if (deadLetterEnabled) {
                    deadLetter(reservation, unknownUrnRecord(envelope, headers, error, reservation, zset), "unknown_urn",
                        sourceQueue(envelope));
                } else {
                    terminalDrop(reservation, "dead_letter_disabled", envelope, countedAttempts(envelope, zset));
                }
            }
            return;
        }

        try {
            handler.handle(envelope, body, headers);
        } catch (Exception error) {
            report(error, envelope, body);
            failed(reservation, envelope, headers, error, zset);
            return;
        }
        ops.ack(reservation);
    }

    /**
     * A handler threw. Below {@code maxTries} the message is retried after the configured delay (zset: released to
     * {@code :delayed}, or left to the {@code retry_after} recovery; legacy: re-armed in place with {@code attempts + 1}
     * for that delay, else the {@code retry_after} lease, else released at once when recovery is disabled); at the cap it is
     * exhausted: dead-lettered, or acked and dropped with a warning when the DLQ is off (ADR-0044 decision 3).
     */
    private void failed(Reservation reservation, Envelope envelope, Map<String, String> headers, Exception error, boolean zset) {
        int counted = countedAttempts(envelope, zset);
        if (counted >= maxTries) {
            if (deadLetterEnabled) {
                deadLetter(reservation, failedRecord(envelope, headers, error, counted, reservation, zset), "failed",
                    sourceQueue(envelope));
            } else {
                terminalDrop(reservation, "exhausted", envelope, counted);
            }
            return;
        }
        if (zset) {
            // The delay: the explicit failureDelaySeconds (0 releases at once), else the retry backoff for this
            // delivery number, else none.
            Double delay = failureDelay(counted);
            if (delay != null) {
                ops.release(reservation, delay);
            }
            // else: no failureDelaySeconds / backoff configured -> leave the reservation, recovered after retry_after.
            return;
        }
        // Legacy: a reserve does not bump attempts and there is no :delayed set, so the reservation is re-armed in
        // place with attempts + 1 and a new deadline; the sweep returns it. The wait is the first step that is > 0 of
        // failureDelaySeconds, the retry backoff and the retry_after lease; null here means "the lease".
        ops.rearm(reservation, positiveFailureDelay(counted));
    }

    /**
     * The attempts counted for this delivery (ADR-0036 decision 8): the stored {@code attempts} plus one. The zset
     * envelope already carries stored + 1 (the {@code handle} adjustment), the legacy one carries the stored value.
     */
    private static int countedAttempts(Envelope envelope, boolean zset) {
        int attempts = Math.max(envelope.attempts(), 0);
        return zset ? attempts : attempts + 1;
    }

    /**
     * The terminal drop of ADR-0044: ack the reservation (nothing is written to any queue) and, only when the ack
     * removed it, write the one warning. A reservation that was already swept or settled was not dropped by this
     * consumer, so it logs nothing.
     */
    private void terminalDrop(Reservation reservation, String reason, Envelope envelope, int counted) {
        if (!ops.ack(reservation)) {
            return;
        }
        String metaId = envelope.meta() != null && envelope.meta().id() != null ? envelope.meta().id() : "";
        String traceId = envelope.traceId() != null ? envelope.traceId() : "";
        try {
            warnSink.accept("Terminal drop: reason=" + reason + " meta_id=" + metaId + " trace_id=" + traceId
                + " queue=" + queue + " attempts=" + counted);
        } catch (RuntimeException ignored) { // NOPMD - a failing log sink must never reach the settle path
            // the message is already acked; nothing to undo
        }
    }

    /**
     * Moves the reservation to {@code <queue>.dlq} and, only when {@link RedisQueueOps#deadLetter} confirms the
     * write, calls the optional {@link DeadLetterObserver} exactly once (ADR-0039 section 5.1). A {@code false}
     * result (the reservation was swept or already settled, nothing was written) calls nothing. The observer is
     * isolated through {@link DeadLetterObserver#notifySafely}: it never changes the DLQ result or the reservation.
     */
    private void deadLetter(Reservation reservation, String record, String reason, String eventQueue) {
        if (ops.deadLetter(reservation, record) && deadLetterObserver != null) {
            DeadLetterObserver.notifySafely(deadLetterObserver,
                new DeadLetterEvent(eventQueue, RedisQueues.dlq(queue), reason));
        }
    }

    /**
     * The source queue of a dead-letter event for a decoded, accepted envelope: its {@code meta.queue}, else this
     * consumer's queue (ADR-0039 section 5.1). A poison value has no accepted envelope and reports the consumer's
     * queue.
     */
    private String sourceQueue(Envelope envelope) {
        if (envelope != null && envelope.meta() != null
            && !EnvelopeCodec.isBlankAscii(envelope.meta().queue())) {
            return envelope.meta().queue();
        }
        return queue;
    }

    /**
     * The DLQ record of an unmapped URN: the envelope plus the additive {@code dead_letter} block
     * ({@code reason: unknown_urn}, {@code original_queue}, {@code attempts}, {@code lang}). On the legacy
     * layout the header frame is carried over so a {@code traceparent} survives; the zset layout stays bare
     * (no frames, A3). If the record cannot be built the stored value is dead-lettered unchanged, so the
     * message is never lost.
     */
    String unknownUrnRecord(
        Envelope envelope, Map<String, String> headers, UnknownUrnException error, Reservation reservation, boolean zset) {
        try {
            Envelope dead = DeadLetters.annotate(
                envelope,
                "unknown_urn",
                queue,
                envelope.attempts(),
                error.getMessage(),
                UnknownUrnException.class.getName());
            String encoded = EnvelopeCodec.encode(dead);
            return zset ? encoded : RedisFrame.frame(encoded, headers);
        } catch (RuntimeException e) {
            return reservation.body();
        }
    }

    /**
     * The DLQ record of an exhausted handler failure: the envelope with {@code attempts} raised to the counted value
     * and the additive {@code dead_letter} block ({@code reason: failed}, {@code error}, {@code exception},
     * {@code original_queue}, {@code attempts}, {@code lang}). The legacy layout keeps the header frame (so a
     * {@code traceparent} survives), the zset layout stays bare (no frames, A3). If the record cannot be built the
     * stored value is dead-lettered unchanged, so the message is never lost.
     */
    String failedRecord(
        Envelope envelope, Map<String, String> headers, Exception error, int counted, Reservation reservation, boolean zset) {
        try {
            Envelope dead = DeadLetters.annotate(
                envelope.withAttempts(counted),
                "failed",
                queue,
                counted,
                error.getMessage(),
                error.getClass().getName());
            String encoded = EnvelopeCodec.encode(dead);
            return zset ? encoded : RedisFrame.frame(encoded, headers);
        } catch (RuntimeException e) {
            return reservation.body();
        }
    }

    /**
     * The DLQ record of a poison value (ADR-0035): the original bytes with the additive {@code dead_letter} block
     * ({@code reason: poison}, {@code original_queue}, {@code attempts}, {@code lang}) spliced in when the value is
     * a strict JSON object, else a {@code {"raw":...,"dead_letter":...}} wrapper (base64 + {@code raw_encoding}
     * when the bytes are not valid UTF-8). The record is the ADR shape itself, so a legacy header frame is
     * unwrapped (the poison value is the frame's {@code body}) and not re-applied. If the record cannot be built
     * the stored value is dead-lettered unchanged, so the message is never lost.
     */
    String poisonRecord(Reservation reservation, String body) {
        try {
            // Exact stored bytes when they are not valid UTF-8 (the text view is lossy), else the (unframed) body.
            byte[] raw = reservation.hasInvalidUtf8() ? reservation.bodyBytes() : body.getBytes(StandardCharsets.UTF_8);
            return PoisonRecord.build(raw, queue, 0, "Redis value is not a conformant BabelQueue envelope.",
                BabelQueueException.class.getName());
        } catch (RuntimeException e) {
            if (reservation.hasInvalidUtf8()) {
                throw e; // the text view is lossy: leave the reservation to be recovered rather than rewrite its bytes
            }
            return reservation.body();
        }
    }

    /**
     * Zset failure delay in seconds: the explicit {@code failureDelaySeconds} wins (0 releases at once); else the
     * backoff for {@code n} = the counted delivery number; else {@code null} (nothing configured: the caller leaves the
     * reservation to the {@code retry_after} recovery). A {@code NaN} or negative policy result counts as 0; {@code +Infinity} or
     * anything above {@link #MAX_FAILURE_DELAY_SECONDS} is clamped to it.
     */
    private Double failureDelay(int counted) {
        if (failureDelaySeconds != null) {
            return clampDelay(failureDelaySeconds);
        }
        if (retryDelay == null) {
            return null;
        }
        return clampDelay(retryDelay.applyAsDouble(Math.max(counted, 1)));
    }

    /**
     * Legacy failure delay: the first of the explicit {@code failureDelaySeconds} and the backoff for {@code counted}
     * that is greater than zero. A zero (or unset) step is skipped, so {@code failureDelaySeconds(0)} falls through to
     * the backoff and a policy that returns 0 falls through to the {@code retry_after} lease; {@code null} when no
     * step is positive (the caller then uses the lease, or releases at once when recovery is disabled).
     */
    private Double positiveFailureDelay(int counted) {
        if (failureDelaySeconds != null && clampDelay(failureDelaySeconds) > 0) {
            return clampDelay(failureDelaySeconds);
        }
        if (retryDelay != null) {
            double backoff = clampDelay(retryDelay.applyAsDouble(Math.max(counted, 1)));
            if (backoff > 0) {
                return backoff;
            }
        }
        return null;
    }

    private static double clampDelay(double delay) {
        if (Double.isNaN(delay) || delay < 0) {
            return 0.0;
        }
        return Math.min(delay, MAX_FAILURE_DELAY_SECONDS);
    }

    private void report(Throwable error, Envelope envelope, String body) {
        if (onError != null) {
            onError.onError(error, envelope, body);
        }
    }

    /** The logical queue name this consumer reserves from. */
    public String queue() {
        return queue;
    }

    /**
     * The in-flight key: {@code <queue>:processing} (legacy list) or {@code <prefix><queue>:reserved}
     * (zset sorted set).
     */
    public String processingQueue() {
        return ops.inFlightKey();
    }

    /** Fluent builder for {@link RedisConsumer}. */
    public static final class Builder {
        private final RedisCommands<String, String> redis;
        private final String queue;
        private final Map<String, Registered> handlers = new HashMap<>();
        private long blockTimeoutSeconds = 5;
        private RedisLayout layout = RedisLayout.LEGACY;
        private String keyPrefix;
        private Long retryAfterSeconds = RedisQueueOps.DEFAULT_RETRY_AFTER_SECONDS;
        private long migrationBatchSize = -1;
        private Double failureDelaySeconds;
        private IntToDoubleFunction retryPolicy;
        private double retryBackoffSeconds;
        private double retryBackoffMultiplier = 1.0;
        private double retryBackoffMaxSeconds;
        private boolean retryJitterFull;
        private DoubleSupplier random = () -> java.util.concurrent.ThreadLocalRandom.current().nextDouble();
        private ErrorHandler onError;
        private UnknownUrnHandler onUnknownUrn;
        private DeadLetterObserver deadLetterObserver;
        private int maxTries = DEFAULT_MAX_TRIES;
        private boolean deadLetterEnabled = true;
        private Consumer<String> warnSink;
        private RedisQueueOps ops;
        private DoubleSupplier clock = () -> System.currentTimeMillis() / 1000.0;
        private LongSupplier nanoClock = System::nanoTime;
        private LongConsumer sleeper = Builder::sleepMillis;

        private Builder(RedisCommands<String, String> redis, String queue) {
            this.redis = Objects.requireNonNull(redis, "redis");
            this.queue = Objects.requireNonNull(queue, "queue");
        }

        private static void sleepMillis(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        /** Register {@code handler} for {@code urn} (the last registration wins). */
        public Builder handler(String urn, BabelHandler handler) {
            this.handlers.put(urn, (env, body, headers) -> handler.handle(env, body));
            return this;
        }

        /**
         * Register a header-aware {@code handler} for {@code urn} (the last registration
         * wins) &mdash; it additionally receives the message's out-of-band transport headers,
         * the seam for OpenTelemetry {@code traceparent} propagation (ADR-0028). Legacy layout only;
         * the zset layout carries no headers (A3), so the map is empty there.
         */
        public Builder handler(String urn, HeaderHandler handler) {
            this.handlers.put(urn, handler::handle);
            return this;
        }

        public Builder handlers(Map<String, BabelHandler> handlers) {
            handlers.forEach((urn, h) -> this.handlers.put(urn, (env, body, headers) -> h.handle(env, body)));
            return this;
        }

        /**
         * Total seconds one {@link #poll()} waits for a message (default 5; {@code 0} waits indefinitely).
         * The wait is sliced into blocks of at most one second.
         */
        public Builder blockTimeoutSeconds(long seconds) {
            this.blockTimeoutSeconds = seconds;
            return this;
        }

        /** The key layout: {@link RedisLayout#LEGACY} (default) or {@link RedisLayout#ZSET} (Laravel). */
        public Builder layout(RedisLayout layout) {
            this.layout = Objects.requireNonNull(layout, "layout");
            return this;
        }

        /** Zset layout: the key prefix (default {@code queues:}, Laravel's default). */
        public Builder keyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
            return this;
        }

        /**
         * Seconds before an unacknowledged reservation is recovered (default 90). Must not be negative;
         * see {@link #retryAfterDisabled()} to turn recovery off.
         */
        public Builder retryAfterSeconds(long seconds) {
            this.retryAfterSeconds = seconds;
            return this;
        }

        /**
         * Disable recovery of this consumer's own reservations: their deadline is {@code +inf}, so they stay
         * reserved until acked. (The legacy sweep of <em>other</em> workers' expired reservations still runs.)
         */
        public Builder retryAfterDisabled() {
            this.retryAfterSeconds = null;
            return this;
        }

        /** Max items moved per migrate / sweep call (default {@code -1} = unbounded; otherwise positive). */
        public Builder migrationBatchSize(long batchSize) {
            this.migrationBatchSize = batchSize;
            return this;
        }

        /**
         * When a handler throws, retry the message after a constant {@code seconds} with {@code attempts + 1} (zset:
         * released to {@code :delayed}; legacy: the reservation is re-armed with that deadline). Unset by default;
         * when set it takes precedence over every {@code retryBackoff*} setting. When neither is set the message is
         * redelivered after {@code retry_after}. {@code 0} releases at once in the zset layout; in the legacy layout a
         * zero step is skipped (the backoff, then the {@code retry_after} lease, applies instead). Must be finite and {@code >= 0}; values above
         * {@link RedisConsumer#MAX_FAILURE_DELAY_SECONDS} are clamped to it.
         */
        public Builder failureDelaySeconds(double seconds) {
            if (!(seconds >= 0) || Double.isInfinite(seconds)) {
                throw new IllegalArgumentException("failureDelaySeconds must be a finite number >= 0");
            }
            this.failureDelaySeconds = seconds;
            return this;
        }

        /**
         * A custom retry backoff policy, {@code delayForAttempt(n)} = seconds to wait before redelivery, with
         * {@code n} the 1-based delivery number that just failed (both layouts). It is shaped to take the core
         * {@code RetryBackoff} (ADR-0034 section 9) as {@code policy::delaySeconds}; this module does not reference
         * that class, so it takes the plain function and adds no coupling to a core version. Overrides the
         * {@code retryBackoff*} scalar knobs; an explicit {@link #failureDelaySeconds} still wins over both.
         */
        public Builder retryBackoff(IntToDoubleFunction delayForAttempt) {
            this.retryPolicy = Objects.requireNonNull(delayForAttempt, "delayForAttempt");
            return this;
        }

        /**
         * A9 {@code retry_backoff}: the base delay in seconds (both layouts). Unset (or {@code 0}) the
         * scalar backoff is off and a failing message waits {@code retry_after};
         * a positive base turns the backoff on (zset layout: use {@link #failureDelaySeconds} {@code (0)} to release
         * immediately; legacy layout: a zero step is skipped, see the class documentation).
         */
        public Builder retryBackoff(double seconds) {
            if (!(seconds >= 0) || Double.isInfinite(seconds)) {
                throw new IllegalArgumentException("retry_backoff must be a finite number >= 0");
            }
            this.retryBackoffSeconds = seconds;
            return this;
        }

        /** A9 {@code retry_backoff_multiplier} (default {@code 1}, must be {@code >= 1}). */
        public Builder retryBackoffMultiplier(double multiplier) {
            if (!(multiplier >= 1) || Double.isInfinite(multiplier)) {
                throw new IllegalArgumentException("retry_backoff_multiplier must be a finite number >= 1");
            }
            this.retryBackoffMultiplier = multiplier;
            return this;
        }

        /** A9 {@code retry_backoff_max} in seconds (default {@code 0} = unlimited). */
        public Builder retryBackoffMax(double seconds) {
            if (!(seconds >= 0) || Double.isInfinite(seconds)) {
                throw new IllegalArgumentException("retry_backoff_max must be a finite number >= 0");
            }
            this.retryBackoffMaxSeconds = seconds;
            return this;
        }

        /** A9 {@code retry_jitter}: {@code "none"} (default) or {@code "full"} ({@code uniform(0, d(n))}). */
        public Builder retryJitter(String jitter) {
            Objects.requireNonNull(jitter, "jitter");
            // Same normalisation as the core RetryBackoff.Jitter.parse (strip + case-insensitive).
            switch (jitter.strip().toLowerCase(java.util.Locale.ROOT)) {
                case "none" -> this.retryJitterFull = false;
                case "full" -> this.retryJitterFull = true;
                default -> throw new IllegalArgumentException("retry_jitter must be 'none' or 'full', got: " + jitter);
            }
            return this;
        }

        /** Test seam: the uniform [0,1) source used by full jitter. */
        Builder randomSource(DoubleSupplier source) {
            this.random = Objects.requireNonNull(source, "source");
            return this;
        }

        /** The policy in force: the custom one, else the scalar knobs' formula, else none (reservation left). */
        private IntToDoubleFunction resolveRetryDelay() {
            if (retryPolicy != null) {
                return retryPolicy;
            }
            if (retryBackoffSeconds == 0) {
                // No backoff configured (also skips pow(): 0 * Infinity would be NaN for a huge n).
                return null;
            }
            double base = retryBackoffSeconds;
            double multiplier = retryBackoffMultiplier;
            double max = retryBackoffMaxSeconds;
            boolean full = retryJitterFull;
            DoubleSupplier source = random;
            return n -> {
                double d = base * Math.pow(multiplier, Math.max(n, 1) - 1);
                if (Double.isNaN(d) || Double.isInfinite(d)) {
                    d = max > 0 ? max : Double.MAX_VALUE;
                }
                if (max > 0 && d > max) {
                    d = max;
                }
                return full ? d * source.getAsDouble() : d;
            };
        }

        public Builder onError(ErrorHandler handler) {
            this.onError = handler;
            return this;
        }

        public Builder onUnknownUrn(UnknownUrnHandler handler) {
            this.onUnknownUrn = handler;
            return this;
        }

        /**
         * The number of deliveries a failing handler gets before the message is exhausted (default
         * {@value RedisConsumer#DEFAULT_MAX_TRIES}; must be {@code >= 1}). The count is the stored {@code attempts} plus one for the
         * current delivery (ADR-0036 decision 8): with {@code maxTries(3)} a message stored with {@code attempts = 2}
         * is exhausted by its next failure. An exhausted message goes to {@code <queue>.dlq} with
         * {@code dead_letter.reason = "failed"}, or is acked and dropped with a warning when
         * {@link #deadLetterEnabled(boolean)} is {@code false} (ADR-0044).
         */
        public Builder maxTries(int maxTries) {
            if (maxTries < 1) {
                throw new IllegalArgumentException("maxTries must be >= 1, got " + maxTries);
            }
            this.maxTries = maxTries;
            return this;
        }

        /**
         * The DLQ switch (default {@code true}). With {@code false} this consumer writes nothing to {@code <queue>.dlq}
         * for an exhausted handler failure or an unmapped URN: it acks the message and writes one terminal-drop warning
         * ({@code reason=exhausted} / {@code reason=dead_letter_disabled}, ADR-0044). A poison body is still
         * dead-lettered (ADR-0037 decision 5).
         */
        public Builder deadLetterEnabled(boolean enabled) {
            this.deadLetterEnabled = enabled;
            return this;
        }

        /** Test seam: where the terminal-drop warning goes (default {@link System.Logger} at {@code WARNING}). */
        Builder warnSink(Consumer<String> sink) {
            this.warnSink = sink;
            return this;
        }

        /**
         * Optional observer of the dead-letters this consumer itself writes (ADR-0039 section 5.1): called exactly
         * once per record moved to {@code <queue>.dlq} (a poison value, an unknown URN, an exhausted handler failure,
         * reason {@code failed}), after the atomic move is confirmed. The event carries the source queue (the envelope's {@code meta.queue}
         * for an unknown URN, else this consumer's queue name; a poison value always reports the consumer's queue),
         * {@code <queue>.dlq} and the {@code dead_letter.reason} ({@code poison}, {@code unknown_urn} or
         * {@code failed}).
         *
         * <p>It is <b>not</b> called when the move did not happen (the reservation was already swept or settled), for
         * a handler failure that is still being retried, for a terminal drop with the DLQ off (nothing is written), or
         * when an {@link #onUnknownUrn} hook acks the message instead. Anything the observer throws is logged and
         * swallowed; the ack, release and DLQ outcome never change. Unset (the default): behaviour is unchanged.
         * {@code com.babelqueue.otel.Metrics#deadLetterObserver} increments {@code babelqueue.dlq.messages}.
         */
        public Builder deadLetterObserver(DeadLetterObserver observer) {
            this.deadLetterObserver = observer;
            return this;
        }

        /** Test seam: replace the queue-state machine. */
        Builder ops(RedisQueueOps ops) {
            this.ops = ops;
            return this;
        }

        /** Test seam: the epoch-seconds clock. */
        Builder clock(DoubleSupplier clock) {
            this.clock = clock;
            return this;
        }

        /** Test seam: the monotonic clock and sleeper used by the poll wait. */
        Builder waitHooks(LongSupplier nanoClock, LongConsumer sleeper) {
            this.nanoClock = nanoClock;
            this.sleeper = sleeper;
            return this;
        }

        public RedisConsumer build() {
            return new RedisConsumer(this);
        }
    }
}
