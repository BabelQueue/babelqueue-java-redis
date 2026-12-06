package com.babelqueue.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Live Redis: the bounded retry of ADR-0044 end to end. A handler that always fails is delivered {@code maxTries}
 * times and then exhausted: moved to {@code <queue>.dlq} (reason {@code failed}) with the DLQ on, acked and dropped
 * with one warning with it off. Same plumbing as {@link RedisUnknownUrnLiveTest}: {@code BQ_REDIS_URL}; an
 * unreachable Redis FAILS the run when {@code BQ_REQUIRE_REDIS} is set (CI) and skips the test otherwise.
 */
class RedisMaxTriesLiveTest {

    private static final String URL = envOr("BQ_REDIS_URL", "redis://localhost:6379");
    private static final boolean REQUIRED = System.getenv("BQ_REQUIRE_REDIS") != null;
    private static final String URN = "urn:bq:orders:created";

    private static RedisClient client;
    private static RedisCommands<String, String> redis;
    private static String unavailable;

    /**
     * Makes the retry immediate in the layout's own way. Zset: {@code failureDelaySeconds(0)} releases to {@code :delayed}
     * at once. Legacy: a zero delay is skipped (it never means "now"), so recovery is disabled instead: with no lease and
     * no positive delay the attempt is counted and the message is released at once.
     */
    private static void retryAtOnce(RedisConsumer.Builder consumer, RedisLayout layout) {
        if (layout == RedisLayout.ZSET) {
            consumer.failureDelaySeconds(0);
        } else {
            consumer.retryAfterDisabled();
        }
    }

    @ParameterizedTest
    @EnumSource(RedisLayout.class)
    @Tag("live")
    void aFailingHandlerIsDeliveredMaxTriesTimesThenDeadLettered(RedisLayout layout) {
        requireRedis();
        String queue = "orders-maxtries-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, layout, null, 90L, -1, () -> System.currentTimeMillis() / 1000.0);
        try {
            int[] deliveries = {0};
            List<Integer> seenAttempts = new ArrayList<>();
            RedisConsumer.Builder consumer = RedisConsumer.builder(redis, queue)
                .layout(layout)
                .blockTimeoutSeconds(1)
                .maxTries(3)
                .handler(URN, (env, raw) -> {
                    deliveries[0]++;
                    seenAttempts.add(env.attempts());
                    throw new IllegalStateException("always failing");
                });
            retryAtOnce(consumer, layout); // due at once, so the next poll sees it
            RedisConsumer built = consumer.build();
            RedisPublisher.builder(redis, queue).layout(layout).build().publish(URN, Map.of("order_id", 1));

            for (int poll = 0; poll < 6; poll++) {
                built.poll();
            }

            assertEquals(3, deliveries[0], "delivered maxTries times, no more");
            // legacy shows the stored attempts (0, 1, 2); zset shows stored + 1 (1, 2, 3)
            assertEquals(layout == RedisLayout.ZSET ? List.of(1, 2, 3) : List.of(0, 1, 2), seenAttempts);
            List<String> dlq = redis.lrange(ops.dlqKey(), 0, -1);
            assertEquals(1, dlq.size(), "the exhausted message must reach <queue>.dlq exactly once");
            Envelope dead = EnvelopeCodec.decode(RedisFrame.unframe(dlq.get(0)).body());
            assertEquals("failed", dead.deadLetter().reason());
            assertEquals(3, dead.deadLetter().attempts());
            assertEquals(0L, redis.llen(ops.readyKey()));
            assertEquals(0L, layout == RedisLayout.ZSET ? redis.zcard(ops.inFlightKey()) : redis.llen(ops.inFlightKey()));
            assertEquals(0L, redis.zcard(ops.delayedKey()));
            assertEquals(0L, redis.zcard(ops.deadlinesKey()));
        } finally {
            cleanup(ops);
        }
    }

    @ParameterizedTest
    @EnumSource(RedisLayout.class)
    @Tag("live")
    void withTheDlqOffTheExhaustedMessageIsDroppedWithOneWarningAndWritesNothing(RedisLayout layout) {
        requireRedis();
        String queue = "orders-maxtries-off-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, layout, null, 90L, -1, () -> System.currentTimeMillis() / 1000.0);
        try {
            List<String> logs = new ArrayList<>();
            int[] deliveries = {0};
            RedisConsumer.Builder consumer = RedisConsumer.builder(redis, queue)
                .layout(layout)
                .blockTimeoutSeconds(1)
                .maxTries(3)
                .deadLetterEnabled(false)
                .warnSink(logs::add)
                .handler(URN, (env, raw) -> {
                    deliveries[0]++;
                    throw new IllegalStateException("always failing");
                });
            retryAtOnce(consumer, layout);
            RedisConsumer built = consumer.build();
            RedisPublisher.builder(redis, queue).layout(layout).build().publish(URN, Map.of("order_id", 1));

            for (int poll = 0; poll < 6; poll++) {
                built.poll();
            }

            assertEquals(3, deliveries[0]);
            assertEquals(1, logs.size(), "exactly one warning: " + logs);
            assertTrue(logs.get(0).contains("reason=exhausted"), logs.get(0));
            assertTrue(logs.get(0).contains("queue=" + queue), logs.get(0));
            assertEquals(0L, redis.llen(ops.dlqKey()), "nothing is written with the DLQ off");
            assertEquals(0L, redis.llen(ops.readyKey()));
            assertEquals(0L, layout == RedisLayout.ZSET ? redis.zcard(ops.inFlightKey()) : redis.llen(ops.inFlightKey()));
            assertEquals(0L, redis.zcard(ops.delayedKey()));
            assertEquals(0L, redis.zcard(ops.deadlinesKey()));
        } finally {
            cleanup(ops);
        }
    }

    /**
     * Regression: a legacy retry below the cap must wait (the {@code retry_after} lease, or the retry backoff), not be
     * redelivered at once, so a transient failure cannot burn all {@code maxTries} deliveries in milliseconds.
     */
    @ParameterizedTest
    @EnumSource(RetryDelay.class)
    @Tag("live")
    void aLegacyRetryBelowTheCapWaitsForTheLeaseOrTheBackoff(RetryDelay source) {
        requireRedis();
        String queue = "orders-maxtries-wait-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, RedisLayout.LEGACY, null, 90L, -1,
            () -> System.currentTimeMillis() / 1000.0);
        try {
            List<Long> deliveredAt = new ArrayList<>();
            List<Integer> attempts = new ArrayList<>();
            RedisConsumer.Builder builder = RedisConsumer.builder(redis, queue)
                .layout(RedisLayout.LEGACY)
                .blockTimeoutSeconds(1)
                .handler(URN, (env, raw) -> {
                    deliveredAt.add(System.nanoTime());
                    attempts.add(env.attempts());
                    if (deliveredAt.size() == 1) {
                        throw new IllegalStateException("transient failure");
                    }
                });
            if (source == RetryDelay.LEASE) {
                builder.retryAfterSeconds(3); // the lease is the delay when no backoff is configured
            } else {
                builder.retryBackoff(3); // the backoff replaces the (default 90 s) lease
            }
            RedisConsumer consumer = builder.build();
            RedisPublisher.builder(redis, queue).layout(RedisLayout.LEGACY).build().publish(URN, Map.of("order_id", 1));

            assertEquals(1, consumer.poll());
            assertEquals(0, consumer.poll(), "the retry must not be redelivered at once");
            assertEquals(1, deliveredAt.size());
            assertEquals(1L, redis.llen(ops.inFlightKey()), "the message waits in :processing for its deadline");
            for (int i = 0; i < 6 && deliveredAt.size() < 2; i++) {
                consumer.poll();
            }

            assertEquals(2, deliveredAt.size(), "the retry must come back after the delay");
            double waited = (deliveredAt.get(1) - deliveredAt.get(0)) / 1e9;
            assertTrue(waited >= 1.5 && waited <= 6.0, "redelivered after " + waited + " s, expected about 3 s");
            assertEquals(List.of(0, 1), attempts, "the retry carries attempts + 1");
            assertEquals(0L, redis.llen(ops.dlqKey()));
            assertEquals(0L, redis.llen(ops.inFlightKey()));
        } finally {
            cleanup(ops);
        }
    }

    enum RetryDelay { LEASE, BACKOFF }

    /**
     * Regression: on the legacy layout a step that is 0 is skipped, not used. {@code failureDelaySeconds(0)} falls
     * through to the {@code retry_after} lease (and to the backoff when one is set); a backoff policy returning 0 falls
     * through to the lease. None of them may retry at once.
     */
    @ParameterizedTest
    @EnumSource(ZeroStep.class)
    @Tag("live")
    void aLegacyZeroDelayStepFallsThroughInsteadOfRetryingAtOnce(ZeroStep step) {
        requireRedis();
        String queue = "orders-maxtries-zero-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, RedisLayout.LEGACY, null, 90L, -1,
            () -> System.currentTimeMillis() / 1000.0);
        try {
            List<Long> deliveredAt = new ArrayList<>();
            RedisConsumer.Builder builder = RedisConsumer.builder(redis, queue)
                .layout(RedisLayout.LEGACY)
                .blockTimeoutSeconds(1)
                .retryAfterSeconds(3)
                .handler(URN, (env, raw) -> {
                    deliveredAt.add(System.nanoTime());
                    if (deliveredAt.size() == 1) {
                        throw new IllegalStateException("transient failure");
                    }
                });
            switch (step) {
                case ZERO_FAILURE_DELAY -> builder.failureDelaySeconds(0);
                case ZERO_POLICY -> builder.retryBackoff((int n) -> 0.0);
            }
            RedisConsumer consumer = builder.build();
            RedisPublisher.builder(redis, queue).layout(RedisLayout.LEGACY).build().publish(URN, Map.of("order_id", 1));

            assertEquals(1, consumer.poll());
            assertEquals(0, consumer.poll(), "a zero delay must not retry at once");
            assertEquals(1L, redis.llen(ops.inFlightKey()), "the message waits in :processing for the lease");
            for (int i = 0; i < 6 && deliveredAt.size() < 2; i++) {
                consumer.poll();
            }

            assertEquals(2, deliveredAt.size());
            double waited = (deliveredAt.get(1) - deliveredAt.get(0)) / 1e9;
            assertTrue(waited >= 1.5 && waited <= 6.0, "redelivered after " + waited + " s, expected about 3 s (the lease)");
        } finally {
            cleanup(ops);
        }
    }

    enum ZeroStep { ZERO_FAILURE_DELAY, ZERO_POLICY }

    /** With recovery disabled and no delay there is no lease: the attempt is counted and the retry is immediate. */
    @Test
    @Tag("live")
    void aLegacyRetryWithRecoveryDisabledAndNoDelayIsCountedAndReleasedAtOnce() {
        requireRedis();
        String queue = "orders-maxtries-nolease-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, RedisLayout.LEGACY, null, 90L, -1,
            () -> System.currentTimeMillis() / 1000.0);
        try {
            List<Integer> attempts = new ArrayList<>();
            RedisConsumer consumer = RedisConsumer.builder(redis, queue)
                .layout(RedisLayout.LEGACY)
                .blockTimeoutSeconds(1)
                .retryAfterDisabled()
                .maxTries(3)
                .handler(URN, (env, raw) -> {
                    attempts.add(env.attempts());
                    throw new IllegalStateException("always failing");
                })
                .build();
            RedisPublisher.builder(redis, queue).layout(RedisLayout.LEGACY).build().publish(URN, Map.of("order_id", 1));

            for (int poll = 0; poll < 4; poll++) {
                consumer.poll();
            }

            assertEquals(List.of(0, 1, 2), attempts, "counted and redelivered at once, then exhausted at maxTries");
            assertEquals(1L, redis.llen(ops.dlqKey()));
            assertEquals(0L, redis.llen(ops.inFlightKey()), "nothing is stranded in :processing");
            assertEquals(0L, redis.llen(ops.readyKey()));
        } finally {
            cleanup(ops);
        }
    }

    @Test
    @Tag("live")
    void aSucceedingHandlerOnTheSecondDeliveryEndsTheRetryWithoutADeadLetter() {
        requireRedis();
        String queue = "orders-maxtries-ok-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, RedisLayout.LEGACY, null, 90L, -1,
            () -> System.currentTimeMillis() / 1000.0);
        try {
            int[] deliveries = {0};
            RedisConsumer consumer = RedisConsumer.builder(redis, queue)
                .layout(RedisLayout.LEGACY)
                .blockTimeoutSeconds(1)
                .retryAfterDisabled() // legacy: no lease and no delay -> counted and released at once
                .handler(URN, (env, raw) -> {
                    if (++deliveries[0] == 1) {
                        throw new IllegalStateException("first delivery fails");
                    }
                })
                .build();
            RedisPublisher.builder(redis, queue).layout(RedisLayout.LEGACY).build().publish(URN, Map.of("order_id", 1));

            consumer.poll();
            consumer.poll();
            assertEquals(0, consumer.poll(), "nothing left once the retry succeeded");

            assertEquals(2, deliveries[0]);
            assertEquals(0L, redis.llen(ops.dlqKey()));
            assertEquals(0L, redis.llen(ops.inFlightKey()));
        } finally {
            cleanup(ops);
        }
    }

    private static synchronized void requireRedis() {
        if (redis == null && unavailable == null) {
            try {
                client = RedisClient.create(URL);
                StatefulRedisConnection<String, String> connection = client.connect();
                redis = connection.sync();
                redis.ping();
            } catch (RuntimeException e) {
                redis = null;
                unavailable = "Redis at " + URL + " is unreachable: " + e.getMessage();
            }
        }
        if (redis == null) {
            if (REQUIRED) {
                fail("BQ_REQUIRE_REDIS is set but " + unavailable);
            }
            System.getLogger(RedisMaxTriesLiveTest.class.getName()).log(System.Logger.Level.WARNING,
                "SKIPPING the live max-tries cases: {0}", unavailable);
            Assumptions.abort(unavailable + " (set BQ_REQUIRE_REDIS to fail instead of skip)");
        }
    }

    private static void cleanup(RedisQueueOps ops) {
        if (redis == null) {
            return;
        }
        redis.del(ops.readyKey(), ops.inFlightKey(), ops.delayedKey(), ops.notifyKey(), ops.deadlinesKey(), ops.dlqKey(),
            ops.dlqNotifyKey());
    }

    @AfterAll
    static void closeRedis() {
        if (client != null) {
            client.shutdown();
        }
        client = null;
        redis = null;
        unavailable = null;
    }

    private static String envOr(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
