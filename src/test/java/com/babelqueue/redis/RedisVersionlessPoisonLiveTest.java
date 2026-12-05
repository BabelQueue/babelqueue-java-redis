package com.babelqueue.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * A body without a supported {@code meta.schema_version} (no {@code meta}, a {@code meta} without it, {@code null},
 * or a value other than {@code 1}) is poison at reservation (error-handling.md section 7, message-envelope.md
 * section 8 rule 2): the consumer dead-letters the raw body with {@code reason: poison} and never calls a handler,
 * and nothing is left in {@code :reserved}. Same live-Redis plumbing as {@link RedisUnknownUrnLiveTest}.
 */
class RedisVersionlessPoisonLiveTest {

    private static final String URL = envOr("BQ_REDIS_URL", "redis://localhost:6379");
    private static final boolean REQUIRED = System.getenv("BQ_REQUIRE_REDIS") != null;
    private static final String URN = "urn:bq:orders:created";
    private static final String TRACE = "7b3f9c2a-e41d-4f88-9b2a-1c0d5e6f7a8b";

    private static RedisClient client;
    private static RedisCommands<String, String> redis;
    private static String unavailable;

    private static String body(String meta) {
        return "{\"job\":\"" + URN + "\",\"trace_id\":\"" + TRACE + "\",\"data\":{\"order_id\":1042}"
            + meta + ",\"attempts\":0}";
    }

    private static final String META_PREFIX = ",\"meta\":{\"id\":\"f1e2d3c4-b5a6-4789-90ab-cdef01234567\","
        + "\"queue\":\"orders\",\"lang\":\"php\"";
    private static final String META_SUFFIX = ",\"created_at\":1749132727000}";

    private static final List<String> VERSIONLESS = List.of(
        body(META_PREFIX + ",\"schema_version\":2" + META_SUFFIX),
        body(META_PREFIX + META_SUFFIX),
        body(META_PREFIX + ",\"schema_version\":null" + META_SUFFIX),
        body(""));

    @Test
    void schemaVersionSupportedAcceptsOnlyAnExplicitVersionOne() {
        assertTrue(RedisQueueOps.schemaVersionSupported(body(META_PREFIX + ",\"schema_version\":1" + META_SUFFIX)));
        for (String raw : VERSIONLESS) {
            assertFalse(RedisQueueOps.schemaVersionSupported(raw), raw);
        }
        assertFalse(RedisQueueOps.schemaVersionSupported("not json"));
    }

    /** The reserve itself reports the body as poison (the consumer's own {@code accepts()} check is not enough). */
    @Test
    @Tag("live")
    void zsetReserveClassifiesVersionlessBodiesAsPoison() {
        requireRedis();
        for (String raw : VERSIONLESS) {
            String queue = "orders-versionless-" + UUID.randomUUID().toString().substring(0, 8);
            RedisQueueOps ops = new RedisQueueOps(redis, queue, RedisLayout.ZSET, null, 90L, -1,
                () -> System.currentTimeMillis() / 1000.0);
            try {
                redis.rpush(ops.readyKey(), raw);
                redis.rpush(ops.notifyKey(), "1");

                Reservation reserved = ops.reserve();

                assertNotNull(reserved, raw);
                assertTrue(reserved.poison(), "reserve must report poison: " + raw);
                assertEquals(raw, reserved.body(), "the handler body is the raw value");
                assertEquals(1, ops.deliveryCount(reserved), raw);
            } finally {
                cleanup(ops);
            }
        }
    }

    @Test
    @Tag("live")
    void zsetVersionlessBodiesAreDeadLetteredAsPoisonWithoutReachingAHandler() {
        requireRedis();
        for (RedisLayout layout : RedisLayout.values()) {
            for (boolean withUnknownUrnHook : new boolean[] {false, true}) {
                for (String raw : VERSIONLESS) {
                    assertDeadLetteredAsPoison(layout, withUnknownUrnHook, raw);
                }
            }
        }
    }

    private static void assertDeadLetteredAsPoison(RedisLayout layout, boolean withUnknownUrnHook, String raw) {
        String where = layout + (withUnknownUrnHook ? "+onUnknownUrn" : "") + ": " + raw;
        String queue = "orders-versionless-" + UUID.randomUUID().toString().substring(0, 8);
        RedisQueueOps ops = new RedisQueueOps(redis, queue, layout, null, 90L, -1,
            () -> System.currentTimeMillis() / 1000.0);
        try {
            Throwable[] reported = {null};
            RedisConsumer.Builder builder = RedisConsumer.builder(redis, queue)
                .layout(layout)
                .blockTimeoutSeconds(2)
                .handler(URN, (env, body) -> fail("a versionless body must not reach a handler: " + where))
                .onError((err, env, body) -> reported[0] = err);
            if (withUnknownUrnHook) {
                builder.onUnknownUrn((env, body) -> fail("a versionless body is poison, not an unknown URN: " + where));
            }
            RedisConsumer consumer = builder.build();
            redis.rpush(ops.readyKey(), raw);
            if (layout == RedisLayout.ZSET) {
                redis.rpush(ops.notifyKey(), "1");
            }

            assertEquals(1, consumer.poll(), where);

            assertNotNull(reported[0], "the poison must be reported: " + where);
            // ADR-0043: the DLQ is an ordinary queue written with its queue's layout.
            if (layout == RedisLayout.ZSET) {
                assertEquals("queues:" + queue + ".dlq", ops.dlqKey(), where);
                assertEquals(1L, redis.llen("queues:" + queue + ".dlq"), "poison must land on the prefixed DLQ: " + where);
                assertEquals(1L, redis.llen("queues:" + queue + ".dlq:notify"), "the DLQ push wakes its consumers: " + where);
                assertEquals(0L, redis.llen(queue + ".dlq"), "the bare DLQ key is not written in the zset layout: " + where);
            } else {
                assertEquals(queue + ".dlq", ops.dlqKey(), where);
                assertEquals(1L, redis.llen(queue + ".dlq"), where);
                assertEquals(0L, redis.llen("queues:" + queue + ".dlq"), where);
            }
            List<String> dlq = redis.lrange(ops.dlqKey(), 0, -1);
            assertEquals(1, dlq.size(), "exactly one DLQ record: " + where);
            Envelope dead = EnvelopeCodec.decode(RedisFrame.unframe(dlq.get(0)).body());
            assertNotNull(dead.deadLetter(), dlq.get(0));
            assertEquals("poison", dead.deadLetter().reason(), where);
            assertTrue(dlq.get(0).contains("\"order_id\":1042"), "the original body is kept: " + dlq.get(0));
            assertEquals(0L, redis.llen(ops.readyKey()), where);
            assertEquals(0L, layout == RedisLayout.ZSET ? redis.zcard(ops.inFlightKey()) : redis.llen(ops.inFlightKey()),
                "nothing may stay in flight: " + where);
            assertEquals(0, consumer.poll(), "the message must not come back: " + where);
        } finally {
            cleanup(ops);
        }
    }

    private static void cleanup(RedisQueueOps ops) {
        redis.del(ops.readyKey(), ops.inFlightKey(), ops.delayedKey(), ops.notifyKey(), ops.deadlinesKey(), ops.dlqKey(),
            ops.dlqNotifyKey());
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
            System.getLogger(RedisVersionlessPoisonLiveTest.class.getName()).log(System.Logger.Level.WARNING,
                "SKIPPING the live versionless-poison cases: {0}", unavailable);
            Assumptions.abort(unavailable + " (set BQ_REQUIRE_REDIS to fail instead of skip)");
        }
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
        return value == null || value.isEmpty() ? fallback : value;
    }
}
