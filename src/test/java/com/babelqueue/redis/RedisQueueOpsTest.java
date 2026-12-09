package com.babelqueue.redis;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import io.lettuce.core.ScriptOutputType;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** The queue-state machine against a recording mock: keys, arguments, scores and reply handling. */
class RedisQueueOpsTest {

    private static final Pattern TOKEN = Pattern.compile("[0-9a-f]{32}");
    private static final String BODY = EnvelopeCodec.encode(
        EnvelopeCodec.make("urn:babel:orders:created", Map.of("order_id", 1042), "orders", "trace-1"));

    private static RedisQueueOps ops(RecordingRedis rec, RedisLayout layout, Long retryAfter, long batch,
        double now) {
        return new RedisQueueOps(rec.redis, "orders", layout, null, retryAfter, batch, () -> now);
    }

    private static RedisQueueOps zset(RecordingRedis rec) {
        return ops(rec, RedisLayout.ZSET, 90L, -1, 1000.4);
    }

    private static RedisQueueOps legacy(RecordingRedis rec) {
        return ops(rec, RedisLayout.LEGACY, 90L, -1, 1000.4);
    }

    // ------------------------------------------------------------------------------- construction

    @Test
    void constructorValidatesItsArguments() {
        RecordingRedis rec = new RecordingRedis();
        assertThrows(NullPointerException.class,
            () -> new RedisQueueOps(null, "q", RedisLayout.ZSET, null, 90L, -1, () -> 0));
        assertThrows(NullPointerException.class,
            () -> new RedisQueueOps(rec.redis, null, RedisLayout.ZSET, null, 90L, -1, () -> 0));
        assertThrows(NullPointerException.class,
            () -> new RedisQueueOps(rec.redis, "q", null, null, 90L, -1, () -> 0));
        assertThrows(NullPointerException.class,
            () -> new RedisQueueOps(rec.redis, "q", RedisLayout.ZSET, null, 90L, -1, null));
        assertThrows(IllegalArgumentException.class, () -> ops(rec, RedisLayout.ZSET, -1L, -1, 0));
        assertThrows(IllegalArgumentException.class, () -> ops(rec, RedisLayout.ZSET, 90L, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> ops(rec, RedisLayout.ZSET, 90L, -2, 0));
        ops(rec, RedisLayout.ZSET, null, 100, 0); // null retry_after is the "disabled" value, not an error
        ops(rec, RedisLayout.ZSET, 0L, 1, 0);
    }

    @Test
    void keyNamesFollowTheLayoutAndPrefix() {
        RecordingRedis rec = new RecordingRedis();
        RedisQueueOps z = zset(rec);
        assertEquals(RedisLayout.ZSET, z.layout());
        assertEquals("orders", z.queue());
        assertEquals("queues:orders", z.readyKey());
        assertEquals("queues:orders:reserved", z.inFlightKey());
        assertEquals("queues:orders:delayed", z.delayedKey());
        assertEquals("queues:orders:notify", z.notifyKey());
        assertEquals("orders:processing:deadlines", z.deadlinesKey());
        assertEquals("queues:orders.dlq", z.dlqKey());
        assertEquals("queues:orders.dlq:notify", z.dlqNotifyKey());
        assertEquals(1000.4, z.now());

        RedisQueueOps l = legacy(rec);
        assertEquals(RedisLayout.LEGACY, l.layout());
        assertEquals("orders", l.readyKey());
        assertEquals("orders:processing", l.inFlightKey());
        assertEquals("orders.dlq", l.dlqKey());

        RedisQueueOps custom = new RedisQueueOps(rec.redis, "orders", RedisLayout.ZSET, "app:", 90L, -1, () -> 0);
        assertEquals("app:orders", custom.readyKey());
        assertEquals("app:orders.dlq", custom.dlqKey());
        assertEquals("app:orders.dlq:notify", custom.dlqNotifyKey());
        assertEquals("app:orders:reserved", custom.inFlightKey());
    }

    // ------------------------------------------------------------------------------------- scores

    @Test
    void delayScoreIsFloorNowPlusCeilDelay() {
        assertEquals(1002, RedisQueueOps.delayScore(1000.7, 1.5));
        assertEquals(1000, RedisQueueOps.delayScore(1000.0, 0));
        assertEquals(1001, RedisQueueOps.delayScore(1000.0, 0.2));
        assertEquals(1010, RedisQueueOps.delayScore(1000.99, 10));
    }

    @Test
    void deadlineArgIsFloorNowPlusRetryAfterOrPlusInf() {
        RecordingRedis rec = new RecordingRedis();
        assertEquals("1090", zset(rec).deadlineArg(1000.4));
        assertEquals("+inf", ops(rec, RedisLayout.LEGACY, null, -1, 0).deadlineArg(1000.4));
        assertEquals("1000", ops(rec, RedisLayout.ZSET, 0L, -1, 0).deadlineArg(1000.9));
    }

    @Test
    void tokensAre32LowercaseHexAndDistinct() {
        RedisQueueOps ops = legacy(new RecordingRedis());
        String a = ops.newToken();
        String b = ops.newToken();
        assertTrue(TOKEN.matcher(a).matches(), a);
        assertTrue(TOKEN.matcher(b).matches(), b);
        assertNotEquals(a, b);
    }

    // ------------------------------------------------------------------------------- zset reserve

    /**
     * lua-cjson decodes numbers it cannot encode ({@code 1e400}, {@code NaN}) and Redis Lua has no rollback, so
     * the reserve script must guard the re-encode with {@code pcall} - never a bare {@code cjson.encode}
     * after the {@code LPOP} (broker-bindings 1.1: the script MUST NOT fail after the pop).
     */
    @Test
    void zsetReserveScriptGuardsTheReEncodeWithPcall() {
        String script = RedisLua.ZSET_RESERVE;
        assertTrue(script.contains("pcall(cjson.encode, payload)"), "the re-encode is not pcall-guarded");
        assertTrue(script.contains("pcall(cjson.decode, job)"), "the decode is not pcall-guarded");
        assertFalse(Pattern.compile("(?<!pcall\\()cjson\\.encode\\(").matcher(script).find(),
            "an unprotected cjson.encode(...) call remains in the reserve script");
        int lpop = script.indexOf("redis.call('lpop', KEYS[1])");
        int encode = script.indexOf("pcall(cjson.encode");
        int zadd = script.indexOf("redis.call('zadd', KEYS[2], ARGV[1], reserved)");
        int poisonZadd = script.indexOf("redis.call('zadd', KEYS[2], ARGV[1], job)");
        assertTrue(lpop >= 0 && lpop < encode && encode < zadd && zadd < poisonZadd,
            "unexpected script shape: the encode failure must fall through to the raw poison write");
    }

    /**
     * broker-bindings 1.1 (conformance 1.14.0, {@code pcall_poison}): the popped message consumes its wake-up token
     * whichever way it went, so the poison branch must {@code LPOP} {@code :notify} too, after the raw write and
     * before it returns. The behavioural proof is the live {@code pcall_poison} conformance block.
     */
    @Test
    void zsetReservePoisonBranchConsumesTheNotifyToken() {
        String script = RedisLua.ZSET_RESERVE;
        int poisonZadd = script.indexOf("redis.call('zadd', KEYS[2], ARGV[1], job)");
        int poisonLpop = script.indexOf("redis.call('lpop', KEYS[3])", poisonZadd);
        int poisonReturn = script.indexOf("return {job, job}");
        assertTrue(poisonZadd >= 0 && poisonZadd < poisonLpop && poisonLpop < poisonReturn,
            "the poison branch must LPOP :notify after the raw :reserved write and before returning {job, job}");
    }

    @Test
    void zsetReserveMigratesDelayedThenReservedThenPops() {
        RecordingRedis rec = new RecordingRedis()
            .script(RedisLua.ZSET_MIGRATE, 0L)
            .script(RedisLua.ZSET_RESERVE, List.of(BODY, "reserved-copy"));

        Reservation r = zset(rec).reserve();

        assertEquals(BODY, r.body());
        assertEquals("reserved-copy", r.handle());
        assertFalse(r.poison());
        assertNotNull(r.decoded(), "the reserve keeps the envelope it decoded to classify the body");
        List<RecordingRedis.Call> migrate = rec.scriptCalls(RedisLua.ZSET_MIGRATE);
        assertEquals(2, migrate.size());
        assertArrayEquals(new String[] {"queues:orders:delayed", "queues:orders", "queues:orders:notify"},
            migrate.get(0).keys());
        assertArrayEquals(new String[] {"queues:orders:reserved", "queues:orders", "queues:orders:notify"},
            migrate.get(1).keys());
        assertEquals(List.of("1000", "-1"), migrate.get(0).values());
        assertEquals(ScriptOutputType.INTEGER, RecordingRedis.outputType(migrate.get(0)));

        RecordingRedis.Call pop = rec.scriptCalls(RedisLua.ZSET_RESERVE).get(0);
        assertArrayEquals(new String[] {"queues:orders", "queues:orders:reserved", "queues:orders:notify"},
            pop.keys());
        assertEquals(List.of("1090"), pop.values());
        assertEquals(ScriptOutputType.MULTI, RecordingRedis.outputType(pop));
    }

    @Test
    void zsetReserveFlagsAPoisonPop() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_RESERVE, List.of("not-json", "not-json"));
        Reservation r = zset(rec).reserve();
        assertTrue(r.poison());
        assertEquals("not-json", r.body());
    }

    @Test
    void zsetReserveOnAnEmptyQueueReturnsNull() {
        assertNull(zset(new RecordingRedis()).reserve());
        assertNull(zset(new RecordingRedis().script(RedisLua.ZSET_RESERVE, List.of("only-one"))).reserve());
        assertNull(zset(new RecordingRedis().script(RedisLua.ZSET_RESERVE, java.util.Arrays.asList("a", null)))
            .reserve());
    }

    @Test
    void zsetReserveSkipsTheReservedMigrationWhenRecoveryIsDisabled() {
        RecordingRedis rec = new RecordingRedis();
        ops(rec, RedisLayout.ZSET, null, 50, 1000.4).reserve();
        List<RecordingRedis.Call> migrate = rec.scriptCalls(RedisLua.ZSET_MIGRATE);
        assertEquals(1, migrate.size());
        assertEquals("queues:orders:delayed", migrate.get(0).keys()[0]);
        assertEquals(List.of("1000", "50"), migrate.get(0).values());
        assertEquals(List.of("+inf"), rec.scriptCalls(RedisLua.ZSET_RESERVE).get(0).values());
    }

    @Test
    void migrateAtSumsBothSourcesAndIsANoOpOnLegacy() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_MIGRATE, 2L, 3L);
        assertEquals(5, zset(rec).migrateAt(1000));

        RecordingRedis legacyRec = new RecordingRedis();
        assertEquals(0, legacy(legacyRec).migrateAt(1000));
        assertTrue(legacyRec.calls.isEmpty());

        assertEquals(0, zset(new RecordingRedis()).migrateAt(1000)); // a null script reply counts as 0
    }

    // ----------------------------------------------------------------------------- legacy reserve

    @Test
    void legacyReserveSweepsThenMovesTheHeadWithAFreshToken() {
        RecordingRedis rec = new RecordingRedis()
            .script(RedisLua.LEGACY_SWEEP, 0L)
            .script(RedisLua.LEGACY_RESERVE, BODY);

        Reservation r = legacy(rec).reserve();

        assertEquals(BODY, r.body());
        assertFalse(r.poison());
        assertTrue(TOKEN.matcher(r.handle()).matches());
        assertEquals(r.handle() + ":" + BODY, r.legacyMember());

        RecordingRedis.Call sweep = rec.scriptCalls(RedisLua.LEGACY_SWEEP).get(0);
        assertArrayEquals(new String[] {"orders", "orders:processing", "orders:processing:deadlines"}, sweep.keys());
        assertEquals(List.of("1000", "-1"), sweep.values());
        RecordingRedis.Call reserve = rec.scriptCalls(RedisLua.LEGACY_RESERVE).get(0);
        assertArrayEquals(new String[] {"orders", "orders:processing", "orders:processing:deadlines"}, reserve.keys());
        assertEquals(List.of("1090", r.handle()), reserve.values());
        assertEquals(ScriptOutputType.VALUE, RecordingRedis.outputType(reserve));
        assertTrue(rec.calls.indexOf(rec.scriptCalls(RedisLua.LEGACY_SWEEP).get(0))
            < rec.calls.indexOf(reserve), "the sweep runs before the reserve");
    }

    @Test
    void legacyReserveOnAnEmptyQueueReturnsNullAndUsesPlusInfWhenRecoveryIsOff() {
        RecordingRedis rec = new RecordingRedis();
        assertNull(ops(rec, RedisLayout.LEGACY, null, -1, 1000.4).reserve());
        assertEquals("+inf", rec.scriptCalls(RedisLua.LEGACY_RESERVE).get(0).values().get(0));
        // the sweep still runs with recovery off (it recovers other workers' reservations)
        assertEquals(1, rec.scriptCalls(RedisLua.LEGACY_SWEEP).size());
    }

    @Test
    void sweepAtIsLegacyOnly() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_SWEEP, 4L);
        assertEquals(4, legacy(rec).sweepAt(1000));
        assertEquals(0, zset(new RecordingRedis()).sweepAt(1000));
        assertEquals(0, legacy(new RecordingRedis()).sweepAt(1000));
    }

    // ----------------------------------------------------------------------------- delivery count

    @Test
    void deliveryCountIsStoredPlusOneOnZsetAndStoredOnLegacy() {
        String stored = EnvelopeCodec.encode(EnvelopeCodec.decode(BODY).withAttempts(2));
        RecordingRedis rec = new RecordingRedis();
        assertEquals(3, zset(rec).deliveryCount(new Reservation(stored, "h", false)));
        assertEquals(1, zset(rec).deliveryCount(new Reservation(stored, stored, true)));
        assertEquals(2, legacy(rec).deliveryCount(new Reservation(stored, "tok", false)));
    }

    // ------------------------------------------------------------------ byte-exact (invalid UTF-8)

    /** {@code {"a":"} + 0xFF + {@code "}}: well-formed JSON text around one byte that is not UTF-8. */
    private static final byte[] BAD = {'{', '"', 'a', '"', ':', '"', (byte) 0xFF, '"', '}'};

    @Test
    void zsetReserveKeepsTheExactBytesOfAPoisonThatIsNotUtf8() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_RESERVE, List.of(BAD, BAD));
        Reservation r = zset(rec).reserve();
        assertTrue(r.poison());
        assertTrue(r.hasInvalidUtf8());
        assertArrayEquals(BAD, r.bodyBytes());
        assertArrayEquals(BAD, r.handleBytes());
        assertArrayEquals(BAD, r.exactBody());
    }

    @Test
    void zsetAckOfANonUtf8ReservationRemovesTheExactMemberBytes() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_RESERVE, List.of(BAD, BAD)).zrem(1L);
        RedisQueueOps ops = zset(rec);
        Reservation r = ops.reserve();
        assertTrue(ops.ack(r));
        RecordingRedis.ByteCall zrem = rec.byteCalls.stream().filter(c -> c.method().equals("zrem")).findFirst().get();
        assertArrayEquals(BAD, zrem.values().get(0));
    }

    @Test
    void zsetDeadLetterOfANonUtf8ReservationUsesTheExactBytesForTheMemberAndTheRecord() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_RESERVE, List.of(BAD, BAD))
            .script(RedisLua.ZSET_DEAD_LETTER, 1L);
        RedisQueueOps ops = zset(rec);
        Reservation r = ops.reserve();
        byte[] record = "{\"raw\":\"/w==\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(ops.deadLetter(r, new String(record, java.nio.charset.StandardCharsets.UTF_8)));
        RecordingRedis.ByteCall call = rec.byteCalls.stream()
            .filter(c -> c.method().startsWith("eval")).reduce((a, b) -> b).get();
        assertArrayEquals(BAD, call.values().get(0));
        assertArrayEquals(record, call.values().get(1));
        assertTrue(ops.deadLetter(r));
        RecordingRedis.ByteCall raw = rec.byteCalls.stream()
            .filter(c -> c.method().startsWith("eval")).reduce((a, b) -> b).get();
        assertArrayEquals(BAD, raw.values().get(1));
    }

    @Test
    void legacyReserveKeepsTheExactBytesOfABodyThatIsNotUtf8() {
        RecordingRedis rec = new RecordingRedis()
            .script(RedisLua.LEGACY_SWEEP, 0L)
            .script(RedisLua.LEGACY_RESERVE, BAD);
        Reservation r = legacy(rec).reserve();
        assertFalse(r.poison());
        assertTrue(r.hasInvalidUtf8());
        assertArrayEquals(BAD, r.bodyBytes());
        byte[] member = r.exactLegacyMember();
        byte[] expected = new byte[33 + BAD.length];
        System.arraycopy((r.handle() + ":").getBytes(java.nio.charset.StandardCharsets.UTF_8), 0, expected, 0, 33);
        System.arraycopy(BAD, 0, expected, 33, BAD.length);
        assertArrayEquals(expected, member);
    }

    @Test
    void legacyAckAndDeadLetterOfANonUtf8BodyUseTheExactBytes() {
        RecordingRedis rec = new RecordingRedis()
            .script(RedisLua.LEGACY_SWEEP, 0L)
            .script(RedisLua.LEGACY_RESERVE, BAD)
            .script(RedisLua.LEGACY_ACK, 1L)
            .script(RedisLua.LEGACY_MOVE, 1L);
        RedisQueueOps ops = legacy(rec);
        Reservation r = ops.reserve();
        assertTrue(ops.ack(r));
        RecordingRedis.ByteCall ack = rec.byteCalls.stream()
            .filter(c -> c.method().startsWith("eval") && c.values().size() == 2).reduce((a, b) -> b).get();
        assertArrayEquals(r.exactLegacyMember(), ack.values().get(0));
        assertArrayEquals(BAD, ack.values().get(1));

        assertTrue(ops.deadLetter(r));
        RecordingRedis.ByteCall move = rec.byteCalls.stream()
            .filter(c -> c.method().startsWith("eval") && c.values().size() == 3).reduce((a, b) -> b).get();
        assertArrayEquals(r.exactLegacyMember(), move.values().get(0));
        assertArrayEquals(BAD, move.values().get(1));
        assertArrayEquals(BAD, move.values().get(2));
    }

    @Test
    void validUtf8ReservationsCarryNoByteCopyAndSettleOnTheTextPath() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_RESERVE, List.of(BODY, BODY)).zrem(1L);
        RedisQueueOps ops = zset(rec);
        Reservation r = ops.reserve();
        assertFalse(r.hasInvalidUtf8());
        assertNull(r.bodyBytes());
        assertNull(r.handleBytes());
        assertTrue(ops.ack(r));
        assertTrue(rec.byteCalls.stream().noneMatch(c -> c.method().equals("zrem")), "valid UTF-8 acks via zrem()");
    }

    // ------------------------------------------------------------------------------------- ack

    @Test
    void zsetAckIsAZremOfTheReservedMember() {
        RecordingRedis rec = new RecordingRedis().zrem(1L).zrem(0L).zrem(null);
        RedisQueueOps ops = zset(rec);
        Reservation r = new Reservation(BODY, "member", false);
        assertTrue(ops.ack(r));
        assertFalse(ops.ack(r));
        assertFalse(ops.ack(r));
        RecordingRedis.Call zrem = rec.methodCalls("zrem").get(0);
        assertEquals(List.of("queues:orders:reserved", "member"), zrem.args());
    }

    @Test
    void legacyAckIsGatedByTheDeadlineMember() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_ACK, 1L, 0L, null);
        RedisQueueOps ops = legacy(rec);
        Reservation r = new Reservation(BODY, "0123456789abcdef0123456789abcdef", false);
        assertTrue(ops.ack(r));
        assertFalse(ops.ack(r)); // stale: touched nothing
        assertFalse(ops.ack(r));
        RecordingRedis.Call ack = rec.scriptCalls(RedisLua.LEGACY_ACK).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines"}, ack.keys());
        assertEquals(List.of(r.legacyMember(), BODY), ack.values());
    }

    // --------------------------------------------------------------------------------- release

    @Test
    void zsetReleaseSchedulesTheReEncodedBodyWithAttemptsPlusOne() {
        RecordingRedis rec = new RecordingRedis();
        Reservation r = new Reservation(BODY, "reserved-member", false);

        zset(rec).releaseAt(r, 5, 1000.3);

        RecordingRedis.Call call = rec.scriptCalls(RedisLua.ZSET_RELEASE).get(0);
        assertArrayEquals(new String[] {"queues:orders:reserved", "queues:orders:delayed"}, call.keys());
        assertEquals("reserved-member", call.values().get(0));
        assertEquals("1005", call.values().get(1));
        assertEquals(1, EnvelopeCodec.decode(call.values().get(2)).attempts());
    }

    @Test
    void releaseUsesTheInjectedClock() {
        RecordingRedis rec = new RecordingRedis();
        zset(rec).release(new Reservation(BODY, "m", false), 2);
        assertEquals("1002", rec.scriptCalls(RedisLua.ZSET_RELEASE).get(0).values().get(1));
    }

    @Test
    void releaseRejectsBadInput() {
        RecordingRedis rec = new RecordingRedis();
        Reservation poison = new Reservation("not-json", "not-json", true);
        assertThrows(IllegalArgumentException.class, () -> zset(rec).releaseAt(
            new Reservation(BODY, "m", false), -1, 1000));
        assertThrows(IllegalStateException.class, () -> zset(rec).releaseAt(poison, 1, 1000));
        assertThrows(UnsupportedOperationException.class, () -> legacy(rec).releaseAt(
            new Reservation(BODY, "tok", false), 1, 1000));
        assertTrue(rec.calls.isEmpty());
    }

    @Test
    void legacyImmediateReleaseMovesBackToTheReadyListThroughTheGate() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_MOVE, 1L, 0L);
        RedisQueueOps ops = legacy(rec);
        Reservation r = new Reservation(BODY, "0123456789abcdef0123456789abcdef", false);

        ops.releaseAt(r, 0, 1000);
        ops.releaseAt(r, 0, 1000); // gate false: logged, nothing thrown

        RecordingRedis.Call call = rec.scriptCalls(RedisLua.LEGACY_MOVE).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines", "orders"}, call.keys());
        assertEquals(r.legacyMember(), call.values().get(0));
        assertEquals(BODY, call.values().get(1));
        assertEquals(1, EnvelopeCodec.decode(call.values().get(2)).attempts());
    }

    @Test
    void legacyRearmReEncodesWithAnotherAttemptUnderAFreshDeadlineThroughTheGate() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_REARM, 1L, 0L);
        RedisQueueOps ops = legacy(rec);
        String token = "0123456789abcdef0123456789abcdef";
        Reservation r = new Reservation(BODY, token, false);

        ops.rearmAt(r, null, 1000.4); // the retry_after lease: floor(now) + 90
        ops.rearmAt(r, null, 1000.4); // gate false: logged, nothing thrown

        RecordingRedis.Call call = rec.scriptCalls(RedisLua.LEGACY_REARM).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines"}, call.keys());
        assertEquals(r.legacyMember(), call.values().get(0));
        assertEquals(BODY, call.values().get(1));
        String newRaw = call.values().get(3);
        assertEquals(1, EnvelopeCodec.decode(newRaw).attempts());
        assertEquals(token + ":" + newRaw, call.values().get(2));
        assertEquals("1090", call.values().get(4));
    }

    @Test
    void legacyRearmUsesTheGivenDelayInsteadOfTheLease() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_REARM, 1L);
        Reservation r = new Reservation(BODY, "0123456789abcdef0123456789abcdef", false);

        legacy(rec).rearmAt(r, 2.5, 1000.4);
        legacy(rec).rearmAt(r, 0.0, 1000.4); // a zero delay is "not set": the lease

        List<RecordingRedis.Call> calls = rec.scriptCalls(RedisLua.LEGACY_REARM);
        assertEquals("1003", calls.get(0).values().get(4)); // floor(now) + ceil(2.5)
        assertEquals("1090", calls.get(1).values().get(4)); // floor(now) + retry_after
    }

    /**
     * Regression (broker-bindings §1.7): the handler-failure retry with no lease is not the explicit {@code release}.
     * It keeps counting even though it reaches the same gate, and it never calls {@code releaseAt}.
     */
    @Test
    void theNoLeaseRetryDoesNotGoThroughTheExplicitRelease() {
        Reservation r = new Reservation(BODY, "0123456789abcdef0123456789abcdef", false);
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_MOVE, 1L);
        RedisQueueOps spy = org.mockito.Mockito.spy(ops(rec, RedisLayout.LEGACY, null, -1, 1000.4));

        spy.rearmAt(r, null, 1000);

        org.mockito.Mockito.verify(spy, org.mockito.Mockito.never())
            .releaseAt(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyDouble(),
                org.mockito.ArgumentMatchers.anyDouble());
        org.mockito.Mockito.verify(spy, org.mockito.Mockito.never())
            .release(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyDouble());
        RecordingRedis.Call move = rec.scriptCalls(RedisLua.LEGACY_MOVE).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines", "orders"}, move.keys());
        assertEquals(r.legacyMember(), move.values().get(0));
        assertEquals(1, EnvelopeCodec.decode(move.values().get(2)).attempts()); // counted
    }

    @Test
    void legacyRearmWithNoLeaseAndNoPositiveDelayCountsAndReleasesAtOnce() {
        Reservation r = new Reservation(BODY, "0123456789abcdef0123456789abcdef", false);
        for (Long retryAfter : new Long[] {null, 0L}) {
            for (Double delay : new Double[] {null, 0.0}) {
                RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_MOVE, 1L);
                ops(rec, RedisLayout.LEGACY, retryAfter, -1, 1000.4).rearmAt(r, delay, 1000);
                assertTrue(rec.scriptCalls(RedisLua.LEGACY_REARM).isEmpty(), retryAfter + "/" + delay);
                RecordingRedis.Call move = rec.scriptCalls(RedisLua.LEGACY_MOVE).get(0);
                assertEquals(1, EnvelopeCodec.decode(move.values().get(2)).attempts(), retryAfter + "/" + delay);
            }
        }
        // a positive delay still re-arms even without a lease
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_REARM, 1L);
        ops(rec, RedisLayout.LEGACY, null, -1, 1000.4).rearmAt(r, 4.0, 1000);
        assertEquals("1004", rec.scriptCalls(RedisLua.LEGACY_REARM).get(0).values().get(4));
    }

    @Test
    void legacyRearmKeepsTheHeaderFrameAndLeavesAnUnrecoverableReservationAlone() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_REARM, 1L);
        String frame = RedisFrame.frame(BODY, java.util.Map.of("traceparent", "00-aa-bb-01"));
        Reservation framed = new Reservation(frame, "0123456789abcdef0123456789abcdef", false);

        legacy(rec).rearmAt(framed, null, 1000);

        RedisFrame.Unframed out = RedisFrame.unframe(rec.scriptCalls(RedisLua.LEGACY_REARM).get(0).values().get(3));
        assertEquals("00-aa-bb-01", out.headers().get("traceparent"));
        assertEquals(1, EnvelopeCodec.decode(out.body()).attempts());

        // recovery disabled and no delay: counted (attempts + 1) and released to the ready list at once, header kept;
        // an explicit delay still re-arms
        RecordingRedis off = new RecordingRedis().script(RedisLua.LEGACY_MOVE, 1L).script(RedisLua.LEGACY_REARM, 1L);
        RedisQueueOps noRecovery = ops(off, RedisLayout.LEGACY, null, -1, 1000.4);
        noRecovery.rearmAt(framed, null, 1000);
        assertTrue(off.scriptCalls(RedisLua.LEGACY_REARM).isEmpty());
        RecordingRedis.Call move = off.scriptCalls(RedisLua.LEGACY_MOVE).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines", "orders"}, move.keys());
        RedisFrame.Unframed released = RedisFrame.unframe(move.values().get(2));
        assertEquals("00-aa-bb-01", released.headers().get("traceparent"));
        assertEquals(1, EnvelopeCodec.decode(released.body()).attempts());
        noRecovery.rearmAt(framed, 5.0, 1000);
        assertEquals(1, off.scriptCalls(RedisLua.LEGACY_REARM).size());
    }

    @Test
    void rearmRejectsTheZsetLayoutAndANegativeDelay() {
        RecordingRedis rec = new RecordingRedis();
        Reservation r = new Reservation(BODY, "0123456789abcdef0123456789abcdef", false);
        assertThrows(IllegalStateException.class, () -> zset(rec).rearmAt(r, null, 1000));
        assertThrows(IllegalArgumentException.class, () -> legacy(rec).rearmAt(r, -1.0, 1000));
        assertTrue(rec.calls.isEmpty());
    }

    @Test
    void releaseBodyOnlyChangesAttemptsAndKeepsUnknownKeys() {
        String raw = "{\"job\":\"urn:babel:orders:created\",\"trace_id\":\"t\",\"data\":{\"order_id\":1},"
            + "\"meta\":{\"id\":\"f1e2d3c4-b5a6-4789-90ab-cdef01234567\",\"queue\":\"orders\",\"lang\":\"php\","
            + "\"schema_version\":1,\"created_at\":1749132727000},\"attempts\":0,\"n\":\"x\",\"e\":{},\"a\":[]}";
        String released = RedisQueueOps.releaseBody(raw);
        Envelope env = EnvelopeCodec.decode(released);
        assertEquals(1, env.attempts());
        assertTrue(released.contains("\"n\":\"x\""), released);
        assertTrue(released.contains("\"e\":{}"), released);
        assertTrue(released.contains("\"a\":[]"), released);
    }

    @Test
    void releaseBodyReturnsANonConformantBodyUnchanged() {
        assertEquals("not-json", RedisQueueOps.releaseBody("not-json"));
        assertEquals("{\"a\":1}", RedisQueueOps.releaseBody("{\"a\":1}"));
    }

    // ----------------------------------------------------------------------------- dead-letter

    @Test
    void zsetDeadLetterWritesTheRawBodyOnlyWhenItRemovedTheReservation() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_DEAD_LETTER, 1L, 0L, null);
        RedisQueueOps ops = zset(rec);
        Reservation r = new Reservation("raw", "member", false);
        assertTrue(ops.deadLetter(r));
        assertFalse(ops.deadLetter(r));
        assertFalse(ops.deadLetter(r));
        RecordingRedis.Call call = rec.scriptCalls(RedisLua.ZSET_DEAD_LETTER).get(0);
        assertArrayEquals(new String[] {"queues:orders:reserved", "queues:orders.dlq", "queues:orders.dlq:notify"}, call.keys());
        assertEquals(List.of("member", "raw"), call.values());
    }

    @Test
    void legacyDeadLetterMovesTheRawBodyToTheDlqThroughTheGate() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_MOVE, 1L, 0L);
        RedisQueueOps ops = legacy(rec);
        Reservation r = new Reservation("raw", "0123456789abcdef0123456789abcdef", false);
        assertTrue(ops.deadLetter(r));
        assertFalse(ops.deadLetter(r));
        RecordingRedis.Call call = rec.scriptCalls(RedisLua.LEGACY_MOVE).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines", "orders.dlq"},
            call.keys());
        assertEquals(List.of(r.legacyMember(), "raw", "raw"), call.values());
    }

    @Test
    void zsetDeadLetterWithACustomBodyRemovesTheReservedMemberAndWritesThatBody() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_DEAD_LETTER, 1L, 0L);
        RedisQueueOps ops = zset(rec);
        Reservation r = new Reservation("original", "member", false);
        assertTrue(ops.deadLetter(r, "annotated"));
        assertFalse(ops.deadLetter(r, "annotated"));
        RecordingRedis.Call call = rec.scriptCalls(RedisLua.ZSET_DEAD_LETTER).get(0);
        assertArrayEquals(new String[] {"queues:orders:reserved", "queues:orders.dlq", "queues:orders.dlq:notify"}, call.keys());
        assertEquals(List.of("member", "annotated"), call.values());
    }

    @Test
    void legacyDeadLetterWithACustomBodyRemovesTheOriginalFromProcessingAndWritesThatBody() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.LEGACY_MOVE, 1L, 0L);
        RedisQueueOps ops = legacy(rec);
        Reservation r = new Reservation("original", "0123456789abcdef0123456789abcdef", false);
        assertTrue(ops.deadLetter(r, "annotated"));
        assertFalse(ops.deadLetter(r, "annotated"));
        RecordingRedis.Call call = rec.scriptCalls(RedisLua.LEGACY_MOVE).get(0);
        assertArrayEquals(new String[] {"orders:processing", "orders:processing:deadlines", "orders.dlq"},
            call.keys());
        // The reservation is still identified by the stored body; only the DLQ payload differs.
        assertEquals(List.of(r.legacyMember(), "original", "annotated"), call.values());
    }

    // ------------------------------------------------------------------------------- publishing

    @Test
    void pushUsesTheLaravelScriptOnZsetAndRpushOnLegacy() {
        RecordingRedis rec = new RecordingRedis();
        zset(rec).push(BODY);
        RecordingRedis.Call push = rec.scriptCalls(RedisLua.ZSET_PUSH).get(0);
        assertArrayEquals(new String[] {"queues:orders", "queues:orders:notify"}, push.keys());
        assertEquals(List.of(BODY), push.values());

        RecordingRedis legacyRec = new RecordingRedis();
        legacy(legacyRec).push(BODY);
        assertEquals(List.of("orders", BODY), legacyRec.methodCalls("rpush").get(0).args());
    }

    @Test
    void pushDelayedAddsToTheDelayedSetWithoutANotifyToken() {
        RecordingRedis rec = new RecordingRedis();
        RedisQueueOps ops = zset(rec);
        ops.pushDelayedAt(BODY, 1.5, 1000.7);
        ops.pushDelayed(BODY, 10); // injected clock 1000.4
        List<RecordingRedis.Call> zadds = rec.methodCalls("zadd");
        assertEquals(List.of("queues:orders:delayed", 1002.0, BODY), zadds.get(0).args());
        assertEquals(List.of("queues:orders:delayed", 1010.0, BODY), zadds.get(1).args());
        assertTrue(rec.methodCalls("rpush").isEmpty(), "no notify token on a delayed publish");
        assertTrue(rec.scriptCalls(RedisLua.ZSET_PUSH).isEmpty());
    }

    @Test
    void pushDelayedRejectsTheLegacyLayoutAndNegativeDelays() {
        RecordingRedis rec = new RecordingRedis();
        assertThrows(IllegalStateException.class, () -> legacy(rec).pushDelayedAt(BODY, 1, 1000));
        assertThrows(IllegalArgumentException.class, () -> zset(rec).pushDelayedAt(BODY, -1, 1000));
        assertTrue(rec.calls.isEmpty());
    }

    // ---------------------------------------------------------------------------------- wait

    @Test
    void awaitNotifyBlocksOnTheNotifyListWithAFloor() {
        RecordingRedis rec = new RecordingRedis();
        RedisQueueOps ops = zset(rec);
        ops.awaitNotify(0.5);
        ops.awaitNotify(0);
        List<RecordingRedis.Call> blpops = rec.methodCalls("blpop");
        assertEquals(List.of(0.5, "queues:orders:notify"), blpops.get(0).args());
        assertEquals(List.of(0.01, "queues:orders:notify"), blpops.get(1).args());
    }

    // ------------------------------------------------------------------------------ LuaExecutor

    @Test
    void luaExecutorFallsBackToEvalOnNoScript() {
        RecordingRedis rec = new RecordingRedis().noScriptOnce().script(RedisLua.ZSET_PUSH, 1L);
        Long result = new LuaExecutor(rec.redis).run(RedisLua.ZSET_PUSH, ScriptOutputType.INTEGER,
            new String[] {"a", "b"}, "x");
        assertEquals(1L, result);
        assertEquals(1, rec.methodCalls("evalsha").size());
        RecordingRedis.Call eval = rec.methodCalls("eval").get(0);
        assertEquals(RedisLua.ZSET_PUSH, eval.script());
    }

    @Test
    void luaExecutorUsesTheSha1DigestFirst() {
        RecordingRedis rec = new RecordingRedis().script(RedisLua.ZSET_PUSH, 1L);
        new LuaExecutor(rec.redis).run(RedisLua.ZSET_PUSH, ScriptOutputType.INTEGER, new String[] {"a", "b"}, "x");
        assertEquals(RedisLua.sha1(RedisLua.ZSET_PUSH), rec.methodCalls("evalsha").get(0).script());
        assertEquals(40, RedisLua.sha1(RedisLua.ZSET_PUSH).length());
        assertTrue(rec.methodCalls("eval").isEmpty());
    }
}
