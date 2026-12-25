package com.credplatform.elasticsearch.join;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.collector.Collected;

public class JoinTermsCacheTests extends ESTestCase {

    private static Collected set(int... ids) {
        RoaringBitmap b = new RoaringBitmap();
        for (int i : ids) {
            b.add(i);
        }
        return Collected.from(b);
    }

    private static JoinCacheKey key(String name, String uuid, String field, String query) {
        return JoinCacheKey.of(name + "|" + uuid + "|" + field + "|" + query, name, List.of(uuid), field, query);
    }

    public void testPutGetAndInvalidate() {
        AtomicLong clock = new AtomicLong(1_000);
        JoinTermsCache cache = new JoinTermsCache(JoinSettings.defaults(), clock::get);

        JoinCacheKey k = key("companies", "uuid-1", "id", "{}");
        assertNull(cache.get(k.key));
        assertNotNull(cache.put(k, set(1, 2, 3), "collect"));
        assertEquals(3, cache.get(k.key).size());
        assertEquals(1, cache.stats().hits);
        assertEquals(1, cache.stats().misses);

        assertEquals(1, cache.invalidateIndex("uuid-1"));
        assertNull(cache.get(k.key));

        cache.put(k, set(1), "collect");
        assertEquals(1, cache.invalidateIndex("companies"));
        cache.put(k, set(1), "collect");
        assertEquals(1, cache.invalidateKey(k.key));
        cache.put(k, set(1), "collect");
        assertEquals(1, cache.invalidateAll());
        assertEquals(0, cache.entries().size());
    }

    public void testTtlExpiry() {
        AtomicLong clock = new AtomicLong(0);
        Settings settings = Settings.builder().put("index_join.cache.ttl", "10s").build();
        JoinTermsCache cache = new JoinTermsCache(new JoinSettings(settings, null), clock::get);
        JoinCacheKey k = key("c", "u", "id", "{}");
        cache.put(k, set(1), "collect");
        clock.set(9_999);
        assertNotNull(cache.get(k.key));
        clock.set(10_000);
        assertNull(cache.get(k.key));
        assertEquals(1, cache.stats().expirations);
    }

    public void testZeroTtlMeansDoNotCacheNotForever() {
        Settings settings = Settings.builder().put("index_join.cache.ttl", "0s").build();
        JoinTermsCache cache = new JoinTermsCache(new JoinSettings(settings, null), () -> 0L);
        JoinCacheKey k = key("c", "u", "id", "{}");
        assertNull("ttl=0 must store nothing", cache.put(k, set(1), "collect"));
        assertNull(cache.get(k.key));
        assertEquals(0, cache.entries().size());
    }

    public void testByteBudgetEvictsLeastRecentlyUsed() {
        AtomicLong clock = new AtomicLong(0);
        // three dense-ish sets of ~equal size; budget for two
        Collected a = set(range(0, 5000));
        long one = a.sizeInBytes();
        Settings settings = Settings.builder().put("index_join.cache.max_size", (one * 2 + one / 2) + "b").build();
        JoinTermsCache cache = new JoinTermsCache(new JoinSettings(settings, null), clock::get);

        cache.put(key("i", "u", "id", "a"), a, "collect");
        clock.incrementAndGet();
        cache.put(key("i", "u", "id", "b"), set(range(10000, 15000)), "collect");
        clock.incrementAndGet();
        assertNotNull(cache.get(key("i", "u", "id", "a").key)); // touch a, so b is the LRU
        clock.incrementAndGet();
        cache.put(key("i", "u", "id", "c"), set(range(20000, 25000)), "collect");

        assertNotNull(cache.getEntry(key("i", "u", "id", "a").key));
        assertNull(cache.getEntry(key("i", "u", "id", "b").key));
        assertNotNull(cache.getEntry(key("i", "u", "id", "c").key));
        assertEquals(1, cache.stats().evictions);
    }

    public void testOversizedSetIsNotCached() {
        Settings settings = Settings.builder().put("index_join.cache.max_size", "16b").build();
        JoinTermsCache cache = new JoinTermsCache(new JoinSettings(settings, null), () -> 0L);
        assertNull(cache.put(key("i", "u", "id", "q"), set(range(0, 100_000)), "collect"));
        assertEquals(0, cache.entries().size());
    }

    public void testLoadOnceDeduplicatesConcurrentLoaders() throws Exception {
        JoinTermsCache cache = new JoinTermsCache(JoinSettings.defaults(), () -> 0L);
        AtomicInteger loads = new AtomicInteger();
        CompletableFuture<Collected> pending = new CompletableFuture<>();
        CompletableFuture<Collected> f1 = cache.loadOnce("k", () -> {
            loads.incrementAndGet();
            return pending;
        });
        CompletableFuture<Collected> f2 = cache.loadOnce("k", () -> {
            loads.incrementAndGet();
            return new CompletableFuture<>();
        });
        assertSame(f1, f2);
        assertEquals(1, loads.get());
        pending.complete(set(1));
        assertEquals(1, f2.get().size());
        // completed loads are forgotten, a later miss loads again
        cache.loadOnce("k", () -> {
            loads.incrementAndGet();
            return CompletableFuture.completedFuture(set(2));
        }).get();
        assertEquals(2, loads.get());
    }

    public void testDisabledCacheNeverStores() {
        Settings settings = Settings.builder().put("index_join.cache.enabled", false).build();
        JoinTermsCache cache = new JoinTermsCache(new JoinSettings(settings, null), () -> 0L);
        assertNull(cache.put(key("i", "u", "id", "q"), set(1), "collect"));
        assertNull(cache.get(key("i", "u", "id", "q").key));
    }

    /**
     * The action is named indices:data/read/…, so security requires the request to resolve
     * indices. A plain ActionRequest there is rejected for every user.
     */
    public void testFetchRequestNamesTheJoinIndexForAuthorisation() throws java.io.IOException {
        com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsRequest req =
                new com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsRequest(
                        "abc123", "companies");
        assertTrue(req instanceof org.elasticsearch.action.IndicesRequest);
        assertArrayEquals(new String[] { "companies" }, req.indices());
        assertNotNull(req.indicesOptions());

        org.elasticsearch.common.io.stream.BytesStreamOutput out =
                new org.elasticsearch.common.io.stream.BytesStreamOutput();
        req.writeTo(out);
        var read = new com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsRequest(
                org.elasticsearch.common.io.stream.StreamInput.wrap(
                        org.elasticsearch.common.bytes.BytesReference.toBytes(out.bytes())));
        assertEquals("abc123", read.getCacheKey());
        assertArrayEquals(new String[] { "companies" }, read.indices());
    }

    private static int[] range(int from, int to) {
        int[] r = new int[to - from];
        for (int i = 0; i < r.length; i++) {
            r[i] = from + i;
        }
        return r;
    }
}
