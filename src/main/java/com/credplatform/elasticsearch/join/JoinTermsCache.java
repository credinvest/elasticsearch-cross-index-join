package com.credplatform.elasticsearch.join;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;

import com.credplatform.elasticsearch.collector.Collected;

/**
 * Per-node cache of collected join-key sets, keyed by {@link JoinCacheKey}.
 *
 * <p>The key holds the index UUID, so rebuilding a join index and moving its alias yields a new
 * key. What the cache does NOT see is an in-place write to the same index; for that there is the
 * TTL ({@code index_join.cache.ttl}) and the explicit {@code DELETE /_index_join/cache}
 * operation, which whatever writes to the index should call afterwards.
 *
 * <p>Lives on every node: the coordinator populates it from a cluster collect, data nodes
 * populate it from the coordinator on first miss (see {@code JoinTermsResolver}), so a set is
 * transferred once per node per key instead of once per shard per query.
 *
 * <p>Bounded by bytes (Roaring size), evicting least-recently-used. Entries whose index UUIDs
 * disappear from cluster metadata are dropped eagerly by {@link #clusterChanged}.
 */
public final class JoinTermsCache implements ClusterStateListener {

    private static final Logger logger = LogManager.getLogger(JoinTermsCache.class);

    public static final class Entry {
        public final String key;
        public final String indexName;
        public final List<String> indexUuids;
        public final String joinField;
        public final String queryJson;
        public final Collected terms;
        public final long bytes;
        public final long createdAtMillis;
        public final long expiresAtMillis;
        public final String origin;
        volatile long lastAccessMillis;
        final AtomicLong hits = new AtomicLong();

        Entry(JoinCacheKey key, Collected terms, long bytes, long now, long ttlMillis, String origin) {
            this.key = key.key;
            this.indexName = key.indexName;
            this.indexUuids = key.indexUuids;
            this.joinField = key.joinField;
            this.queryJson = key.queryJson;
            this.terms = terms;
            this.bytes = bytes;
            this.createdAtMillis = now;
            this.expiresAtMillis = now + ttlMillis; // put() refuses ttl <= 0, so this never means "forever"
            this.lastAccessMillis = now;
            this.origin = origin;
        }

        public long hits() {
            return hits.get();
        }

        public long lastAccessMillis() {
            return lastAccessMillis;
        }
    }

    public static final class Stats {
        public final int entries;
        public final long bytes;
        public final long maxBytes;
        public final long hits;
        public final long misses;
        public final long evictions;
        public final long expirations;
        public final long invalidations;

        Stats(int entries, long bytes, long maxBytes, long hits, long misses, long evictions, long expirations,
                long invalidations) {
            this.entries = entries;
            this.bytes = bytes;
            this.maxBytes = maxBytes;
            this.hits = hits;
            this.misses = misses;
            this.evictions = evictions;
            this.expirations = expirations;
            this.invalidations = invalidations;
        }
    }

    private final JoinSettings settings;
    private final LongSupplier clock;

    private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<Collected>> inflight = new ConcurrentHashMap<>();
    private final AtomicLong totalBytes = new AtomicLong();

    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder evictions = new LongAdder();
    private final LongAdder expirations = new LongAdder();
    private final LongAdder invalidations = new LongAdder();

    public JoinTermsCache(JoinSettings settings, LongSupplier clock) {
        this.settings = settings;
        this.clock = clock;
    }

    /** The cached set for {@code key}, or {@code null}. Expired entries are dropped on read. */
    public Collected get(String key) {
        if (!settings.cacheEnabled()) {
            return null;
        }
        Entry e = entries.get(key);
        if (e == null) {
            misses.increment();
            return null;
        }
        long now = clock.getAsLong();
        if (now >= e.expiresAtMillis) {
            if (entries.remove(key, e)) {
                totalBytes.addAndGet(-e.bytes);
                expirations.increment();
            }
            misses.increment();
            return null;
        }
        e.lastAccessMillis = now;
        e.hits.incrementAndGet();
        hits.increment();
        return e.terms;
    }

    public Entry getEntry(String key) {
        return entries.get(key);
    }

    /**
     * Cache {@code terms} under {@code key}. A set larger than the whole budget is not cached
     * (and says so at debug), otherwise LRU entries are evicted until it fits.
     *
     * @param origin where the set came from ("collect", "coordinator", "inline", "recollect") —
     *               purely informational, surfaced by the cache listing.
     */
    public Entry put(JoinCacheKey key, Collected terms, String origin) {
        if (!settings.cacheEnabled() || terms == null) {
            return null;
        }
        long ttl = settings.cacheTtlMillis();
        if (ttl <= 0) {
            // An operator who lowers index_join.cache.ttl to bound staleness and reaches 0 wants
            // the freshest possible answer, not a set cached forever. 0 = nothing is stored.
            return null;
        }
        long bytes = Math.max(0L, terms.sizeInBytes());
        long max = settings.cacheMaxBytes();
        if (bytes > max) {
            logger.debug("join cache: not caching {} ({} bytes > budget {})", key, bytes, max);
            return null;
        }
        long now = clock.getAsLong();
        Entry entry = new Entry(key, terms, bytes, now, ttl, origin);
        Entry previous = entries.put(key.key, entry);
        long delta = bytes - (previous != null ? previous.bytes : 0L);
        totalBytes.addAndGet(delta);
        evictIfNeeded(max);
        return entry;
    }

    /**
     * De-duplicates concurrent loads of the same key on this node: the first caller runs
     * {@code loader}, the rest wait on its future. The future is removed once complete, so a
     * failed load does not poison later attempts.
     */
    public CompletableFuture<Collected> loadOnce(String key, Supplier<CompletableFuture<Collected>> loader) {
        return inflight.computeIfAbsent(key, k -> {
            CompletableFuture<Collected> f;
            try {
                f = loader.get();
            } catch (RuntimeException e) {
                f = CompletableFuture.failedFuture(e);
            }
            f.whenComplete((v, t) -> inflight.remove(k));
            return f;
        });
    }

    private synchronized void evictIfNeeded(long max) {
        if (totalBytes.get() <= max) {
            return;
        }
        List<Entry> byAge = new ArrayList<>(entries.values());
        byAge.sort(Comparator.comparingLong(Entry::lastAccessMillis));
        for (Entry e : byAge) {
            if (totalBytes.get() <= max) {
                break;
            }
            if (entries.remove(e.key, e)) {
                totalBytes.addAndGet(-e.bytes);
                evictions.increment();
            }
        }
    }

    public int invalidateAll() {
        int n = 0;
        for (Entry e : new ArrayList<>(entries.values())) {
            if (entries.remove(e.key, e)) {
                totalBytes.addAndGet(-e.bytes);
                n++;
            }
        }
        invalidations.add(n);
        return n;
    }

    /** Drop every entry collected from an index named, aliased as, or having the UUID {@code indexNameOrUuid}. */
    public int invalidateIndex(String indexNameOrUuid) {
        int n = 0;
        for (Entry e : new ArrayList<>(entries.values())) {
            boolean match = indexNameOrUuid.equals(e.indexName) || e.indexUuids.contains(indexNameOrUuid);
            if (match && entries.remove(e.key, e)) {
                totalBytes.addAndGet(-e.bytes);
                n++;
            }
        }
        invalidations.add(n);
        return n;
    }

    public int invalidateKey(String key) {
        Entry e = entries.remove(key);
        if (e != null) {
            totalBytes.addAndGet(-e.bytes);
            invalidations.increment();
            return 1;
        }
        return 0;
    }

    public List<Entry> entries() {
        List<Entry> list = new ArrayList<>(entries.values());
        list.sort(Comparator.comparingLong(Entry::lastAccessMillis).reversed());
        return list;
    }

    public Stats stats() {
        return new Stats(entries.size(), totalBytes.get(), settings.cacheMaxBytes(), hits.sum(), misses.sum(),
                evictions.sum(), expirations.sum(), invalidations.sum());
    }

    /** Drops entries whose concrete indices no longer exist (deleted or replaced). */
    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        if (!event.metadataChanged() || entries.isEmpty()) {
            return;
        }
        Metadata metadata = event.state().metadata();
        Set<String> liveUuids = new HashSet<>();
        for (Map.Entry<String, IndexMetadata> im : metadata.indices().entrySet()) {
            liveUuids.add(im.getValue().getIndexUUID());
        }
        for (Entry e : new ArrayList<>(entries.values())) {
            boolean alive = true;
            for (String uuid : e.indexUuids) {
                if (uuid.startsWith("?") || !liveUuids.contains(uuid)) {
                    alive = false;
                    break;
                }
            }
            if (!alive && entries.remove(e.key, e)) {
                totalBytes.addAndGet(-e.bytes);
                invalidations.increment();
                logger.debug("join cache: dropped {} — its index is gone from cluster metadata", e.key);
            }
        }
    }
}
