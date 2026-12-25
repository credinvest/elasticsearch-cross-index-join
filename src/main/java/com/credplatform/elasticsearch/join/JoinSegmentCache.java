package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.util.BitDocIdSet;
import org.apache.lucene.util.FixedBitSet;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Per-node cache of a join's MATCHING DOCS, per segment.
 *
 * <p>Distinct from {@link JoinTermsCache}, which caches the collected id SET. This caches what
 * that set matches in a given segment, so the second execution of the same join on the same
 * segment is a bitset walk instead of a doc-values probe per candidate. Pagination is the case
 * that pays: page 2 of a join re-runs the identical query over every segment.
 *
 * <p>Lucene's own {@code LRUQueryCache} eventually does this, but only after its usage-tracking
 * policy has seen the query ~5 times on the node, so the first pages of every distinct filter
 * pay full price. This cache is populated on FIRST use instead.
 *
 * <h2>Why it cannot serve a stale result</h2>
 * A Lucene segment is immutable, and the key carries the join set's content hash, so an entry
 * can only ever be hit by the same set against the same segment. An index that is written
 * often does not get WRONG answers from this cache — it gets CHURN: entries for segments that
 * are merged away shortly after, and for sets whose content hash keeps changing. That is the
 * case {@code "segment_cache": false} (or {@code "cache": false}) on the query exists for.
 *
 * <h2>When an entry is populated</h2>
 * Only when this query LEADS its conjunction ({@code leadCost >= cost()}), because populating
 * means materialising every matching doc in the segment. As a confirmer behind a cheaper
 * clause that already narrows the documents a lot, that
 * would be strictly more work than the query it is meant to accelerate.
 */
public final class JoinSegmentCache {

    private static final Logger logger = LogManager.getLogger(JoinSegmentCache.class);

    /** Identity of a cached set: one segment, one join field, one direction, one id set. */
    public static final class Key {
        final IndexReader.CacheKey coreKey;
        final String field;
        final boolean include;
        final long contentHash;
        final int termsSize;

        Key(IndexReader.CacheKey coreKey, String field, boolean include, long contentHash, int termsSize) {
            this.coreKey = coreKey;
            this.field = field;
            this.include = include;
            this.contentHash = contentHash;
            this.termsSize = termsSize;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Key)) {
                return false;
            }
            Key k = (Key) o;
            // coreKey by IDENTITY on purpose: it is Lucene's own per-segment cache key object.
            return coreKey == k.coreKey && include == k.include && contentHash == k.contentHash
                    && termsSize == k.termsSize && field.equals(k.field);
        }

        @Override
        public int hashCode() {
            return Objects.hash(System.identityHashCode(coreKey), field, include, contentHash, termsSize);
        }
    }

    public static final class Stats {
        public final int entries;
        public final long bytes;
        public final long maxBytes;
        public final long hits;
        public final long misses;
        public final long evictions;
        public final long segmentsDropped;
        public final long skippedNotLeading;

        Stats(int entries, long bytes, long maxBytes, long hits, long misses, long evictions, long segmentsDropped,
                long skippedNotLeading) {
            this.entries = entries;
            this.bytes = bytes;
            this.maxBytes = maxBytes;
            this.hits = hits;
            this.misses = misses;
            this.evictions = evictions;
            this.segmentsDropped = segmentsDropped;
            this.skippedNotLeading = skippedNotLeading;
        }
    }

    private static final class Entry {
        final BitDocIdSet docs;
        final long bytes;

        Entry(BitDocIdSet docs, long bytes) {
            this.docs = docs;
            this.bytes = bytes;
        }
    }

    private final JoinSettings settings;
    private final Map<Key, Entry> cache = new LinkedHashMap<>(16, 0.75f, true); // accessOrder = LRU
    private long bytes;
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder evictions = new LongAdder();
    private final LongAdder segmentsDropped = new LongAdder();
    private final LongAdder skippedNotLeading = new LongAdder();

    public JoinSegmentCache(JoinSettings settings) {
        this.settings = settings;
    }

    /** Records a decision not to populate because the query was a confirmer, for the stats API. */
    public void recordNotLeading() {
        skippedNotLeading.increment();
    }

    /**
     * The cached iterator for this (segment, set), computing and storing it on a miss.
     * Returns {@code null} when caching is off, the segment is too small to be worth it, or the
     * segment has no stable cache key — the caller then falls back to the normal two-phase scorer.
     *
     * @param twoPhase a FRESH two-phase iterator over this segment; consumed on a miss.
     */
    public DocIdSetIterator getOrCompute(LeafReaderContext context, String field, boolean include, long contentHash,
            int termsSize, TwoPhaseIterator twoPhase) throws IOException {
        if (!settings.segmentCacheEnabled()) {
            return null;
        }
        int maxDoc = context.reader().maxDoc();
        if (maxDoc < settings.segmentCacheMinDocCount()) {
            return null;
        }
        IndexReader.CacheHelper coreHelper = context.reader().getCoreCacheHelper();
        if (coreHelper == null) {
            return null; // a reader that cannot promise segment identity must not be cached against
        }
        Key key = new Key(coreHelper.getKey(), field, include, contentHash, termsSize);

        synchronized (this) {
            Entry hit = cache.get(key);
            if (hit != null) {
                hits.increment();
                return iterator(hit.docs);
            }
        }
        misses.increment();

        // Built OUTSIDE the lock: this walks the whole segment and must not block other shards.
        FixedBitSet bits = new FixedBitSet(maxDoc);
        DocIdSetIterator approximation = twoPhase.approximation();
        for (int doc = approximation.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = approximation.nextDoc()) {
            if (twoPhase.matches()) {
                bits.set(doc);
            }
        }
        long entryBytes = bits.ramBytesUsed();
        BitDocIdSet docs = new BitDocIdSet(bits);

        synchronized (this) {
            if (cache.containsKey(key)) {
                return iterator(cache.get(key).docs); // another thread won the race
            }
            if (entryBytes > settings.segmentCacheMaxBytes()) {
                return iterator(docs); // too big to keep, but the caller still gets the answer
            }
            cache.put(key, new Entry(docs, entryBytes));
            bytes += entryBytes;
            evictToFit();
        }
        // Drop every entry for this segment when Lucene drops the segment, so a merged-away
        // segment cannot pin its bitsets for the life of the node.
        coreHelper.addClosedListener(this::onSegmentClosed);
        return iterator(docs);
    }

    private static DocIdSetIterator iterator(BitDocIdSet docs) throws IOException {
        DocIdSetIterator it = docs.iterator();
        return it == null ? DocIdSetIterator.empty() : it;
    }

    private void evictToFit() {
        assert Thread.holdsLock(this);
        long max = settings.segmentCacheMaxBytes();
        Iterator<Map.Entry<Key, Entry>> it = cache.entrySet().iterator();
        while (bytes > max && it.hasNext()) {
            Map.Entry<Key, Entry> eldest = it.next();
            it.remove();
            bytes -= eldest.getValue().bytes;
            evictions.increment();
        }
    }

    private void onSegmentClosed(IndexReader.CacheKey coreKey) {
        List<Key> dead = new ArrayList<>();
        synchronized (this) {
            for (Map.Entry<Key, Entry> e : cache.entrySet()) {
                if (e.getKey().coreKey == coreKey) {
                    dead.add(e.getKey());
                }
            }
            for (Key k : dead) {
                Entry removed = cache.remove(k);
                if (removed != null) {
                    bytes -= removed.bytes;
                }
            }
        }
        if (!dead.isEmpty()) {
            segmentsDropped.increment();
            logger.trace("join segment cache: dropped {} entries for a closed segment", dead.size());
        }
    }

    /** Drops everything. Called by {@code DELETE /_index_join/cache}. */
    public int clear() {
        synchronized (this) {
            int n = cache.size();
            cache.clear();
            bytes = 0;
            return n;
        }
    }

    public Stats stats() {
        synchronized (this) {
            return new Stats(cache.size(), bytes, settings.segmentCacheMaxBytes(), hits.sum(), misses.sum(),
                    evictions.sum(), segmentsDropped.sum(), skippedNotLeading.sum());
        }
    }
}
