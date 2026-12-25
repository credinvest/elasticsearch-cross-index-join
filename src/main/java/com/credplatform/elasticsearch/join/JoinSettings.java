package com.credplatform.elasticsearch.join;

import java.util.List;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;

/**
 * Cluster settings for cross-index joins. All dynamic; all node-scoped.
 *
 * <pre>
 * index_join.cache.enabled           true      cache collected join-key sets per node
 * index_join.cache.max_size          256mb     per-node heap budget for the cache
 * index_join.cache.ttl               6h        max age of a cached set. Set low (or invalidate
 *                                             via DELETE /_index_join/cache) when a join
 *                                             index is written to in place.
 *                                             0 disables caching (nothing is stored); it never
 *                                             means "forever".
 * index_join.inline_max_size         256kb     sets at or below this travel inline in the search
 *                                             ext; larger ones travel as a cache key and are
 *                                             pulled once per node from the coordinator.
 * index_join.pull_on_miss            true      pull a missing set from the coordinator; when off,
 *                                             every set is inlined
 * index_join.pull_timeout            30s
 * index_join.collect_timeout         60s       how long a shard waits for a collect
 * index_join.points_lead_max_terms   10000     above this cardinality the native join query does
 *                                             not build a points-index lead and relies on the
 *                                             bitmap doc-values confirmation only. MEASURED, see
 *                                             the constant below -- the lead is a large LOSS above
 *                                             it, not merely a smaller win.
 * index_join.rewrite_script_filters  true      rewrite join_filter scripts to the native index_join
 *                                             query at the coordinator
 * index_join.max_items_limit         100000000 default max_items_limit for collects
 * </pre>
 */
public final class JoinSettings {

    public static final Setting<Boolean> CACHE_ENABLED = Setting.boolSetting("index_join.cache.enabled", true,
            Property.NodeScope, Property.Dynamic);
    public static final Setting<ByteSizeValue> CACHE_MAX_SIZE = Setting.byteSizeSetting("index_join.cache.max_size",
            ByteSizeValue.ofMb(256), Property.NodeScope, Property.Dynamic);
    public static final Setting<TimeValue> CACHE_TTL = Setting.timeSetting("index_join.cache.ttl",
            TimeValue.timeValueHours(6), TimeValue.timeValueSeconds(0), Property.NodeScope, Property.Dynamic);
    public static final Setting<ByteSizeValue> INLINE_MAX_SIZE = Setting.byteSizeSetting("index_join.inline_max_size",
            ByteSizeValue.ofKb(256), Property.NodeScope, Property.Dynamic);
    public static final Setting<Boolean> PULL_ON_MISS = Setting.boolSetting("index_join.pull_on_miss", true,
            Property.NodeScope, Property.Dynamic);
    public static final Setting<TimeValue> PULL_TIMEOUT = Setting.timeSetting("index_join.pull_timeout",
            TimeValue.timeValueSeconds(30), TimeValue.timeValueSeconds(1), Property.NodeScope, Property.Dynamic);
    public static final Setting<TimeValue> COLLECT_TIMEOUT = Setting.timeSetting("index_join.collect_timeout",
            TimeValue.timeValueSeconds(60), TimeValue.timeValueSeconds(1), Property.NodeScope, Property.Dynamic);
    /**
     * Cardinality above which {@code index_join} stops building a points-index lead.
     *
     * <p>Measured on a large index with dozens of shards, warm, {@code request_cache=false}:
     *
     * <pre>
     *    ids in the set   effect of the lead
     *               600   2.6x faster
     *             8,000   1.1x faster
     *            15,000   1.2x slower
     *            66,000   1.5x slower
     *         1,000,000   7.4x slower
     * </pre>
     *
     * The crossover is ~10k, and past it the lead degrades fast: {@code LongPoint.newSetQuery}
     * sorts the whole id array and builds a BKD merge-join PER SHARD, and that cost is paid up
     * front, before {@code IndexOrDocValuesQuery} gets to choose the cheaper side.
     */
    public static final Setting<Integer> POINTS_LEAD_MAX_TERMS = Setting.intSetting("index_join.points_lead_max_terms",
            10_000, 0, Property.NodeScope, Property.Dynamic);
    public static final Setting<Boolean> REWRITE_SCRIPT_FILTERS = Setting.boolSetting(
            "index_join.rewrite_script_filters", true, Property.NodeScope, Property.Dynamic);
    public static final Setting<Integer> MAX_ITEMS_LIMIT = Setting.intSetting("index_join.max_items_limit",
            100_000_000, 1, Property.NodeScope, Property.Dynamic);

    /**
     * Per-segment cache of a join's matching docs. Separate from the collected-terms
     * cache above: this one holds what a set MATCHES in a segment, populated on first use so page
     * 2 of a join does not repeat the confirm loop. See {@link JoinSegmentCache}.
     */
    public static final Setting<Boolean> SEGMENT_CACHE_ENABLED = Setting.boolSetting(
            "index_join.segment_cache.enabled", true, Property.NodeScope, Property.Dynamic);
    /**
     * Heap ceiling for the above, per node. An entry is one bitset over one segment: maxDoc/8
     * bytes, so a shard of 100M docs (nested ones included) is ~12 MB per distinct
     * join set. Raise it only with heap to spare,
     * since this is plain heap and not accounted to any circuit breaker.
     */
    public static final Setting<ByteSizeValue> SEGMENT_CACHE_MAX_SIZE = Setting.byteSizeSetting(
            "index_join.segment_cache.max_size", ByteSizeValue.ofMb(128), Property.NodeScope, Property.Dynamic);
    /**
     * Segments smaller than this are not cached — the walk is cheap and the entry would mostly be
     * churn. Mirrors the floor Lucene's own caching policy applies for the same reason.
     */
    public static final Setting<Integer> SEGMENT_CACHE_MIN_DOC_COUNT = Setting.intSetting(
            "index_join.segment_cache.min_doc_count", 10_000, 0, Property.NodeScope, Property.Dynamic);

    public static List<Setting<?>> all() {
        return List.of(CACHE_ENABLED, CACHE_MAX_SIZE, CACHE_TTL, INLINE_MAX_SIZE, PULL_ON_MISS, PULL_TIMEOUT,
                COLLECT_TIMEOUT, POINTS_LEAD_MAX_TERMS, REWRITE_SCRIPT_FILTERS, MAX_ITEMS_LIMIT,
                SEGMENT_CACHE_ENABLED, SEGMENT_CACHE_MAX_SIZE, SEGMENT_CACHE_MIN_DOC_COUNT);
    }

    private volatile boolean cacheEnabled;
    private volatile long cacheMaxBytes;
    private volatile long cacheTtlMillis;
    private volatile long inlineMaxBytes;
    private volatile boolean pullOnMiss;
    private volatile TimeValue pullTimeout;
    private volatile TimeValue collectTimeout;
    private volatile int pointsLeadMaxTerms;
    private volatile boolean rewriteScriptFilters;
    private volatile int maxItemsLimit;
    private volatile boolean segmentCacheEnabled;
    private volatile long segmentCacheMaxBytes;
    private volatile int segmentCacheMinDocCount;

    public JoinSettings(Settings settings, ClusterSettings clusterSettings) {
        this.cacheEnabled = CACHE_ENABLED.get(settings);
        this.cacheMaxBytes = CACHE_MAX_SIZE.get(settings).getBytes();
        this.cacheTtlMillis = CACHE_TTL.get(settings).millis();
        this.inlineMaxBytes = INLINE_MAX_SIZE.get(settings).getBytes();
        this.pullOnMiss = PULL_ON_MISS.get(settings);
        this.pullTimeout = PULL_TIMEOUT.get(settings);
        this.collectTimeout = COLLECT_TIMEOUT.get(settings);
        this.pointsLeadMaxTerms = POINTS_LEAD_MAX_TERMS.get(settings);
        this.rewriteScriptFilters = REWRITE_SCRIPT_FILTERS.get(settings);
        this.maxItemsLimit = MAX_ITEMS_LIMIT.get(settings);
        this.segmentCacheEnabled = SEGMENT_CACHE_ENABLED.get(settings);
        this.segmentCacheMaxBytes = SEGMENT_CACHE_MAX_SIZE.get(settings).getBytes();
        this.segmentCacheMinDocCount = SEGMENT_CACHE_MIN_DOC_COUNT.get(settings);

        if (clusterSettings != null) {
            clusterSettings.addSettingsUpdateConsumer(CACHE_ENABLED, v -> this.cacheEnabled = v);
            clusterSettings.addSettingsUpdateConsumer(CACHE_MAX_SIZE, v -> this.cacheMaxBytes = v.getBytes());
            clusterSettings.addSettingsUpdateConsumer(CACHE_TTL, v -> this.cacheTtlMillis = v.millis());
            clusterSettings.addSettingsUpdateConsumer(INLINE_MAX_SIZE, v -> this.inlineMaxBytes = v.getBytes());
            clusterSettings.addSettingsUpdateConsumer(PULL_ON_MISS, v -> this.pullOnMiss = v);
            clusterSettings.addSettingsUpdateConsumer(PULL_TIMEOUT, v -> this.pullTimeout = v);
            clusterSettings.addSettingsUpdateConsumer(COLLECT_TIMEOUT, v -> this.collectTimeout = v);
            clusterSettings.addSettingsUpdateConsumer(POINTS_LEAD_MAX_TERMS, v -> this.pointsLeadMaxTerms = v);
            clusterSettings.addSettingsUpdateConsumer(REWRITE_SCRIPT_FILTERS, v -> this.rewriteScriptFilters = v);
            clusterSettings.addSettingsUpdateConsumer(MAX_ITEMS_LIMIT, v -> this.maxItemsLimit = v);
            clusterSettings.addSettingsUpdateConsumer(SEGMENT_CACHE_ENABLED, v -> this.segmentCacheEnabled = v);
            clusterSettings.addSettingsUpdateConsumer(SEGMENT_CACHE_MAX_SIZE,
                    v -> this.segmentCacheMaxBytes = v.getBytes());
            clusterSettings.addSettingsUpdateConsumer(SEGMENT_CACHE_MIN_DOC_COUNT,
                    v -> this.segmentCacheMinDocCount = v);
        }
    }

    /** Defaults only — for code paths that run before components exist (tests, tooling). */
    public static JoinSettings defaults() {
        return new JoinSettings(Settings.EMPTY, null);
    }

    public boolean cacheEnabled() {
        return cacheEnabled;
    }

    public boolean segmentCacheEnabled() {
        return segmentCacheEnabled;
    }

    public long segmentCacheMaxBytes() {
        return segmentCacheMaxBytes;
    }

    public int segmentCacheMinDocCount() {
        return segmentCacheMinDocCount;
    }

    public long cacheMaxBytes() {
        return cacheMaxBytes;
    }

    public long cacheTtlMillis() {
        return cacheTtlMillis;
    }

    public long inlineMaxBytes() {
        return inlineMaxBytes;
    }

    public boolean pullOnMiss() {
        return pullOnMiss;
    }

    public TimeValue pullTimeout() {
        return pullTimeout;
    }

    public TimeValue collectTimeout() {
        return collectTimeout;
    }

    public int pointsLeadMaxTerms() {
        return pointsLeadMaxTerms;
    }

    public boolean rewriteScriptFilters() {
        return rewriteScriptFilters;
    }

    public int maxItemsLimit() {
        return maxItemsLimit;
    }
}
