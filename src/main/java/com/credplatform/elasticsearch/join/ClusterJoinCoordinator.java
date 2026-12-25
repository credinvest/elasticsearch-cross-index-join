package com.credplatform.elasticsearch.join;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.script.Script;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.QueryExecutionContext;
import com.credplatform.elasticsearch.QueryInfoExtBuilder;
import com.credplatform.elasticsearch.QueryInfoExtBuilder.SortPage;
import com.credplatform.elasticsearch.QueryInfoExtBuilder.TermsRef;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsAction;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsRequest;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsResponse;
import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.Collected;
import com.credplatform.elasticsearch.collector.SortedTerm;
import com.credplatform.elasticsearch.util.QueryUtil;

/**
 * The coordinator-side work of a join-aware search whose join index is NOT shard-aligned with
 * the primary ({@code cluster_collect: true}), run before the search fans out.
 *
 * <h3>Filters</h3>
 * For each cluster-collected join filter: look the set up in this node's cache by
 * {@link JoinCacheKey}; on a miss, collect it across the join index's shards and cache it.
 * Then hand every shard a {@link TermsRef}: inline Roaring bytes when small, otherwise just the
 * key — data nodes pull it from here once per node ({@link JoinTermsResolver}).
 *
 * <h3>Sort</h3>
 * The shard-aligned sort path lets each primary shard restrict the join index's sort to the
 * join keys its own documents carry, on the same-numbered join shard. Without alignment that
 * shard is the wrong one (or missing). So the coordinator does the equivalent once, globally:
 * <ol>
 * <li>collect the primary's join keys cluster-wide — the search query itself, run on the
 * primary index's shards, with the filter sets from above preset so nothing collects twice —
 * also yielding each primary shard's matched-document count;</li>
 * <li>collect the join index cluster-wide, filtered to those keys (an inline-bitmap
 * {@code index_join} clause), sorted as requested, top {@code sort_max_items}; the broadcast
 * action merges the per-shard pages with the plugin's own order-preserving encoding;</li>
 * <li>ship the page to every primary shard in the ext, and when it is full — as the aligned
 * path does — prune the primary to the page's keys so the sort scripts see only those
 * documents. The per-shard counts from step 1 then restore total hits.</li>
 * </ol>
 * The page is bounded by {@code sort_max_items_limit} (default 10,000), so what travels here is
 * small; the two extra round trips are the price of not owning shard placement.
 */
public final class ClusterJoinCoordinator {

    private static final Logger logger = LogManager.getLogger(ClusterJoinCoordinator.class);

    private final CrossIndexJoinPluginComponents components;
    private final QueryExecutionContext queryExecutionContext;
    private final SearchRequest searchRequest;
    private final QueryInfoExtBuilder ext;

    private final List<JoinClause> clusterFilters;
    private final ScriptSortBuilder clusterSort;

    /** Filter sets collected (or found cached) here, by alias — preset into the primary collect. */
    private final Map<String, Collected> collectedFilters = new ConcurrentHashMap<>();

    public ClusterJoinCoordinator(CrossIndexJoinPluginComponents components,
            QueryExecutionContext queryExecutionContext, SearchRequest searchRequest, QueryInfoExtBuilder ext) {
        this.components = components;
        this.queryExecutionContext = queryExecutionContext;
        this.searchRequest = searchRequest;
        this.ext = ext;
        this.clusterFilters = new ArrayList<>();
        for (JoinClause clause : queryExecutionContext.getJoinFilters()) {
            if (clause.isClusterCollect() && !clause.hasInlineTerms()) {
                clusterFilters.add(clause);
            }
        }
        this.clusterSort = queryExecutionContext.getClusterJoinSort();
    }

    public boolean hasWork() {
        return !clusterFilters.isEmpty() || clusterSort != null;
    }

    public CompletableFuture<Void> run() {
        return collectFilterTerms().thenCompose(v -> collectSort());
    }

    // ------------------------------------------------------------------ filters

    CompletableFuture<Void> collectFilterTerms() {
        if (clusterFilters.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>(clusterFilters.size());
        for (JoinClause clause : clusterFilters) {
            futures.add(collectOne(clause));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }

    private CompletableFuture<Void> collectOne(JoinClause clause) {
        final String alias = clause.alias();
        final JoinTermsCache cache = components.joinTermsCache;
        final Metadata metadata = components.clusterService.state().metadata();

        QueryBuilder joinQuery = QueryUtil.parseJoinQuery(clause.params);
        final JoinCacheKey key = JoinCacheKey.compute(metadata, clause.indexName(), clause.joinField(), joinQuery,
                clause.requireFieldExists());

        Collected cached = clause.useCache() ? cache.get(key.key) : null;
        if (cached != null) {
            if (logger.isDebugEnabled()) {
                logger.debug("UUID {}: join terms for alias {} served from cache ({} ids, {} bytes, key {})",
                        queryExecutionContext.getUuid(), alias, cached.size(), cached.sizeInBytes(), key.key);
            }
            publish(alias, key, cached, clause.useCache());
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<Void> done = new CompletableFuture<>();
        final long start = System.currentTimeMillis();
        components.client.execute(CollectFieldTermsAction.INSTANCE, new CollectFieldTermsRequest(clause.params),
                ActionListener.wrap(response -> {
                    ElasticsearchException incomplete = response.incompleteReason("index_join [" + alias + "]");
                    if (incomplete != null) {
                        logger.warn("UUID {}: {}", queryExecutionContext.getUuid(), incomplete.getMessage());
                        done.completeExceptionally(incomplete);
                        return;
                    }
                    Collected terms = response.getCollected();
                    boolean cachedNow = clause.useCache() && cache.put(key, terms, "collect") != null;
                    if (logger.isDebugEnabled()) {
                        logger.debug("UUID {}: collected join terms for alias {} on {}: {} ids, {} bytes, {} shards, {} ms, cached={}",
                                queryExecutionContext.getUuid(), alias, response.getIndexName(), terms.size(),
                                terms.sizeInBytes(), response.getTotalShards(), System.currentTimeMillis() - start,
                                cachedNow);
                    }
                    publish(alias, key, terms, cachedNow);
                    done.complete(null);
                }, e -> {
                    logger.error("UUID " + queryExecutionContext.getUuid() + ": collecting join terms for alias "
                            + alias + " failed", e);
                    done.completeExceptionally(e);
                }));
        return done;
    }

    /**
     * Decide how the set reaches the shards. It travels inline when it is small, when this node
     * will not be able to serve it (not cached here), or when pulling is switched off.
     */
    private void publish(String alias, JoinCacheKey key, Collected terms, boolean cachedHere) {
        collectedFilters.put(alias, terms);
        JoinSettings settings = components.joinSettings;
        long bytes = terms.sizeInBytes();
        boolean inline = bytes <= settings.inlineMaxBytes() || !cachedHere || !settings.pullOnMiss();
        if (inline && bytes > settings.inlineMaxBytes() && !cachedHere && settings.pullOnMiss()) {
            // Reachable when the set exceeds index_join.cache.max_size (so this node cannot serve
            // pulls) or the clause opted out of the cache. The set then ships inline to EVERY
            // primary shard on EVERY query, which the cache exists to avoid. Say so where an
            // operator will see it, not only at debug inside the cache.
            logger.warn("UUID {}: join terms for alias [{}] ({} ids, {} bytes) are not cached on this node and will "
                    + "be shipped inline to every shard of {} on every request; raise index_join.cache.max_size "
                    + "(now {} bytes) or narrow the join query",
                    queryExecutionContext.getUuid(), alias, terms.size(), bytes,
                    queryExecutionContext.getPrimaryIndexName(), settings.cacheMaxBytes());
        }
        BytesReference inlineBytes = inline ? new BytesArray(BitmapCollected.toBytes(terms.toBitmap())) : null;
        ext.putTerms(alias, new TermsRef(key, components.clusterService.localNode().getId(), terms.size(), inlineBytes));
    }

    // ------------------------------------------------------------------ sort

    CompletableFuture<Void> collectSort() {
        if (clusterSort == null) {
            return CompletableFuture.completedFuture(null);
        }
        final Script script = clusterSort.script();
        final Map<String, Object> params = script.getParams();
        final String alias = QueryUtil.getScriptAlias(params);
        final String joinIndex = (String) params.get(JoinClause.PARAM_INDEX_NAME);
        final String joinField = params.get(JoinClause.PARAM_JOIN_FIELD) != null
                ? params.get(JoinClause.PARAM_JOIN_FIELD).toString()
                : CollectIndexContext.DEFAULT_JOIN_FIELD;
        final String primaryField = QueryUtil.getScriptPrimaryJoinField(params);
        final String primaryIndex = queryExecutionContext.getPrimaryIndexName();
        final int sortMaxItems = (int) Math.min(Integer.MAX_VALUE, queryExecutionContext.getSortMaxItems());
        final boolean joinSortIsFirst = !queryExecutionContext.getSorts().isEmpty()
                && queryExecutionContext.getSorts().get(0) == clusterSort;
        // Pruning the primary to the collected page is an optimisation that also CHANGES the
        // answer: a primary document with no join key, or one whose key fell outside the page,
        // is removed from the hits and from the total. Callers that need those documents kept
        // (ordered last, the way a `missing: "_last"` field sort keeps them) opt out here. The
        // aligned path reads the same parameter in SearchInterceptor#handleSortOnPrimary.
        final boolean disablePrimaryFiltering = params.get(JoinClause.PARAM_DISABLE_PRIMARY_FILTERING) instanceof Boolean
                && (Boolean) params.get(JoinClause.PARAM_DISABLE_PRIMARY_FILTERING);

        SearchSourceBuilder source = searchRequest.source();
        QueryBuilder primaryQuery = source.query() != null ? source.query() : QueryBuilders.matchAllQuery();

        // step 1 -- the primary's join keys, cluster-wide, plus per-shard matched-doc counts
        Map<String, Object> primaryParams = new HashMap<>();
        primaryParams.put(JoinClause.PARAM_ALIAS, alias + ":primary");
        primaryParams.put(JoinClause.PARAM_INDEX_NAME, primaryIndex);
        primaryParams.put(JoinClause.PARAM_JOIN_FIELD, primaryField);
        primaryParams.put(JoinClause.PARAM_QUERY, QueryUtil.queryBuilderToMap(primaryQuery));
        primaryParams.put(JoinClause.PARAM_REQUIRE_FIELD_EXISTS, false);
        primaryParams.put(JoinClause.PARAM_CLUSTER_COLLECT, true);

        Map<String, byte[]> presets = new HashMap<>();
        for (Map.Entry<String, Collected> e : collectedFilters.entrySet()) {
            presets.put(e.getKey(), BitmapCollected.toBytes(e.getValue().toBitmap()));
        }

        CompletableFuture<Void> done = new CompletableFuture<>();
        final long start = System.currentTimeMillis();
        components.client.execute(CollectFieldTermsAction.INSTANCE,
                new CollectFieldTermsRequest(primaryParams, presets),
                ActionListener.wrap(primaryResponse -> {
                    // The keys AND the per-shard doc counts that restore total hits come from here.
                    ElasticsearchException incomplete = primaryResponse
                            .incompleteReason("cluster sort [" + alias + "] step 1");
                    if (incomplete != null) {
                        logger.warn("UUID {}: {}", queryExecutionContext.getUuid(), incomplete.getMessage());
                        done.completeExceptionally(incomplete);
                        return;
                    }
                    Collected primaryKeys = primaryResponse.getCollected();
                    ext.putPrimaryShardDocCounts(primaryResponse.getShardDocCounts());
                    if (logger.isDebugEnabled()) {
                        logger.debug("UUID {}: cluster sort [{}] step 1 — {} primary join keys over {} shards in {} ms",
                                queryExecutionContext.getUuid(), alias, primaryKeys.size(),
                                primaryResponse.getTotalShards(), System.currentTimeMillis() - start);
                    }

                    // step 2 -- the join index, restricted to those keys, sorted, top N.
                    // The keys travel as a preset of the collect, in Roaring's binary form, and
                    // the clause resolves them by its alias (QueryExecutionContext
                    // #getClusterCollectedTerms). Inline in the clause they would cross the wire
                    // as Base64 inside the collect's query map, and a key set of 100 MB or more
                    // is then copied several times over on each data node: enough to run it out
                    // of heap.
                    final String keysAlias = alias + ":primary_filter";
                    Map<String, Object> primaryFilter = new HashMap<>();
                    primaryFilter.put(JoinClause.PARAM_ALIAS, keysAlias);
                    primaryFilter.put(JoinClause.PARAM_INDEX_NAME, primaryIndex);
                    primaryFilter.put(JoinClause.PARAM_JOIN_FIELD, primaryField);
                    primaryFilter.put(JoinClause.PARAM_PRIMARY_FIELD, joinField);
                    primaryFilter.put(JoinClause.PARAM_REQUIRE_PRESET, true);
                    JoinQueryBuilder keysClause = new JoinQueryBuilder(primaryFilter);
                    Map<String, byte[]> keyPresets = Map.of(keysAlias, BitmapCollected.toBytes(primaryKeys.toBitmap()));

                    QueryBuilder joinQuery = QueryUtil.parseJoinQuery(params);
                    QueryBuilder restricted = QueryUtil.appendFilterToQueryBuilder(joinQuery, keysClause);

                    Map<String, Object> sortParams = new HashMap<>();
                    sortParams.put(JoinClause.PARAM_ALIAS, alias);
                    sortParams.put(JoinClause.PARAM_INDEX_NAME, joinIndex);
                    sortParams.put(JoinClause.PARAM_JOIN_FIELD, joinField);
                    sortParams.put(JoinClause.PARAM_PRIMARY_FIELD, primaryField);
                    sortParams.put(JoinClause.PARAM_QUERY, QueryUtil.queryBuilderToMap(restricted));
                    sortParams.put("sort", params.get("sort"));
                    sortParams.put(CollectFieldTermsRequest.PARAM_COLLECT_SORTED, true);
                    sortParams.put(CollectFieldTermsRequest.PARAM_SORT_MAX_ITEMS, sortMaxItems);
                    if (params.containsKey("ignore_collect_sort")) {
                        sortParams.put("ignore_collect_sort", params.get("ignore_collect_sort"));
                    }
                    if (params.get(JoinClause.PARAM_SOURCE) != null) {
                        // the page carries the joined _source, so the fetch phase does no I/O
                        sortParams.put(JoinClause.PARAM_SOURCE, params.get(JoinClause.PARAM_SOURCE));
                    }

                    final long start2 = System.currentTimeMillis();
                    components.client.execute(CollectFieldTermsAction.INSTANCE,
                            new CollectFieldTermsRequest(sortParams, keyPresets),
                            ActionListener.wrap((CollectFieldTermsResponse sortResponse) -> {
                                // A shard that did not answer (the keys clause found no preset,
                                // require_preset; a primary not active) leaves its keys out of
                                // the page, which would then order and prune the hits wrongly.
                                // So any missing shard fails the search, not only when every
                                // shard fails.
                                ElasticsearchException incompletePage = sortResponse
                                        .incompleteReason("cluster sort [" + alias + "] step 2");
                                if (incompletePage != null) {
                                    logger.warn("UUID {}: {}", queryExecutionContext.getUuid(), incompletePage.getMessage());
                                    done.completeExceptionally(incompletePage);
                                    return;
                                }
                                List<SortedTerm> page = sortResponse.getSorted();
                                boolean full = page.size() >= sortMaxItems;
                                ext.putSortPage(alias, new SortPage(page, full));
                                if (logger.isDebugEnabled()) {
                                    logger.debug("UUID {}: cluster sort [{}] step 2 — page of {} (max {}, full={}) from {} shards in {} ms",
                                            queryExecutionContext.getUuid(), alias, page.size(), sortMaxItems, full,
                                            sortResponse.getTotalShards(), System.currentTimeMillis() - start2);
                                }

                                // step 3 -- prune the primary to the page, as the aligned path does
                                if (full && joinSortIsFirst && disablePrimaryFiltering && !page.isEmpty()) {
                                    // Say so, the way the aligned path does: the caller has traded a
                                    // large win for keeping the documents this sort cannot order, and
                                    // an operator looking at a slow join sort should not have to infer
                                    // that from the request body.
                                    logger.warn("UUID {}: cluster sort [{}] — primary filtering disabled by request, "
                                            + "keeping primaries outside the sorted page of {}",
                                            queryExecutionContext.getUuid(), alias, page.size());
                                }
                                if (full && joinSortIsFirst && !disablePrimaryFiltering && !page.isEmpty()) {
                                    RoaringBitmap pageKeys = new RoaringBitmap();
                                    for (SortedTerm t : page) {
                                        pageKeys.add(t.id);
                                    }
                                    pageKeys.runOptimize(); // fresh, unshared: the one place this is allowed
                                    Map<String, Object> pruneParams = new HashMap<>();
                                    pruneParams.put(JoinClause.PARAM_ALIAS, alias + ":sort_filter");
                                    pruneParams.put(JoinClause.PARAM_INDEX_NAME, joinIndex);
                                    pruneParams.put(JoinClause.PARAM_JOIN_FIELD, joinField);
                                    pruneParams.put(JoinClause.PARAM_PRIMARY_FIELD, primaryField);
                                    JoinQueryBuilder prune = new JoinQueryBuilder(pruneParams,
                                            new BytesArray(BitmapCollected.toBytes(pageKeys)));
                                    source.query(QueryUtil.appendFilterToQueryBuilder(source.query(), prune));
                                }
                                done.complete(null);
                            }, e -> {
                                logger.error("UUID " + queryExecutionContext.getUuid() + ": cluster sort [" + alias
                                        + "] sorted collect failed", e);
                                done.completeExceptionally(e);
                            }));
                }, e -> {
                    logger.error("UUID " + queryExecutionContext.getUuid() + ": cluster sort [" + alias
                            + "] primary collect failed", e);
                    done.completeExceptionally(e);
                }));
        return done;
    }
}
