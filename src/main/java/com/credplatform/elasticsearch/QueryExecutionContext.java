package com.credplatform.elasticsearch;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.script.Script;
import org.elasticsearch.search.fetch.FetchContext;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;

import com.credplatform.elasticsearch.collector.Collected;
import com.credplatform.elasticsearch.join.CollectIndexContext;
import com.credplatform.elasticsearch.join.JoinClause;
import com.credplatform.elasticsearch.join.JoinIndexContext;
import com.credplatform.elasticsearch.join.JoinSortIndexContext;
import com.credplatform.elasticsearch.join.JoinTermsResolver;
import com.credplatform.elasticsearch.join.PrimaryCollectIndexContext;
import com.credplatform.elasticsearch.util.QueryUtil;
import com.credplatform.elasticsearch.util.SearchUtil;

public class QueryExecutionContext {

    private String uuid;

    private final String primaryIndexName;

    private final boolean hasJoinIndex;

    private final boolean hasJoinSort;

    private final boolean hasSourceInJoinScripts;

    private final Object[] searchAfter;


    private volatile int pageSize = -1;

    private QueryBuilder query;

    private AtomicLong numberOfResults = new AtomicLong(-1);

    private AtomicLong resultsOffset = new AtomicLong();

    private final List<SortBuilder<?>> sorts = Collections.synchronizedList(new ArrayList<>());

    private Map<String, CollectIndexContext> joinIndexContext = new ConcurrentHashMap<>();

    private ShardId shardId;

    private ShardSearchRequest shardSearchRequest;

    private QueryInfoExtBuilder ext;

    private int[] fetchDocsIds;

    /** Sets handed to this context up front (broadcast collects that run a query containing join clauses). */
    private final Map<String, Collected> presetTerms = new ConcurrentHashMap<>();

    /** Cluster-collected sets already resolved on this node for this request, by alias. */
    private final Map<String, Collected> resolvedTerms = new ConcurrentHashMap<>();

    public static QueryExecutionContext get() {
        return get(CrossIndexJoinPluginComponents.getInstance().threadPool.getThreadContext());
    }

    public static QueryExecutionContext get(ThreadContext threadContext) {
        return threadContext.getTransient(QueryExecutionContext.class.getName());
    }

    public static QueryExecutionContext set(ThreadContext threadContext,
            Supplier<QueryExecutionContext> queryExecutionContextSupplier) {
        String key = QueryExecutionContext.class.getName();

        QueryExecutionContext ctx = threadContext.getTransient(key);

        if (ctx == null) {
            ctx = queryExecutionContextSupplier.get();
            threadContext.putTransient(key, ctx);
        }

        return ctx;
    }

    public static boolean exists(ThreadContext threadContext) {
        return threadContext.getTransient(QueryExecutionContext.class.getName()) != null;
    }

    // used in cluster level search request
    public QueryExecutionContext(SearchRequest searchRequest) {
        this.uuid = UUID.randomUUID().toString();
        this.query = searchRequest.source().query();

        if (searchRequest.source().sorts() != null) {
            this.sorts.addAll(searchRequest.source().sorts());
        }

        this.primaryIndexName = searchRequest.indices()[0];
        this.pageSize = searchRequest.source().size();
        this.searchAfter = searchRequest.source().searchAfter();

        List<Script> joinScripts = getAllJoinScripts(null);
        this.hasJoinIndex = joinScripts.size() > 0;
        this.hasJoinSort = joinScripts.stream().anyMatch(s -> QueryUtil.isScriptSort(s));
        this.hasSourceInJoinScripts = joinScripts.stream().anyMatch(s -> s.getParams().containsKey("_source"));
    }

    // used in shard level search request
    public QueryExecutionContext(ShardSearchRequest shardSearchRequest,
            ShardFetchSearchRequest shardFetchSearchRequest) {

        this.ext = shardSearchRequest.source().ext().stream()
                .filter(e -> e instanceof QueryInfoExtBuilder).map(e -> (QueryInfoExtBuilder) e).findFirst()
                .orElse(null);

        if (ext != null) {
            this.uuid = ext.getUuid();
            this.resultsOffset.set(ext.getResultsOffset());
        }

        this.shardSearchRequest = shardSearchRequest;
        this.query = shardSearchRequest.source().query();

        if (shardSearchRequest.source().sorts() != null) {
            this.sorts.addAll(shardSearchRequest.source().sorts());
        }

        this.primaryIndexName = shardSearchRequest.indices()[0];
        this.pageSize = shardSearchRequest.source().size();
        this.searchAfter = shardSearchRequest.source().searchAfter();
        this.shardId = shardSearchRequest.shardId();

        List<Script> joinScripts = getAllJoinScripts(null);
        this.hasJoinIndex = joinScripts.size() > 0;
        this.hasJoinSort = joinScripts.stream().anyMatch(s -> QueryUtil.isScriptSort(s));
        this.hasSourceInJoinScripts = joinScripts.stream().anyMatch(s -> s.getParams().containsKey("_source"));

        if (shardFetchSearchRequest != null) {
            this.fetchDocsIds = shardFetchSearchRequest.docIds();
        }
    }

    public QueryExecutionContext(String primaryIndexName, QueryBuilder query, ShardId shardId) {
        this.primaryIndexName = primaryIndexName;
        this.query = query;
        this.shardId = shardId;
        List<Script> joinScripts = getAllJoinScripts(null);
        this.hasJoinIndex = joinScripts.size() > 0;

        this.hasJoinSort = false;
        this.hasSourceInJoinScripts = false;
        this.searchAfter = null;
    }

    public String getUuid() {
        return this.uuid;
    }

    public ShardSearchRequest getShardSearchRequest() {
        return shardSearchRequest;
    }

    public long getNumberOfResults() {
        return this.numberOfResults.get();
    }

    public void setNumberOfResults(long numberOfResults) {
        this.numberOfResults.set(numberOfResults);
    }

    public long getResultsOffset() {
        return this.resultsOffset.get();
    }

    public void setResultsOffset(long resultsOffset) {
        this.resultsOffset.set(resultsOffset);
    }

    public long getSortMaxItems() {
        return getResultsOffset() + getPageSize();
    }

    public void presetCollectedTerms(String alias, Collected terms) {
        presetTerms.put(alias, terms);
    }

    /**
     * The cluster-collected join-key set for {@code alias}, or {@code null} when that alias is
     * not cluster-collected (the shard collects locally). Resolution — node cache, inline bytes,
     * pull from the coordinator, re-collect — happens once per alias per request.
     */
    public Collected getClusterCollectedTerms(String alias) {
        Collected preset = presetTerms.get(alias);
        if (preset != null) {
            return preset;
        }
        if (this.ext == null) {
            return null;
        }
        QueryInfoExtBuilder.TermsRef ref = this.ext.getTerms().get(alias);
        if (ref == null) {
            return null;
        }
        return resolvedTerms.computeIfAbsent(alias, a -> JoinTermsResolver.resolve(ref, findJoinFilter(a)));
    }

    public QueryInfoExtBuilder.SortPage getClusterSortPage(String alias) {
        return this.ext != null ? this.ext.getSortPages().get(alias) : null;
    }

    /** This shard's matched-document count from the coordinator's primary collect, or {@code null}. */
    public Long getClusterPrimaryDocCount() {
        if (this.ext == null || this.shardId == null) {
            return null;
        }
        return this.ext.getPrimaryShardDocCounts().get(this.shardId.getId());
    }

    public JoinClause findJoinFilter(String alias) {
        return getJoinFilters(alias).stream().findFirst().orElse(null);
    }

    /** The join sort of this request that asked for {@code cluster_collect}, if any. */
    public ScriptSortBuilder getClusterJoinSort() {
        return getJoinSorts().stream()
                .filter(s -> Boolean.TRUE.equals(s.script().getParams().get(JoinClause.PARAM_CLUSTER_COLLECT)))
                .findFirst().orElse(null);
    }

    public Map<CollectIndexContext, Map<Integer, List<SecondaryHitInfo>>> getSecondaryHits(FetchContext fetchContext) {
        try {

            boolean shouldRetrievePrimaryIds = getFetchDocsIds() != null;

            if (!shouldRetrievePrimaryIds) {
                return Collections.emptyMap();
            }

            Map<CollectIndexContext, Map<Integer, List<SecondaryHitInfo>>> result = new HashMap<>();

            for (CollectIndexContext indexContext : getSecondaryIndexContexts()) {
                if (indexContext.getAlias().endsWith(":filter") || indexContext.getAlias().endsWith(":sort_filter")) {
                    continue;
                }

                Map<Integer, List<SecondaryHitInfo>> ctxDocs = result.computeIfAbsent(indexContext,
                        k -> new HashMap<>());

                Set<Integer> primaryIds = new HashSet<>();

                for (int docId : getFetchDocsIds()) {
                    Integer primaryId = SearchUtil.extractDocNumericValue(
                            fetchContext.getSearchExecutionContext().getIndexReader(), docId,
                            QueryUtil.getScriptPrimaryJoinField(indexContext.getParams()));
                    if (primaryId != null) {
                        primaryIds.add(primaryId);
                    }
                }

                indexContext.collectSource(primaryIds);

                indexContext.getDocMap().forEach((primaryId, docsInfo) -> {
                    docsInfo.forEach(docInfo -> {
                        ctxDocs.computeIfAbsent(primaryId, k -> new ArrayList<>())
                                .add(new SecondaryHitInfo(indexContext, docInfo.docId, primaryId, docInfo.source));
                    });
                });
            }
            return result;
        } catch (IOException e) {
            throw new RuntimeException("Failed to get secondary hits", e);
        }
    }

    public String getPrimaryIndexName() {
        return this.primaryIndexName;
    }

    public int getPageSize() {
        if (pageSize == -1) {
            pageSize = QueryUtil.getDefaultPageSize();
        }
        return pageSize;
    }

    public ShardId getShardId() {
        return shardId;
    }

    public int[] getFetchDocsIds() {
        return fetchDocsIds;
    }

    public boolean hasJoinIndex() {
        return hasJoinIndex;
    }

    public boolean hasJoinSort() {
        return hasJoinSort;
    }

    public Object[] getSearchAfter() {
        return this.searchAfter;
    }

    public QueryBuilder getQuery() {
        return this.query;
    }

    public List<SortBuilder<?>> getSorts() {
        return this.sorts != null ? this.sorts : new ArrayList<>();
    }

    public boolean acceptsShardId(int shardId) {
        return this.shardId != null && this.shardId.getId() == shardId;
    }

    public CrossIndexJoinPluginComponents getComponents() {
        return CrossIndexJoinPluginComponents.getInstance();
    }

    public boolean existsOnScriptFiltering(String alias) {
        return getJoinFilterScripts().stream()
                .anyMatch(s -> QueryUtil.getScriptAlias(s).equals(alias));
    }

    public boolean existsOnScriptSorting(String alias) {
        return getJoinSortScripts().stream()
                .anyMatch(s -> QueryUtil.getScriptAlias(s).equals(alias));
    }

    public boolean hasSourceRequestOnSecondaryIndex() {
        return hasSourceInJoinScripts;
    }

    public boolean hasJoinScripts() {
        return hasJoinIndex;
    }

    public List<Script> getAllJoinScripts() {
        return getAllJoinScripts(null);
    }

    public List<Script> getAllJoinScripts(String alias) {
        List<Script> results = new ArrayList<>();

        results.addAll(getJoinFilterScripts(alias));
        results.addAll(getJoinSortScripts(alias));

        return results;
    }

    public List<Script> getJoinFilterScripts() {
        return getJoinFilterScripts(null);
    }

    public List<Script> getJoinFilterScripts(String alias) {
        return getJoinFilters(alias).stream()
                .map(JoinClause::toScript)
                .collect(Collectors.toList());
    }

    public List<JoinClause> getJoinFilters() {
        return getJoinFilters(null);
    }

    public List<JoinClause> getJoinFilters(String alias) {
        return QueryUtil.findJoinClauses(query).stream()
                .filter(c -> alias == null || alias.equals(c.alias()))
                .collect(Collectors.toList());
    }

    public List<Script> getJoinSortScripts() {
        return getJoinSortScripts(null);
    }

    public List<Script> getJoinSortScripts(String alias) {
        return getJoinSorts(alias).stream()
                .map(s -> s.script())
                .collect(Collectors.toList());
    }

    public List<ScriptSortBuilder> getJoinSorts() {
        return getJoinSorts(null);
    }

    public List<ScriptSortBuilder> getJoinSorts(String alias) {
        if (sorts == null) {
            return new ArrayList<>();
        }

        return sorts.stream()
                .filter(s -> QueryUtil.isScriptSort(s, alias))
                .map(s -> (ScriptSortBuilder) s)
                .collect(Collectors.toList());
    }

    public CollectIndexContext getCollectIndexContext(String alias) {
        return this.joinIndexContext.get(alias);
    }

    public List<CollectIndexContext> getSecondaryIndexContexts() {
        return this.joinIndexContext.values().stream().filter(f -> !getPrimaryIndexName().equals(f.getIndexName()))
                .collect(Collectors.toList());
    }

    public List<CollectIndexContext> getCollectIndexContexts() {
        return new ArrayList<>(this.joinIndexContext.values());
    }

    public List<CollectIndexContext> getCollectIndexContexts(String alias, String indexName) {
        return this.joinIndexContext.values().stream()
                .filter(f -> alias.equals(f.getAlias()) && indexName.equals(f.getIndexName()))
                .collect(Collectors.toList());
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public List<JoinIndexContext> getJoinIndexContexts() {
        return (List) this.joinIndexContext.values().stream().filter(f -> f instanceof JoinIndexContext)
                .collect(Collectors.toList());
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public List<JoinSortIndexContext> getJoinSortIndexContexts() {
        return (List) this.joinIndexContext.values().stream().filter(f -> f instanceof JoinSortIndexContext)
                .collect(Collectors.toList());
    }

    @SuppressWarnings("unchecked")
    public <T extends CollectIndexContext> T computeCollectIndexContext(String alias,
            Supplier<T> supplier) {
        return (T) this.joinIndexContext.computeIfAbsent(
                alias, (k) -> {
                    T res = supplier.get();
                    return res;
                });
    }

    public PrimaryCollectIndexContext createOrGetPrimaryCollectIndexContext() {
        List<Script> joinSortScripts = getJoinSortScripts();
        if (joinSortScripts.isEmpty()) {
            throw new IllegalArgumentException("Can't create primary index context, as no join sort script was found");
        }
        return computeCollectIndexContext(
                PrimaryCollectIndexContext.ALIAS,
                () -> new PrimaryCollectIndexContext(this,
                        QueryUtil.getScriptPrimaryJoinField(joinSortScripts.get(0).getParams())));
    }

    static class SecondaryHitInfo {
        public final CollectIndexContext indexContext;
        public final int docId;
        public final int primaryId;
        public final Source source;

        SecondaryHitInfo(CollectIndexContext indexContext, int docId, int primaryId, Source source) {
            this.indexContext = indexContext;
            this.docId = docId;
            this.primaryId = primaryId;
            this.source = source;
        }
    }
}
