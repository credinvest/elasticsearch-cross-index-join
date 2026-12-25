package com.credplatform.elasticsearch.join;

import static com.credplatform.elasticsearch.join.AbstractBaseJoinFactory.SCRIPT_LANG;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.FieldDoc;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.ScriptQueryBuilder;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.threadpool.ThreadPool;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.QueryExecutionContext;
import com.credplatform.elasticsearch.collector.IndexCollector;
import com.credplatform.elasticsearch.collector.IndexCollector.CollectedDocInfo;
import com.credplatform.elasticsearch.util.QueryUtil;
import com.credplatform.elasticsearch.util.SearchUtil;

public class CollectIndexContext {
    private final Logger logger = LogManager.getLogger(getClass());

    public static final String DEFAULT_PRIMARY_FIELD = "id";
    public static final String DEFAULT_JOIN_FIELD = "id";

    private volatile IndexCollector collector;

    public final String alias;
    public final String indexName;
    public final int pageSize;
    public final int maxItems;

    public final String fieldName;
    public final FetchSourceContext fetchSource;
    public final QueryBuilder queryBuilder;
    public final List<SortBuilder<?>> sortBuilders;

    private final ShardId shardId;

    private volatile IndexService indexService;
    private volatile IndexShard indexShard;

    private final Map<String, Object> params;

    protected final AtomicBoolean collected = new AtomicBoolean(false);

    /** Documents the collect query matched on this shard (not distinct keys). */
    private final AtomicLong matchedDocs = new AtomicLong();
    private final AtomicReference<CompletableFuture<CollectIndexContext>> collectFuture = new AtomicReference<>();

    public CollectIndexContext(String alias, String indexName, String field, FetchSourceContext fetchSource,
            QueryBuilder query, int maxItems, ShardId shardId,
            Map<String, Object> params) {
        this(alias, indexName, field, fetchSource, query, null, -1, maxItems, shardId,
                params);
    }

    protected CollectIndexContext(String alias, String indexName, String fieldName, FetchSourceContext fetchSource,
            QueryBuilder query, List<SortBuilder<?>> sorts, int pageSize,
            int maxItems, ShardId shardId, Map<String, Object> params) {
        this.alias = alias;
        this.indexName = indexName;
        this.fieldName = fieldName;
        this.fetchSource = fetchSource;
        this.queryBuilder = query;
        this.sortBuilders = sorts;
        this.pageSize = pageSize;
        this.maxItems = maxItems;
        this.shardId = shardId;
        this.params = params;
    }

    protected IndexService getIndexService(String indexName) {
        CrossIndexJoinPluginComponents components = CrossIndexJoinPluginComponents.getInstance();

        String errorMessage = "Could not find index metadata for index " + indexName + " on node "
                + components.clusterService.getNodeName();

        Index index = resolveConcreteIndex(components.clusterService.state().metadata(), indexName, shardId);
        if (index == null) {
            throw new IllegalArgumentException(errorMessage);
        }
        try {
            return components.indicesService.indexServiceSafe(index);
        } catch (IndexNotFoundException e) {
            throw new IllegalArgumentException(errorMessage);
        }
    }

    /**
     * The concrete index that {@code name} reads on this shard. {@code name} may be
     * a concrete index or an alias, and {@code Metadata#index} only finds concrete names. An alias over several
     * indices resolves to the one this shard belongs to; with no such shard it is ambiguous and
     * resolves to nothing rather than to a guess.
     *
     * @return the concrete index, or null when {@code name} is unknown or ambiguous
     */
    static Index resolveConcreteIndex(Metadata metadata, String name, ShardId shardId) {
        IndexMetadata concrete = metadata.index(name);
        if (concrete != null) {
            return concrete.getIndex();
        }
        IndexAbstraction abstraction = metadata.getIndicesLookup().get(name);
        if (abstraction == null) {
            return null;
        }
        List<Index> indices = abstraction.getIndices();
        if (shardId != null && indices.contains(shardId.getIndex())) {
            return shardId.getIndex();
        }
        return indices.size() == 1 ? indices.get(0) : null;
    }

    public IndexService getIndexService() {
        IndexService local = this.indexService;
        if (local == null) {
            synchronized (this) {
                local = this.indexService;
                if (local == null) {
                    local = getIndexService(indexName);
                    this.indexService = local;
                }
            }
        }
        return local;
    }

    public IndexShard getIndexShard() {
        IndexShard local = this.indexShard;
        if (local == null) {
            synchronized (this) {
                local = this.indexShard;
                if (local == null) {
                    try {
                        local = getIndexService().getShard(shardId.getId());
                        this.indexShard = local;
                    } catch (ShardNotFoundException e) {
                        throw new RuntimeException(
                                "Shard [" + shardId.getId() + "] not found for index [" + indexName
                                        + "] on node "
                                        + CrossIndexJoinPluginComponents.getInstance().clusterService.getNodeName(),
                                e);
                    }
                }
            }
        }
        return local;
    }

    public Map<String, Object> getParams() {
        return params;
    }

    public IndexCollector getCollector() {
        IndexCollector local = collector;
        if (local == null) {
            synchronized (this) {
                local = collector;
                if (local == null) {
                    local = createCollector();
                    collector = local;
                }
            }
        }
        return local;
    }

    IndexCollector createCollector() {
        return new IndexCollector(() -> getExpectedSize(), this.pageSize);
    }

    /** Install a collector filled elsewhere (a coordinator-computed sort page) and mark this context collected. */
    protected void setPrepopulatedCollector(IndexCollector prepopulated) {
        synchronized (this) {
            this.collector = prepopulated;
        }
        this.collected.set(true);
        this.collectFuture.set(CompletableFuture.completedFuture(this));
    }

    protected int getExpectedSize() {
        long numberOfDocs = getIndexShard().docStats().getCount();
        return (int) Math.max(0, Math.min(Integer.MAX_VALUE, numberOfDocs));
    }

    public final CollectIndexContext collect() {
        if (collected.get()) {
            return this;
        }
        TimeValue timeout = collectTimeout();
        try {
            return doCollect(false).get(timeout.millis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Collection interrupted", e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new RuntimeException("Collection execution failed", e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Collection timed out after " + timeout + " (index_join.collect_timeout)", e);
        }
    }

    private static TimeValue collectTimeout() {
        try {
            return CrossIndexJoinPluginComponents.getInstance().joinSettings.collectTimeout();
        } catch (IllegalStateException e) {
            return TimeValue.timeValueMinutes(1);
        }
    }

    public long getMatchedDocs() {
        return matchedDocs.get();
    }

    public final CompletableFuture<CollectIndexContext> collectAsync() {
        return doCollect(true);
    }

    protected CompletableFuture<CollectIndexContext> doCollect(boolean async) {
        return collectFuture.updateAndGet(current -> {
            if (current != null) {
                return current;
            }

            final Supplier<CollectIndexContext> supplier = () -> {
                if (collected.compareAndSet(false, true)) {
                    long startTime = System.currentTimeMillis();

                    SearchUtil.collectTerms(this, (shardId, docId, primaryId, position, sortValues, source) -> {
                        matchedDocs.incrementAndGet();
                        if (primaryId != null) {
                            getCollector().add(docId, SearchUtil.toJoinKey(primaryId, fieldName), position, sortValues, source);
                        }
                        return true;
                    });

                    long endTime = System.currentTimeMillis();

                    String uuid = QueryExecutionContext.get() != null ? QueryExecutionContext.get().getUuid() : null;

                    logger.debug(
                            "Finished searching for UUID: {}, alias: {}, index: {}, shard: [{}], {}, params=[collectMaxItems: {}, {}], took: {} ms",
                            uuid,
                            alias,
                            indexName, shardId.getId(), getCollector().getCollectStats(),
                            getCollectMaxItems(),
                            getCollector().getCollectParams(),
                            endTime - startTime);

                }
                return this;
            };

            if (async) {
                ExecutorService executor = CrossIndexJoinPluginComponents.getInstance().threadPool
                        .executor(ThreadPool.Names.SEARCH_WORKER);
                return CompletableFuture.supplyAsync(supplier, executor);
            } else {
                return CompletableFuture.completedFuture(supplier.get());
            }
        });
    }

    public void collectSource(Collection<Integer> primaryIds) {
        if (primaryIds == null || primaryIds.isEmpty()) {
            return;
        }

        if (isClusterCollect()) {
            // The join index is not shard-aligned with the primary, so the local same-numbered
            // shard may hold none of these documents (or not exist). And this runs inside the
            // FETCH phase, on a search thread: no I/O here, ever — a blocking client search
            // from this spot can deadlock a small search pool until pull_timeout.
            // A cluster SORT context already holds the page's _source, shipped from the
            // coordinator (SortingIndexCollector's prepopulated constructor). A cluster FILTER
            // context yields the hit metadata (_alias, _primary_id, ...) from its resolved set;
            // _source on a cluster-collected filter is not supported and is documented as such.
            for (Integer id : primaryIds) {
                if (id != null && containsValue(id) && !getDocMap().containsKey(id)) {
                    getCollector().addDocInfo(-1, id, null);
                }
            }
            return;
        }

        QueryBuilder query = QueryUtil.filterOutNested(QueryBuilders.termsQuery(fieldName, primaryIds));

        SearchUtil.collectTerms(this, query, (shardId, docId, primaryId, position, sortValues, source) -> {
            if (primaryId != null) {
                getCollector().addDocInfo(docId, SearchUtil.toJoinKey(primaryId, fieldName), source);
            }
            return true;
        });
    }

    public boolean isClusterCollect() {
        return params != null && Boolean.TRUE.equals(params.get("cluster_collect"));
    }

    public int getCollectMaxItems() {
        return maxItems;
    }

    public ShardId getShardId() {
        return this.shardId;
    }

    public String getAlias() {
        return this.alias;
    }

    public String getIndexName() {
        return this.indexName;
    }

    public String getFieldName() {
        return this.fieldName;
    }

    public FetchSourceContext getFetchSource() {
        return this.fetchSource;
    }

    public QueryBuilder getQueryBuilder() {
        return queryBuilder;
    }

    public List<SortBuilder<?>> getSortBuilders() {
        return sortBuilders;
    }

    public SearchAfterInfo getSearchAfter() {
        return null;
    }

    public Map<Integer, List<CollectedDocInfo>> getDocMap() {
        return this.getCollector().getDocMap();
    }

    public boolean containsValue(Integer value) {
        return this.getCollector().contains(value);
    }

    public int size() {
        return this.getCollector().size();
    }

    public ScriptQueryBuilder createJoinScript(String alias, String joinField) {
        Map<String, Object> params = Map.of(
                "parent_context", (Supplier<CollectIndexContext>) () -> this, // lazy get parent context
                "alias", alias,
                "index_name", getIndexName(),
                "join_field", getFieldName(),
                "primary_field", joinField);

        return QueryBuilders.scriptQuery(new Script(ScriptType.INLINE, SCRIPT_LANG, JoinFilterFactory.NAME,
                params));
    }

    @Override
    public int hashCode() {
        return Objects.hash(alias, indexName);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof CollectIndexContext) {
            CollectIndexContext other = (CollectIndexContext) obj;
            return this.alias.equals(other.alias) && this.indexName.equals(other.indexName);
        }
        return false;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() +
                " [alias=" + alias + ", indexName=" + indexName + ", field=" + fieldName + ", size=" + size() + "]";
    }

    public static class SearchAfterInfo {
        public final int positionOffset;
        public final FieldDoc fieldDoc;

        SearchAfterInfo(int positionOffset, FieldDoc fieldDoc) {
            this.positionOffset = positionOffset;
            this.fieldDoc = fieldDoc;
        }
    }
}
