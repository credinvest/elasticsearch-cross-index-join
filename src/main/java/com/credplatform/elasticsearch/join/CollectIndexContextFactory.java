package com.credplatform.elasticsearch.join;

import static com.credplatform.elasticsearch.join.CollectIndexContext.DEFAULT_JOIN_FIELD;
import static com.credplatform.elasticsearch.join.CollectIndexContext.DEFAULT_PRIMARY_FIELD;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.ScriptQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.script.Script;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.QueryExecutionContext;
import com.credplatform.elasticsearch.collector.Collected;
import com.credplatform.elasticsearch.util.QueryUtil;

public class CollectIndexContextFactory {

    private final Logger logger = LogManager.getLogger(getClass());

    public static final int MAX_ITEMS_LIMIT = 100_000_000;

    private Map<String, Object> params;
    private boolean isForSort;
    private QueryExecutionContext queryExecutionContext;
    private ShardId shardId;

    public CollectIndexContextFactory(Map<String, Object> params, boolean isForSort, ShardId shardId) {
        this.params = new HashMap<>(params);
        this.isForSort = isForSort;
        this.shardId = shardId;
    }

    public CollectIndexContextFactory(Map<String, Object> params, boolean isForSort,
            QueryExecutionContext queryExecutionContext) {
        this(queryExecutionContext);
        this.params = new HashMap<>(params);
        this.isForSort = isForSort;
    }

    public CollectIndexContextFactory(ScriptQueryBuilder scriptQueryBuilder,
            QueryExecutionContext queryExecutionContext) {
        this(getScript(scriptQueryBuilder), false, queryExecutionContext, null);
    }

    public CollectIndexContextFactory(ScriptSortBuilder scriptSortBuilder,
            QueryExecutionContext queryExecutionContext) {
        this(getScript(scriptSortBuilder), true, queryExecutionContext, null);
    }

    public CollectIndexContextFactory(Script script, boolean isForSort,
            QueryExecutionContext queryExecutionContext, Consumer<Map<String, Object>> paramsEnricher) {
        this(queryExecutionContext);
        this.params = new HashMap<>(script.getParams());
        if (paramsEnricher != null) {
            paramsEnricher.accept(this.params);
        }
        this.isForSort = isForSort;
    }

    private CollectIndexContextFactory(QueryExecutionContext queryExecutionContext) {
        this.queryExecutionContext = queryExecutionContext;
        this.shardId = queryExecutionContext.getShardId();
    }

    private static Script getScript(ScriptQueryBuilder scriptQueryBuilder) {
        if (!QueryUtil.isScriptJoin(scriptQueryBuilder)) {
            throw new IllegalArgumentException("ScriptQueryBuilder is not a join script");
        }
        return scriptQueryBuilder.script();
    }

    private static Script getScript(ScriptSortBuilder scriptSortBuilder) {
        if (!QueryUtil.isScriptSort(scriptSortBuilder)) {
            throw new IllegalArgumentException("ScriptSortBuilder is not a join sort script");
        }
        return scriptSortBuilder.script();
    }

    @SuppressWarnings("unchecked")
    public CollectIndexContext create() {
        if (!params.containsKey("index_name")) {
            throw new IllegalArgumentException(
                    "Missing parameter [index_name]");
        }

        if (!params.containsKey("join_field")) {
            throw new IllegalArgumentException(
                    "Missing parameter [join_field]");
        }

        if (params.get("query") != null && !(params.get("query") instanceof Map)
                && !(params.get("query") instanceof QueryBuilder)) {
            throw new IllegalArgumentException(
                    "Parameter [query] should be a json object or a QueryBuilder");
        }

        if (params.get("sort") != null && !(params.get("sort") instanceof List)) {
            throw new IllegalArgumentException(
                    "Parameter [sort] should be a json array");
        }

        final String indexAlias = QueryUtil.getScriptAlias(params);

        params.put("alias", indexAlias);

        final String indexName = (String) params.get("index_name");

        final String primaryField = params.get("primary_field") != null
                ? (String) params.get("primary_field")
                : DEFAULT_PRIMARY_FIELD;

        final String joinField = params.get("join_field") != null ? (String) params.get("join_field")
                : DEFAULT_JOIN_FIELD;

        final Supplier<CollectIndexContext> parentContext;

        if (params.get("parent_context") instanceof Supplier) {
            parentContext = (Supplier<CollectIndexContext>) params.get("parent_context");
        } else if (params.get("parent_context") instanceof String) {
            parentContext = () -> {
                if (queryExecutionContext == null) {
                    throw new IllegalStateException(
                            "QueryExecutionContext is not available for getting the parent context");
                }

                return queryExecutionContext
                        .getCollectIndexContext((String) params.get("parent_context"));
            };
        } else {
            parentContext = null;
        }

        final Map<String, Object> queryMap = params.get("query") instanceof Map
                ? (Map<String, Object>) params.get("query")
                : null;

        final List<Map<String, Object>> sortMap = (List<Map<String, Object>>) params.get("sort");

        final Object source = params.get("_source");

        SearchSourceBuilder searchSourceBuilderFromParams = queryMap != null || sortMap != null
                || source != null
                        ? QueryUtil.getSearchSourceBuilder(
                                queryMap,
                                sortMap,
                                source,
                                CrossIndexJoinPluginComponents.getInstance().xContentRegistry)
                        : null;

        QueryBuilder query = null;

        if (params.get("query") instanceof QueryBuilder) {
            query = (QueryBuilder) params.get("query");
        } else {
            query = searchSourceBuilderFromParams != null
                    && searchSourceBuilderFromParams.query() != null
                            ? searchSourceBuilderFromParams.query()
                            : QueryBuilders.matchAllQuery();
        }

        // we need to ensure that the join field exists in all the documents -- unless the
        // caller wants every matching document counted (the cluster-sort primary collect does:
        // its per-shard doc count must equal the shard's real total hits, field or no field).
        boolean requireFieldExists = !Boolean.FALSE.equals(params.get(JoinClause.PARAM_REQUIRE_FIELD_EXISTS));
        if (requireFieldExists) {
            query = QueryUtil.appendFilterToQueryBuilder(query,
                    QueryUtil.filterOutNested(QueryBuilders.existsQuery(joinField)));
        }

        FetchSourceContext fetchSource = searchSourceBuilderFromParams != null
                ? searchSourceBuilderFromParams.fetchSource()
                : null;
        int pageSize = queryExecutionContext != null ? queryExecutionContext.getPageSize()
                : QueryUtil.getDefaultPageSize();

        if (params.containsKey("page_size")) {
            pageSize = ((Number) params.get("page_size")).intValue();
        }

        int maxItemsLimit = defaultMaxItemsLimit();

        if (params.containsKey("max_items_limit")) {
            maxItemsLimit = ((Number) params.get("max_items_limit")).intValue();
        }

        final List<SortBuilder<?>> sorts = searchSourceBuilderFromParams != null
                && searchSourceBuilderFromParams.sorts() != null
                        ? searchSourceBuilderFromParams.sorts()
                        : new ArrayList<>();

        // filter sorting script by primary ids only if the sorting query is not in a
        // filtering script. With no QueryExecutionContext (a cluster-wide sorted collect run
        // from the broadcast action) the primary-key restriction has already been folded into
        // the query by the coordinator, as a index_join clause resolved from the collect's presets.
        if (isForSort) {
            if (queryExecutionContext != null) {
                CollectIndexContext primaryContext = queryExecutionContext
                        .getCollectIndexContext(PrimaryCollectIndexContext.ALIAS);
                ScriptQueryBuilder filterFromPrimaryScript = primaryContext.createJoinScript(
                        indexAlias + ":primary",
                        joinField);

                query = QueryUtil.appendFilterToQueryBuilder(query,
                        QueryUtil.filterOutNested(filterFromPrimaryScript));
            }

            if (sorts.isEmpty()) {
                sorts.add(SortBuilders.fieldSort(joinField).order(SortOrder.ASC));
            }
        }

        JoinIndexContext ctx = null;

        if (isForSort) {
            int sortMaxItems = pageSize;

            if (params.containsKey("sort_max_items")) {
                sortMaxItems = ((Number) params.get("sort_max_items")).intValue();
            }
            ctx = new JoinSortIndexContext(indexAlias, indexName, primaryField, joinField, fetchSource, query,
                    sorts, sortMaxItems, pageSize, maxItemsLimit, parentContext, shardId, params);
        } else {
            Collected collected = queryExecutionContext != null
                    ? queryExecutionContext.getClusterCollectedTerms(indexAlias)
                    : null;
            if (collected == null && Boolean.TRUE.equals(params.get(JoinClause.PARAM_REQUIRE_PRESET))) {
                throw new IllegalStateException("index_join [" + indexAlias + "] resolves its set from a preset of "
                        + "the request, and the request carries none for it");
            }

            ctx = new JoinIndexContext(indexAlias, indexName, primaryField, joinField, fetchSource, query,
                    sorts, pageSize, maxItemsLimit, parentContext, collected, shardId, params);
        }

        return ctx;

    }

    private static int defaultMaxItemsLimit() {
        try {
            return CrossIndexJoinPluginComponents.getInstance().joinSettings.maxItemsLimit();
        } catch (IllegalStateException e) {
            return MAX_ITEMS_LIMIT;
        }
    }

    public CollectIndexContext createAndRegister() {
        try {
            return queryExecutionContext.computeCollectIndexContext(QueryUtil.getScriptAlias(params), () -> create());
        } catch (RuntimeException e) {
            logger.error("Error in createCollectIndexContext", e);
            throw e;
        }
    }
}
